//! Immutable, checksummed column blocks indexed by (series id, time range).
use std::{
    fs::File,
    io::{BufWriter, Write},
    os::unix::fs::FileExt,
    path::Path,
    sync::{Arc, OnceLock},
};

use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use super::{
    codec,
    head::{Head, Last},
    journal::{atomic_file, le_u32, le_u64, read_tail},
};
use crate::model::{Point, SampleRef, SeriesId};

pub(super) mod cache;

const FOOTER: &[u8; 8] = b"ZMSEG001";
const FOOTER_V2: &[u8; 8] = b"ZMSEG002";
const FOOTER_V3_ZSTD: &[u8; 8] = b"ZMSEG003";
const PAGE_TARGET: usize = 128 * 1024;
const PAGE_SERIES: usize = 512;
const MAX_PAGE: usize = 256 * 1024 * 1024;
// One busy series can span many pages. Bound seek and decode work without
// changing the format of a single column or invalidating existing blocks.
const COLUMN_POINTS: usize = 8192;
const COLUMN_DETAILS: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Part {
    pub file: String,
    pub level: u8,
    pub late: bool,
    pub count: u64,
    pub min: i64,
    pub max: i64,
    pub size: u64,
}

#[derive(Serialize, Deserialize, Debug)]
struct Index {
    first: u32,
    last: u32,
    lo: i64,
    hi: i64,
    offset: u64,
    packed: u32,
    raw: u32,
    crc: u32,
}

enum Source {
    Local(File),
    Object(Box<super::object::raw::Source>),
}

pub struct Segment {
    // Process-local identity. Paths and page offsets may be reused after compaction.
    cache_id: u64,
    // Stable only across verified relocation of the same immutable data.
    // Decoded cache keys remain tied to the original physical source.
    pub(super) input_id: u64,
    pub part: Part,
    pub created_ms: i64,
    file: Source,
    pages: Vec<Index>,
    present: OnceLock<RoaringBitmap>,
    zstd: bool,
}

#[derive(Default)]
pub struct Buffers {
    pub(super) budget: Option<Arc<super::object::Budget>>,
    packed: Vec<u8>,
    raw: Vec<u8>,
}

impl Buffers {
    pub(super) fn for_snapshot(_snapshot: &super::Snapshot) -> Self {
        Self {
            budget: Some(_snapshot.cold.clone()),
            ..Default::default()
        }
    }
}

impl Segment {
    pub(super) fn local(&self) -> bool {
        matches!(self.file, Source::Local(_))
    }
    pub(super) fn archive_source(
        &self,
        header: super::object::Header,
    ) -> Result<(File, super::object::RawPart)> {
        let Source::Local(file) = &self.file else {
            anyhow::bail!("expected local raw segment")
        };
        let mut pages = Vec::with_capacity(self.pages.len());
        let mut sha = super::object::raw::start_hash(&header)?;
        let mut data = vec![];
        let mut offset = 0;
        for page in &self.pages {
            data.resize(page.packed as usize, 0);
            file.read_exact_at(&mut data, page.offset)?;
            ensure!(
                crc32fast::hash(&data) == page.crc,
                "damaged raw page before upload"
            );
            sha.update(&data);
            pages.push(crate::codec::sha256(&data));
            offset = page.offset + page.packed as u64;
        }
        let mut index = vec![0; (self.part.size - offset) as usize];
        file.read_exact_at(&mut index, offset)?;
        sha.update(&index);
        let info = super::object::raw::describe(
            header,
            index,
            pages,
            self.part.size,
            sha.finish().as_ref().try_into()?,
        )?;
        Ok((file.try_clone()?, info))
    }
    pub(super) fn remote(part: Part, src: super::object::raw::Source) -> Result<Self> {
        src.validate(&part)?;
        let offset = src.part.object.offset;
        let created = src.part.object.header.last;
        let bytes = &src.part.index;
        ensure!(bytes.len() >= 20, "short archived raw index");
        let pos = bytes.len() - 20;
        let foot = &bytes[pos..];
        let magic = &foot[12..];
        let v2 = magic == FOOTER_V2;
        let zstd = magic == FOOTER_V3_ZSTD;
        ensure!(
            (magic == FOOTER || v2 || zstd)
                && le_u64(foot) == pos as u64
                && le_u32(&foot[8..]) == crc32fast::hash(&bytes[..pos]),
            "invalid archived raw index"
        );
        let n = src.part.hashes.len();
        let index = src.part.clone();
        let seg = Self::indexed(
            part,
            Source::Object(Box::new(src)),
            created,
            offset,
            &index.index[..pos],
            v2 || zstd,
            zstd,
        )?;
        ensure!(n == seg.pages.len(), "invalid raw page coverage");
        Ok(seg)
    }
    pub fn open(dir: &Path, part: Part) -> Result<Self> {
        let mut file =
            File::open(dir.join(&part.file)).with_context(|| format!("open {}", part.file))?;
        let meta = file.metadata()?;
        let size = meta.len();
        let created_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or_else(super::now_ms);
        ensure!(
            size == part.size && size >= 20,
            "unexpected length of {}",
            part.file
        );
        let foot = read_tail(&mut file, 20)?;
        let magic = &foot[12..];
        let v2 = magic == FOOTER_V2;
        let zstd = magic == FOOTER_V3_ZSTD;
        ensure!(
            magic == FOOTER || v2 || zstd,
            "unsupported segment {}",
            part.file
        );
        let len_u64 = le_u64(&foot);
        ensure!(
            len_u64 <= MAX_PAGE as u64 && len_u64 + 20 <= size,
            "invalid index length"
        );
        let len = len_u64 as usize;
        let mut buf = vec![0; len];
        let index_start = size - 20 - len_u64;
        file.read_exact_at(&mut buf, index_start)?;
        ensure!(
            crc32fast::hash(&buf) == le_u32(&foot[8..]),
            "corrupt index {}",
            part.file
        );
        Self::indexed(
            part,
            Source::Local(file),
            created_ms,
            index_start,
            &buf,
            v2 || zstd,
            zstd,
        )
    }
    fn indexed(
        part: Part,
        file: Source,
        created_ms: i64,
        index_start: u64,
        mut reader: &[u8],
        has_present: bool,
        zstd: bool,
    ) -> Result<Self> {
        let pages: Vec<Index> = bincode::deserialize_from(&mut reader)?;
        let present = OnceLock::new();
        if has_present || part.late {
            let bmp = RoaringBitmap::deserialize_from(&mut reader)?;
            let _ = present.set(bmp);
        }
        ensure!(reader.is_empty(), "trailing index bytes");
        let mut next = 0;
        let mut prev = None;
        for idx in &pages {
            ensure!(
                idx.offset == next
                    && idx.first <= idx.last
                    && idx.lo <= idx.hi
                    && prev.is_none_or(|id| id <= idx.first)
                    && idx.raw as usize <= MAX_PAGE
                    && idx.packed as usize <= MAX_PAGE,
                "invalid segment page index"
            );
            next += idx.packed as u64;
            prev = Some(idx.last);
        }
        ensure!(next == index_start, "bad page extent");
        let cache_id = cache::next_id();
        Ok(Self {
            cache_id,
            input_id: cache_id,
            part,
            file,
            pages,
            present,
            zstd,
            created_ms,
        })
    }

    /// Non-blocking access to already-loaded `present_ids` (always `Some` for ZMSEG002/003).
    #[inline]
    pub(super) fn present_ids_cached(&self) -> Option<&RoaringBitmap> {
        self.present.get()
    }

    /// Exact set of series IDs stored in this segment.
    /// O(1) for ZMSEG002 and late segments; lazily derived once for legacy ZMSEG001 files.
    pub(super) fn present_ids(&self) -> Result<&RoaringBitmap> {
        if let Some(bmp) = self.present.get() {
            return Ok(bmp);
        }
        let mut bmp = RoaringBitmap::new();
        let mut buf = Buffers::default();
        for idx in &self.pages {
            let n = self.read_page(idx, &mut buf)?;
            for i in 0..n {
                bmp.insert(codec::read_id(&buf.raw, i));
            }
        }
        bmp.optimize();
        Ok(self.present.get_or_init(|| bmp))
    }

    /// Exact set of series IDs stored in this segment that appear in pages overlapping `[lo, hi]`.
    pub(super) fn overlapping_present_ids(&self, lo: i64, hi: i64) -> Result<RoaringBitmap> {
        if self.part.max < lo || self.part.min > hi {
            return Ok(RoaringBitmap::new());
        }
        if self.part.min >= lo && self.part.max <= hi {
            return Ok(self.present_ids()?.clone());
        }
        let mut ranges = RoaringBitmap::new();
        for idx in &self.pages {
            if idx.lo <= hi && idx.hi >= lo {
                ranges.insert_range(idx.first..=idx.last);
            }
        }
        if ranges.is_empty() {
            return Ok(ranges);
        }
        ranges &= self.present_ids()?;
        Ok(ranges)
    }

    /// Fast O(log pages) check whether `id` can appear in any page overlapping `[lo, hi]`.
    #[inline]
    pub(super) fn has_overlapping_page(&self, id: u32, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi {
            return false;
        }
        if let Some(p) = self.present.get()
            && !p.contains(id)
        {
            return false;
        }
        let start = self.pages.partition_point(|idx| idx.last < id);
        self.pages[start..]
            .iter()
            .take_while(|idx| idx.first <= id)
            .any(|idx| idx.lo <= hi && idx.hi >= lo)
    }

    /// Mark `hits[k] = true` for every sorted ID `ids[k]` that has at least one sample in `[lo, hi]`.
    /// Skips IDs already marked true and checks timestamps directly without decoding sample values.
    pub(super) fn mark_present(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        hits: &mut [bool],
        buf: &mut Buffers,
    ) -> Result<()> {
        if self.part.max < lo || self.part.min > hi || ids.is_empty() {
            return Ok(());
        }
        self.matching_pages(ids, lo, hi, |idx, range| {
            self.mark_present_page(idx, ids, range, (lo, hi), hits, buf)
        })
    }

    fn mark_present_page(
        &self,
        idx: &Index,
        ids: &[u32],
        range: std::ops::Range<usize>,
        (lo, hi): (i64, i64),
        hits: &mut [bool],
        buf: &mut Buffers,
    ) -> Result<()> {
        if range.clone().all(|k| hits[k]) {
            return Ok(());
        }
        let n = self.read_page(idx, buf)?;
        let mut i = 0;
        for k in range {
            if hits[k] {
                continue;
            }
            while i < n && codec::read_id(&buf.raw, i) < ids[k] {
                i += 1;
            }
            if i == n {
                break;
            }
            if codec::read_id(&buf.raw, i) == ids[k] {
                if (idx.lo >= lo && idx.hi <= hi)
                    || codec::has_point_in(row(&buf.raw, n, i)?, lo, hi)?
                {
                    hits[k] = true;
                }
                i += 1;
            }
        }
        Ok(())
    }
    /// Check sealed bytes on recovery. Uses parallel positional preads across
    /// 4 MiB page groups for large segments while bounding peak memory.
    pub(super) fn verify(&self, buf: &mut Vec<u8>) -> Result<()> {
        let file = match &self.file {
            Source::Local(file) => file,
            Source::Object(_) => return Ok(()),
        };
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        let mut begin = 0;
        while begin < self.pages.len() {
            let offset = self.pages[begin].offset;
            let mut end = begin + 1;
            while end < self.pages.len()
                && self.pages[end].offset - offset + (self.pages[end].packed as u64)
                    <= 4 * 1024 * 1024
            {
                end += 1;
            }
            ranges.push((begin, end));
            begin = end;
        }
        let check_chunk = |(b, e): (usize, usize), scratch: &mut Vec<u8>| -> Result<()> {
            let offset = self.pages[b].offset;
            let last = &self.pages[e - 1];
            let len = (last.offset - offset + last.packed as u64) as usize;
            scratch.resize(len, 0);
            file.read_exact_at(scratch, offset)?;
            for page in &self.pages[b..e] {
                let pos = (page.offset - offset) as usize;
                ensure!(
                    crc32fast::hash(&scratch[pos..pos + page.packed as usize]) == page.crc,
                    "corrupt page in {} at {}",
                    self.part.file,
                    page.offset
                );
            }
            Ok(())
        };
        if ranges.len() >= 4 {
            ranges
                .into_par_iter()
                .try_for_each_init(Vec::new, |scratch, r| check_chunk(r, scratch))
        } else {
            for r in ranges {
                check_chunk(r, buf)?;
            }
            Ok(())
        }
    }
    fn read_page(&self, idx: &Index, buf: &mut Buffers) -> Result<usize> {
        buf.packed.resize(idx.packed as usize, 0);
        match &self.file {
            Source::Local(f) => f.read_exact_at(&mut buf.packed, idx.offset)?,
            Source::Object(src) => {
                let pos = self.pages.partition_point(|p| p.offset < idx.offset);
                src.page(
                    pos,
                    idx.offset,
                    idx.raw as u64,
                    buf.budget.as_deref(),
                    &mut buf.packed,
                )?;
            }
        }
        ensure!(
            crc32fast::hash(&buf.packed) == idx.crc,
            "corrupt page in {} at {}",
            self.part.file,
            idx.offset
        );
        buf.raw.resize(idx.raw as usize, 0);
        let n = if self.zstd {
            zstd::bulk::decompress_to_buffer(&buf.packed, &mut buf.raw)
                .context("zstd page decompression failed")?
        } else {
            lz4_flex::block::decompress_into(&buf.packed, &mut buf.raw)?
        };
        ensure!(n == buf.raw.len() && n >= 12, "page decompression mismatch");
        let count = le_u32(&buf.raw) as usize;
        ensure!(
            (1..=PAGE_SERIES).contains(&count) && 4 + 8 * count < n,
            "bad page directory"
        );
        Ok(count)
    }
    /// IDs are sorted and unique. Decode each touched page just once.
    pub fn collect(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        rows: &mut [Vec<Point>],
        buf: &mut Buffers,
    ) -> Result<()> {
        self.select(ids, lo, hi, rows, buf, false)
    }
    pub(super) fn select(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        rows: &mut [Vec<Point>],
        buf: &mut Buffers,
        last_only: bool,
    ) -> Result<()> {
        self.walk(ids, lo, hi, buf, |k, data| {
            codec::decode_selected(data, lo, hi, &mut rows[k], last_only)
        })
    }
    pub(super) fn walk(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        mut visit: impl FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        self.matching_pages(ids, lo, hi, |idx, range| {
            let n = self.read_page(idx, buf)?;
            let mut i = 0;
            for k in range {
                while i < n && codec::read_id(&buf.raw, i) < ids[k] {
                    i += 1;
                }
                if i == n {
                    break;
                }
                if codec::read_id(&buf.raw, i) == ids[k] {
                    visit(k, row(&buf.raw, n, i)?)?;
                    i += 1;
                }
            }
            Ok(())
        })
    }

    // Conservative page extents. A split column can appear in multiple
    // consecutive pages and a sparse page may cover gaps between IDs.
    pub(super) fn intersects(&self, ids: std::ops::Range<u32>, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi {
            return false;
        }
        let start = self.pages.partition_point(|idx| idx.last < ids.start);
        self.pages[start..]
            .iter()
            .take_while(|idx| idx.first < ids.end)
            .any(|idx| idx.lo <= hi && idx.hi >= lo)
    }

    fn matching_pages(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        mut visit: impl FnMut(&Index, std::ops::Range<usize>) -> Result<()>,
    ) -> Result<()> {
        if self.part.max < lo || self.part.min > hi || ids.is_empty() {
            return Ok(());
        }
        if self.part.late
            && let Some(s) = self.present.get()
            && !ids.iter().any(|id| s.contains(*id))
        {
            return Ok(());
        }
        let mut pos = 0;
        let mut j = 0;
        while pos < ids.len() {
            let id = ids[pos];
            j += self.pages[j..].partition_point(|idx| idx.last < id);
            if j == self.pages.len() {
                break;
            }
            let idx = &self.pages[j];
            j += 1;
            pos += ids[pos..].partition_point(|id| *id < idx.first);
            if pos == ids.len() {
                break;
            }
            if ids[pos] > idx.last {
                continue;
            }
            let end = pos + ids[pos..].partition_point(|id| *id <= idx.last);
            if idx.lo <= hi && idx.hi >= lo {
                visit(idx, pos..end)?;
            }
            // The final ID may continue in the next page. Revisit only
            // that ID, including when the current page missed the time range.
            pos = if self
                .pages
                .get(j)
                .is_some_and(|next| next.first == ids[end - 1])
            {
                end - 1
            } else {
                end
            };
        }
        Ok(())
    }
}

fn row(data: &[u8], n: usize, i: usize) -> Result<&[u8]> {
    let a = le_u32(&data[8 + i * 8..]) as usize;
    let b = if i + 1 == n {
        data.len()
    } else {
        le_u32(&data[16 + i * 8..]) as usize
    };
    ensure!(
        a >= 4 + 8 * n && a < b && b <= data.len(),
        "bad column offset"
    );
    Ok(&data[a..b])
}

pub(super) struct Builder<'a> {
    file: BufWriter<&'a mut File>,
    pacer: super::checkpoint::Pacer,
    idx: Vec<Index>,
    directory: Vec<(u32, u32)>,
    columns: Vec<u8>,
    words: Vec<u64>,
    raw: Vec<u8>,
    packed: Vec<u8>,
    offset: u64,
    count: u64,
    lo: i64,
    hi: i64,
    late: bool,
    zstd: bool,
    ids: RoaringBitmap,
}

impl<'a> Builder<'a> {
    fn new(f: &'a mut File, late: bool, rate: usize, zstd: bool) -> Self {
        let pacer = super::checkpoint::Pacer::new(rate);
        Self {
            file: BufWriter::with_capacity(pacer.chunk_size().min(1024 * 1024), f),
            pacer,
            idx: vec![],
            directory: vec![],
            columns: vec![],
            words: vec![],
            raw: vec![],
            packed: vec![],
            offset: 0,
            count: 0,
            lo: i64::MAX,
            hi: i64::MIN,
            late,
            zstd,
            ids: RoaringBitmap::new(),
        }
    }
    pub(super) fn add(&mut self, id: u32, points: &[SampleRef<'_>]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        self.ids.try_push(id)?;
        let mut tail = points;
        while !tail.is_empty() {
            let mut n = tail.len().min(COLUMN_POINTS);
            let mut plain = false;
            // Short blocks are already bounded by the per-sample limit.
            if n >= 16 {
                let mut bytes = 0;
                for (i, p) in tail[..n].iter().enumerate() {
                    bytes += p.detail.len();
                    if n > 32 && bytes >= COLUMN_DETAILS {
                        n = i + 1;
                        break;
                    }
                }
                plain = bytes == 0;
            }
            let offset = self.columns.len() as u32;
            let encoded =
                plain && codec::try_regular(&tail[..n], &mut self.columns, &mut self.words);
            if !encoded {
                n = column_cut(&tail[..n]);
            }
            let (piece, rest) = tail.split_at(n);
            ensure!(
                rest.is_empty() || piece[n - 1].ts < rest[0].ts,
                "non-increasing column boundary"
            );
            self.directory.push((id, offset));
            if !encoded {
                codec::encode(piece, &mut self.columns, &mut self.words)?;
            }
            self.lo = self.lo.min(piece[0].ts);
            self.hi = self.hi.max(piece[n - 1].ts);
            self.count += n as u64;
            if !rest.is_empty()
                || self.directory.len() == PAGE_SERIES
                || self.columns.len() >= PAGE_TARGET
            {
                self.flush()?;
            }
            tail = rest;
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.directory.is_empty() {
            return Ok(());
        }
        let n = self.directory.len() as u32;
        self.raw.clear();
        self.raw.extend_from_slice(&n.to_le_bytes());
        for (id, off) in &self.directory {
            self.raw.extend_from_slice(&id.to_le_bytes());
            self.raw.extend_from_slice(&(off + 4 + 8 * n).to_le_bytes());
        }
        self.raw.extend_from_slice(&self.columns);
        ensure!(self.raw.len() <= MAX_PAGE, "one series exceeds page size");
        let len = if self.zstd {
            let bound = zstd::zstd_safe::compress_bound(self.raw.len());
            self.packed.resize(bound, 0);
            zstd::bulk::compress_to_buffer(&self.raw, &mut self.packed, 1)
                .context("zstd page compression failed")?
        } else {
            self.packed
                .resize(lz4_flex::block::get_maximum_output_size(self.raw.len()), 0);
            lz4_flex::block::compress_into(&self.raw, &mut self.packed)?
        };
        ensure!(len <= MAX_PAGE, "compressed page too large");
        let bytes = &self.packed[..len];
        for chunk in bytes.chunks(self.pacer.chunk_size()) {
            self.file.write_all(chunk)?;
            self.pacer.account(self.file.get_ref(), chunk.len())?;
        }
        self.idx.push(Index {
            first: self.directory[0].0,
            last: self.directory.last().unwrap().0,
            lo: self.lo,
            hi: self.hi,
            offset: self.offset,
            raw: self.raw.len() as u32,
            packed: len as u32,
            crc: crc32fast::hash(bytes),
        });
        self.offset += len as u64;
        self.lo = i64::MAX;
        self.hi = i64::MIN;
        self.directory.clear();
        self.columns.clear();
        Ok(())
    }
    fn finish(mut self, file: String, level: u8) -> Result<Part> {
        self.flush()?;
        let mut index = bincode::serialize(&self.idx)?;
        self.ids.optimize();
        self.ids.serialize_into(&mut index)?;
        ensure!(index.len() <= MAX_PAGE, "segment index too large");
        self.file.write_all(&index)?;
        self.file.write_all(&(index.len() as u64).to_le_bytes())?;
        self.file
            .write_all(&crc32fast::hash(&index).to_le_bytes())?;
        self.file
            .write_all(if self.zstd { FOOTER_V3_ZSTD } else { FOOTER_V2 })?;
        self.file.flush()?;
        Ok(Part {
            file,
            level,
            late: self.late,
            count: self.count,
            min: self.idx.iter().map(|i| i.lo).min().unwrap_or(i64::MAX),
            max: self.idx.iter().map(|i| i.hi).max().unwrap_or(i64::MIN),
            size: self.offset + 20 + index.len() as u64,
        })
    }
}

/// Preserve long regular runs on either side of a gap in the existing
/// multi-page format. Short jittery runs stay in one sequential column.
fn column_cut(points: &[SampleRef<'_>]) -> usize {
    const MIN: usize = 256;
    if points.len() <= MIN {
        return points.len();
    }
    let mut start = 0;
    let mut step = points[1].ts.wrapping_sub(points[0].ts);
    for i in 2..points.len() {
        let next = points[i].ts.wrapping_sub(points[i - 1].ts);
        if next != step {
            if i - start >= MIN {
                return if start == 0 { i } else { start };
            }
            start = i - 1;
            step = next;
        }
    }
    if start > 0 && points.len() - start >= MIN {
        start
    } else {
        points.len()
    }
}

pub(super) fn generate(
    dir: &Path,
    file: String,
    level: u8,
    emit: impl FnOnce(&mut Builder<'_>) -> Result<()>,
) -> Result<Part> {
    generate_with_order(dir, file, level, false, emit)
}

pub(super) fn generate_with_order(
    dir: &Path,
    file: String,
    level: u8,
    late: bool,
    emit: impl FnOnce(&mut Builder<'_>) -> Result<()>,
) -> Result<Part> {
    let mut part = None;
    atomic_file(dir, &file, |f| {
        let mut builder = Builder::new(f, late, 0, level >= 2);
        emit(&mut builder)?;
        part = Some(builder.finish(file.clone(), level)?);
        Ok(())
    })?;
    part.context("missing generated segment part")
}

/// A batch of immutable window files has one publication point in the
/// manifest. Incomplete outputs are unreferenced and startup can reclaim them.
pub(super) fn generate_windows(
    dir: &Path,
    names: &[String],
    rate: usize,
    emit: impl FnOnce(&mut [Builder<'_>]) -> Result<()>,
) -> Result<Vec<Part>> {
    let mut files = Vec::with_capacity(names.len());
    let result = (|| {
        for name in names {
            files.push(File::create_new(dir.join(name))?);
        }
        let mut builders: Vec<_> = files
            .iter_mut()
            .map(|f| Builder::new(f, false, rate, false))
            .collect();
        emit(&mut builders)?;
        let parts = builders
            .into_iter()
            .zip(names)
            .map(|(b, name)| b.finish(name.clone(), 0))
            .collect::<Result<Vec<_>>>()?;
        for (file, part) in files.iter().zip(&parts) {
            if part.count > 0 {
                file.sync_all()?;
            }
        }
        super::journal::sync_dir(dir)?;
        Ok(parts)
    })();
    if result.is_err() {
        for name in &names[..files.len()] {
            super::checkpoint::remove(dir, name);
        }
    }
    result
}

pub fn seal(
    dir: &Path,
    file: String,
    head: &Head,
    late: bool,
    latest: &mut [Last],
    rate: usize,
    zstd: bool,
) -> Result<Arc<Segment>> {
    let mut part = None;
    atomic_file(dir, &file, |f| {
        let mut builder = Builder::new(f, late, rate, zstd);
        let mut series = Vec::new();
        for id in 0..head.series_bound() as u32 {
            series.clear();
            head.visit(id, head.len(), i64::MIN, i64::MAX, |p, is_late| {
                if late == is_late {
                    series.push(p)
                }
                true
            });
            if series.is_empty() {
                continue;
            }
            if late {
                series.sort_unstable_by_key(|p| p.ts)
            } else {
                latest[id as usize] = Last::from_sample(series[0]);
                series.reverse()
            }
            builder.add(id, &series)?;
        }
        part = Some(builder.finish(file.clone(), 0)?);
        Ok(())
    })?;
    Ok(Arc::new(Segment::open(
        dir,
        part.context("missing sealed segment part")?,
    )?))
}

pub(super) struct Cursor<'a> {
    segment: &'a Segment,
    buf: Buffers,
    page: usize,
    n: usize,
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(segment: &'a Segment) -> Result<Self> {
        let mut this = Self {
            segment,
            buf: Buffers::default(),
            page: 0,
            n: 0,
            pos: 0,
        };
        this.next_page()?;
        Ok(this)
    }
    fn next_page(&mut self) -> Result<()> {
        self.n = if let Some(idx) = self.segment.pages.get(self.page) {
            self.page += 1;
            self.segment.read_page(idx, &mut self.buf)?
        } else {
            0
        };
        self.pos = 0;
        Ok(())
    }
    pub(super) fn id(&self) -> Option<SeriesId> {
        (self.pos < self.n).then(|| codec::read_id(&self.buf.raw, self.pos))
    }
    pub(super) fn take(&mut self, out: &mut Vec<Point>) -> Result<()> {
        let id = self.id().context("cursor exhausted")?;
        while self.id() == Some(id) {
            let data = row(&self.buf.raw, self.n, self.pos)?;
            codec::decode(data, i64::MIN, i64::MAX, out)?;
            self.pos += 1;
            if self.pos == self.n {
                self.next_page()?;
            }
        }
        Ok(())
    }
}

/// Merge one row at a time. No memory proportional to the number of input series.
pub fn merge(
    dir: &Path,
    file: String,
    inputs: &[Arc<Segment>],
    level: u8,
    retain_from: i64,
    rate: usize,
    zstd: bool,
) -> Result<Arc<Segment>> {
    let mut part = None;
    atomic_file(dir, &file, |f| {
        let late = inputs.iter().all(|p| p.part.late);
        let mut builder = Builder::new(f, late, rate, zstd);
        let mut cursors = inputs
            .iter()
            .map(|s| Cursor::new(s))
            .collect::<Result<Vec<_>>>()?;
        let mut series = Vec::new();
        while let Some(id) = cursors.iter().filter_map(Cursor::id).min() {
            series.clear();
            for c in &mut cursors {
                if c.id() == Some(id) {
                    c.take(&mut series)?;
                }
            }
            if !series.is_sorted_by_key(|p| p.ts) {
                series.sort_unstable_by_key(|p| p.ts);
            }
            let first = series.partition_point(|p| p.ts < retain_from);
            let mut current = smallvec::SmallVec::<[SampleRef<'_>; 64]>::new();
            current.extend(series[first..].iter().map(Point::as_ref));
            builder.add(id, &current)?;
        }
        part = Some(builder.finish(file.clone(), level)?);
        Ok(())
    })?;
    Ok(Arc::new(Segment::open(
        dir,
        part.context("missing sealed segment part")?,
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn gaps_preserve_row_counts_page_bounds_and_seeks_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut ts = vec![1];
        ts.extend((0..512).map(|i| 1000 + 2 * i));
        ts.extend((0..330).map(|i| 2500 + 3 * i));
        ts.push(4000);
        let points: Vec<_> = ts.iter().map(|&t| SampleRef::float(t, t as f64)).collect();
        let part = generate(dir.path(), "gaps.zms".into(), 0, |out| {
            out.add(4, &points)?;
            out.add(9, &points)
        })
        .unwrap();
        assert_eq!(
            (part.min, part.max, part.count),
            (1, 4000, ts.len() as u64 * 2)
        );
        let seg = Segment::open(dir.path(), part).unwrap();
        let mut buf = Buffers::default();
        for (lo, hi) in [
            (0, 4001),
            (2, 999),
            (1000, 1001),
            (2022, 2500),
            (3487, 4000),
        ] {
            let mut rows = vec![vec![]; 3];
            seg.collect(&[4, 5, 9], lo, hi, &mut rows, &mut buf)
                .unwrap();
            assert_eq!(rows[0], rows[2]);
            assert!(rows[1].is_empty());
            let got: Vec<_> = rows[0].iter().map(|p| (p.ts, p.bits)).collect();
            let want: Vec<_> = ts
                .iter()
                .copied()
                .filter(|t| (lo..=hi).contains(t))
                .map(|t| (t, (t as f64).to_bits()))
                .collect();
            assert_eq!(got, want);
        }
    }

    #[test]
    fn split_columns_survive_seeks_predecessor_lookups_merge_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let n = 2 * COLUMN_POINTS as i64 + 3;
        let mut parts = vec![];
        for k in 0..2 {
            let name = format!("hot-{k}.zms");
            let part = generate(dir.path(), name, 0, |out| {
                let points: Vec<_> = (0..n)
                    .map(|i| SampleRef::float(2 * i + k, -(i as f64)))
                    .collect();
                out.add(0, &points[..1])?;
                out.add(1, &points)?;
                out.add(3, &points[points.len() - 1..])
            })
            .unwrap();
            parts.push(Arc::new(Segment::open(dir.path(), part).unwrap()));
        }
        let merged = merge(
            dir.path(),
            "merged.zms".into(),
            &parts,
            1,
            i64::MIN,
            0,
            false,
        )
        .unwrap();
        let reopened = Segment::open(dir.path(), merged.part.clone()).unwrap();
        let mut buf = Buffers::default();
        for (lo, hi) in [(0, 2 * n), (8190, 8194), (16385, 16386), (32769, 40000)] {
            assert!(reopened.intersects(1..2, lo, hi));
            let mut rows = vec![vec![]; 4];
            reopened
                .collect(&[0, 1, 2, 3], lo, hi, &mut rows, &mut buf)
                .unwrap();
            let expected: Vec<_> = (lo..=hi.min(2 * n - 1))
                .map(|i| (i, (-((i / 2) as f64)).to_bits()))
                .collect();
            let actual: Vec<_> = rows[1].iter().map(|p| (p.ts, p.bits)).collect();
            assert_eq!(actual, expected);
            assert!(rows[2].is_empty());
            for (idx, ts) in [(0, [0, 1]), (3, [2 * n - 2, 2 * n - 1])] {
                let expected: Vec<_> = ts.into_iter().filter(|t| (lo..=hi).contains(t)).collect();
                assert_eq!(rows[idx].iter().map(|p| p.ts).collect::<Vec<_>>(), expected);
            }
            let mut last = vec![vec![]];
            reopened
                .select(&[1], lo, hi, &mut last, &mut buf, true)
                .unwrap();
            assert_eq!(last[0].last(), rows[1].last());
        }
    }

    #[test]
    fn zstd_cold_segments_roundtrip_and_shrink_disk() {
        let dir = tempfile::tempdir().unwrap();
        let emit = |out: &mut Builder<'_>| {
            for id in 0..256u32 {
                let pts: Vec<_> = (0..128)
                    .map(|k| {
                        let x = (id.wrapping_mul(0x9e37_79b9)
                            ^ (k as u32).wrapping_mul(0x85eb_ca6b))
                            & 0x3fff;
                        SampleRef::float(1_700_000_000_000 + k * 2000, x as f64)
                    })
                    .collect();
                out.add(id, &pts)?;
            }
            Ok(())
        };
        let hot = generate(dir.path(), "hot-l0.zms".into(), 0, emit).unwrap();
        let cold = generate(dir.path(), "cold-l2.zms".into(), 2, emit).unwrap();
        assert!(
            cold.size < hot.size,
            "expected Zstd L2 ({}) < LZ4 L0 ({})",
            cold.size,
            hot.size
        );
        let seg_hot = Segment::open(dir.path(), hot).unwrap();
        let seg_cold = Segment::open(dir.path(), cold).unwrap();
        assert!(!seg_hot.zstd && seg_cold.zstd);
        let mut vbuf = Vec::new();
        seg_cold.verify(&mut vbuf).unwrap();
        let mut buf = Buffers::default();
        let ids: Vec<u32> = (0..256).step_by(7).collect();
        let mut rows_hot = vec![vec![]; ids.len()];
        let mut rows_cold = vec![vec![]; ids.len()];
        seg_hot
            .collect(&ids, i64::MIN, i64::MAX, &mut rows_hot, &mut buf)
            .unwrap();
        seg_cold
            .collect(&ids, i64::MIN, i64::MAX, &mut rows_cold, &mut buf)
            .unwrap();
        assert_eq!(rows_hot, rows_cold);
        assert_eq!(
            seg_hot.present_ids().unwrap(),
            seg_cold.present_ids().unwrap()
        );
    }

    #[test]
    fn corrupt_and_truncated_segments_fail_cleanly_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let pts = [SampleRef::float(100, 1.5), SampleRef::float(200, 2.5)];
        let part = generate(dir.path(), "valid.zms".into(), 0, |b| b.add(0, &pts)).unwrap();
        let original = std::fs::read(dir.path().join("valid.zms")).unwrap();

        // Truncated file lengths (including < 20-byte footer).
        for short in [0usize, 1, 19, 20, original.len() - 1] {
            let mut p = part.clone();
            p.size = short as u64;
            std::fs::write(dir.path().join("valid.zms"), &original[..short]).unwrap();
            assert!(Segment::open(dir.path(), p).is_err(), "short={short}");
        }

        // Corrupted footer magic, index CRC, and page payload CRC.
        for (label, pos) in [
            ("magic", original.len() - 1),
            ("index_crc", original.len() - 10),
            ("index_len", original.len() - 19),
        ] {
            let mut bad = original.clone();
            bad[pos] ^= 0x55;
            std::fs::write(dir.path().join("valid.zms"), &bad).unwrap();
            assert!(
                Segment::open(dir.path(), part.clone()).is_err(),
                "label={label}"
            );
        }

        let mut bad_page = original.clone();
        bad_page[0] ^= 0x01;
        std::fs::write(dir.path().join("valid.zms"), &bad_page).unwrap();
        let seg = Segment::open(dir.path(), part).unwrap();
        assert!(seg.verify(&mut Vec::new()).is_err());
        let mut rows = vec![vec![]];
        assert!(
            seg.collect(&[0], i64::MIN, i64::MAX, &mut rows, &mut Buffers::default())
                .is_err()
        );
    }
}

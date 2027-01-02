//! Immutable, checksummed v0.7 column segments (`ZMSEG007`): Standard + MiniBlock pages,
//! clustering, parallel Rayon seal/merge, coalesced `io_uring`/POSIX reads, unified page cache.
use super::{
    codec::{
        self,
        miniblock::{MiniCursor, MiniHeader, MiniPageBuilder, MiniPageView},
    },
    head::{Head, Last, LatestSummary, last_from_sample},
    journal::{atomic_file, le_u32, le_u64, read_tail},
};
use crate::{
    catalog::Catalog,
    model::{Point, SampleRef, SeriesId},
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use std::{
    cell::RefCell,
    fs::File,
    io::{BufWriter, Write},
    os::unix::fs::FileExt,
    path::Path,
    sync::Arc,
};

pub(super) mod cache;
mod cluster;

const FOOTER_V7: &[u8; 8] = b"ZMSEG007";
pub(super) const PAGE_TARGET: usize = 128 * 1024;
pub(super) const PAGE_SERIES: usize = 8192;
const MAX_PAGE: usize = 256 * 1024 * 1024;
const COLUMN_POINTS: usize = 8192;
const COLUMN_DETAILS: usize = 2 * 1024 * 1024;
pub(super) const PAGE_KIND_STANDARD: u8 = 0;
pub(super) const PAGE_KIND_MINIBLOCK: u8 = 1;
const IDX_FLAG_ZSTD: u8 = 1;
const IDX_FLAG_CLUSTERED: u8 = 2;
const IDX_FLAG_INDEX_LZ4: u8 = 4;
const ZSTD_LEVEL: i32 = 3;
const COMPRESS_BATCH: usize = 16;
const MERGE_CHUNK: usize = 2048;
const PAR_WAVE_CHUNKS: usize = 16;
pub(super) const COALESCE_GAP: u64 = 64 * 1024;
pub(super) const COALESCE_MAX: u64 = 4 * 1024 * 1024;
pub(super) const URING_SPAN_MAX: u64 = 2 * 1024 * 1024;
pub(super) const URING_WAVE_MAX_SPANS: usize = 16;
pub(super) const URING_WAVE_MAX_BYTES: u64 = 4 * 1024 * 1024;
const FADVISE_LOOKAHEAD_BYTES: u64 = 12 * 1024 * 1024;

thread_local! {
    static ZSTD_DCTX: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
    static ZSTD_CCTX: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
}

fn with_zstd_dctx<R>(
    f: impl FnOnce(&mut zstd::bulk::Decompressor<'static>) -> Result<R>,
) -> Result<R> {
    ZSTD_DCTX.with(|c| {
        let mut s = c.borrow_mut();
        let d = match s.as_mut() {
            Some(d) => d,
            None => s.insert(zstd::bulk::Decompressor::new().context("zstd decompressor init")?),
        };
        f(d)
    })
}

fn compress_raw(raw: &[u8], zstd: bool) -> Result<Vec<u8>> {
    if !zstd {
        return Ok(lz4_flex::block::compress(raw));
    }
    ZSTD_CCTX.with(|c| {
        let mut s = c.borrow_mut();
        let c = match s.as_mut() {
            Some(c) => c,
            None => {
                s.insert(zstd::bulk::Compressor::new(ZSTD_LEVEL).context("zstd compressor init")?)
            }
        };
        c.compress(raw).context("zstd page compression failed")
    })
}

#[inline]
pub(super) fn ensure_buf_len(buf: &mut Vec<u8>, len: usize) -> &mut [u8] {
    if buf.len() < len {
        buf.resize(len, 0);
    }
    &mut buf[..len]
}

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

#[derive(Serialize, Deserialize, Debug, Clone)]
pub(super) struct Index {
    pub(super) first: u32,
    pub(super) last: u32,
    pub(super) lo: i64,
    pub(super) hi: i64,
    pub(super) offset: u64,
    pub(super) packed: u32,
    pub(super) raw: u32,
    pub(super) crc: u32,
    pub(super) kind: u8,
}

struct ClusterIndex {
    page_of_rank: Box<[u16]>,
    multi_pages: Box<[(u32, u32, u32)]>,
}
impl ClusterIndex {
    #[inline]
    fn page_range(&self, id: SeriesId, rank: usize) -> std::ops::Range<usize> {
        let slot = self.page_of_rank[rank];
        if slot != u16::MAX {
            return slot as usize..slot as usize + 1;
        }
        let i = self
            .multi_pages
            .binary_search_by_key(&id, |&(s, _, _)| s)
            .expect("validated multi_pages");
        let (_, s, c) = self.multi_pages[i];
        s as usize..(s + c) as usize
    }
}

enum Source {
    Local(File),
    Object(Box<super::object::raw::Source>),
}

pub struct Segment {
    pub(super) cache_id: u64,
    pub(super) input_id: u64,
    pub part: Part,
    pub created_ms: i64,
    file: Source,
    pub(super) pages: Vec<Index>,
    present: RoaringBitmap,
    cluster: Option<ClusterIndex>,
    zstd: bool,
}

#[derive(Clone, Copy)]
pub(super) struct PageRef<'a> {
    pub(super) kind: u8,
    pub(super) raw: &'a [u8],
    pub(super) count: usize,
    pub(super) mini: Option<MiniHeader>,
}
impl<'a> PageRef<'a> {
    #[inline]
    pub(super) fn from_raw(kind: u8, raw: &'a [u8], count: usize) -> Self {
        Self {
            kind,
            raw,
            count,
            mini: None,
        }
    }
    #[inline]
    pub(super) fn from_cached(p: &'a cache::CachedPage) -> Self {
        Self {
            kind: p.kind,
            raw: &p.raw,
            count: p.series_count,
            mini: p.mini,
        }
    }
    fn mini_view(&self) -> Result<Option<MiniPageView<'a>>> {
        (self.kind == PAGE_KIND_MINIBLOCK)
            .then(|| {
                self.mini.map_or_else(
                    || MiniPageView::parse(self.raw),
                    |h| Ok(MiniPageView::from_header(self.raw, h)),
                )
            })
            .transpose()
    }
}

#[derive(Clone)]
pub(super) enum HitKs {
    Range(std::ops::Range<usize>),
    Slice(std::ops::Range<usize>),
}
pub(super) struct PageHit {
    pub(super) page_idx: usize,
    pub(super) ks: HitKs,
}
#[derive(Default)]
pub(super) struct PagePlanBuf {
    pub(super) pages: Vec<PageHit>,
    pub(super) ks: Vec<usize>,
    hits_scratch: Vec<(u32, usize)>,
    counts_scratch: Vec<u32>,
}
impl PagePlanBuf {
    #[inline]
    pub(super) fn iter_ks(&self, hit: &PageHit) -> HitKsIter<'_> {
        match &hit.ks {
            HitKs::Range(r) => HitKsIter::Range(r.clone()),
            HitKs::Slice(r) => HitKsIter::Slice(self.ks[r.clone()].iter()),
        }
    }
    #[inline]
    pub(super) fn ks_len(&self, hit: &PageHit) -> usize {
        match &hit.ks {
            HitKs::Range(r) | HitKs::Slice(r) => r.len(),
        }
    }
}
pub(super) enum HitKsIter<'a> {
    Range(std::ops::Range<usize>),
    Slice(std::slice::Iter<'a, usize>),
}
impl Iterator for HitKsIter<'_> {
    type Item = usize;
    #[inline]
    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Range(r) => r.next(),
            Self::Slice(it) => it.next().copied(),
        }
    }
    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Range(r) => r.size_hint(),
            Self::Slice(it) => it.size_hint(),
        }
    }
}

#[derive(Default)]
pub struct Buffers {
    pub(super) budget: Option<Arc<super::object::Budget>>,
    pub(super) packed: Vec<u8>,
    pub(super) raw: Vec<u8>,
    pub(super) io_buf: Vec<u8>,
    pub(super) io_buf_next: Vec<u8>,
    pub(super) plan: PagePlanBuf,
    pub(super) words: Vec<u64>,
    pub(super) pairs: Vec<[u64; 2]>,
}
impl Buffers {
    pub(super) fn for_snapshot(snapshot: &super::Snapshot) -> Self {
        Self {
            budget: Some(snapshot.cold.clone()),
            ..Default::default()
        }
    }
}

/// Double-buffered `io_uring` wave pipeline overlapping wave K+1 reads with wave K processing.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_uring_waves<W>(
    file: &File,
    slabs: (&mut Vec<u8>, &mut Vec<u8>),
    mut cur: W,
    mut plans_of: impl FnMut(&W) -> &[zm_core::io_uring::OwnedReadPlan],
    mut next_fn: impl FnMut(&W) -> Option<W>,
    mut after_submit: impl FnMut(&W),
    check: &impl Fn() -> Result<()>,
    mut on_wave: impl FnMut(&mut W, &zm_core::io_uring::CompletedReads, bool) -> Result<()>,
) -> Result<W> {
    let (mut a, mut b) = (std::mem::take(slabs.0), std::mem::take(slabs.1));
    let res = (|| -> Result<W> {
        let mut done =
            zm_core::io_uring::submit_reads(file, plans_of(&cur), std::mem::take(&mut a))?
                .finish()?;
        loop {
            let next = next_fn(&cur);
            let flight = match next {
                Some(ref nw) => {
                    let f = zm_core::io_uring::submit_reads(
                        file,
                        plans_of(nw),
                        std::mem::take(&mut b),
                    )?;
                    after_submit(nw);
                    Some(f)
                }
                None => None,
            };
            on_wave(&mut cur, &done, flight.is_some())?;
            let recycled = done.into_slab();
            let Some(flight) = flight else {
                a = recycled;
                return Ok(cur);
            };
            if let Err(err) = check() {
                (b, a) = (flight.take_slab(), recycled);
                return Err(err);
            }
            done = flight.finish()?;
            b = recycled;
            cur = next.unwrap();
        }
    })();
    if a.capacity() > slabs.0.capacity() {
        *slabs.0 = a;
    }
    if b.capacity() > slabs.1.capacity() {
        *slabs.1 = b;
    }
    res
}

impl Segment {
    #[inline]
    pub(super) fn local(&self) -> bool {
        matches!(self.file, Source::Local(_))
    }
    #[inline]
    pub(super) fn local_file(&self) -> Option<&File> {
        match &self.file {
            Source::Local(f) => Some(f),
            Source::Object(_) => None,
        }
    }
    #[inline]
    pub(super) fn is_zstd(&self) -> bool {
        self.zstd
    }
    #[cfg(test)]
    #[inline]
    pub(super) fn is_clustered(&self) -> bool {
        self.cluster.is_some()
    }

    pub(super) fn archive_source(
        &self,
        header: super::object::Header,
    ) -> Result<(File, super::object::RawPart)> {
        let Source::Local(file) = &self.file else {
            anyhow::bail!("expected local raw segment")
        };
        let (mut pages, mut sha, mut data, mut offset) = (
            Vec::with_capacity(self.pages.len()),
            super::object::raw::start_hash(&header)?,
            vec![],
            0,
        );
        for page in &self.pages {
            let slice = ensure_buf_len(&mut data, page.packed as usize);
            file.read_exact_at(slice, page.offset)?;
            ensure!(
                crc32fast::hash(slice) == page.crc,
                "damaged raw page before upload"
            );
            sha.update(slice);
            pages.push(crate::codec::sha256(slice));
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
        let (offset, created, n) = (
            src.part.object.offset,
            src.part.object.header.last,
            src.part.hashes.len(),
        );
        let bytes = &src.part.index;
        ensure!(bytes.len() >= 20, "short archived raw index");
        let pos = bytes.len() - 20;
        let foot = &bytes[pos..];
        ensure!(
            &foot[12..] == FOOTER_V7
                && le_u64(foot) == pos as u64
                && le_u32(&foot[8..]) == crc32fast::hash(&bytes[..pos]),
            "invalid archived raw index"
        );
        let idx = src.part.clone();
        let seg = Self::indexed(
            part,
            Source::Object(Box::new(src)),
            created,
            offset,
            &idx.index[..pos],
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
            .map_or_else(super::now_ms, |d| d.as_millis() as i64);
        ensure!(
            size == part.size && size >= 20,
            "unexpected length of {}",
            part.file
        );
        let foot = read_tail(&mut file, 20)?;
        ensure!(
            &foot[12..] == FOOTER_V7,
            "unsupported segment {}",
            part.file
        );
        let len_u64 = le_u64(&foot);
        ensure!(
            len_u64 > 0 && len_u64 <= MAX_PAGE as u64 && len_u64 + 20 <= size,
            "invalid index length"
        );
        let (mut buf, index_start) = (vec![0; len_u64 as usize], size - 20 - len_u64);
        file.read_exact_at(&mut buf, index_start)?;
        ensure!(
            crc32fast::hash(&buf) == le_u32(&foot[8..]),
            "corrupt index {}",
            part.file
        );
        Self::indexed(part, Source::Local(file), created_ms, index_start, &buf)
    }

    fn indexed(
        part: Part,
        file: Source,
        created_ms: i64,
        index_start: u64,
        raw_index: &[u8],
    ) -> Result<Self> {
        ensure!(!raw_index.is_empty(), "empty segment index");
        let flags = raw_index[0];
        ensure!(
            flags & !(IDX_FLAG_ZSTD | IDX_FLAG_CLUSTERED | IDX_FLAG_INDEX_LZ4) == 0,
            "invalid index flags"
        );
        let (zstd, clustered) = (flags & IDX_FLAG_ZSTD != 0, flags & IDX_FLAG_CLUSTERED != 0);
        let unpacked;
        let mut reader: &[u8] = if flags & IDX_FLAG_INDEX_LZ4 != 0 {
            ensure!(raw_index.len() >= 5, "truncated compressed index");
            let raw_len = le_u32(&raw_index[1..]) as usize;
            ensure!(raw_len <= MAX_PAGE, "oversized segment index");
            unpacked = lz4_flex::block::decompress(&raw_index[5..], raw_len)
                .context("segment index decompression failed")?;
            ensure!(unpacked.len() == raw_len, "segment index length mismatch");
            &unpacked
        } else {
            &raw_index[1..]
        };
        let pages: Vec<Index> = bincode::deserialize_from(&mut reader)?;
        let present = RoaringBitmap::deserialize_from(&mut reader)?;
        let cluster = if clustered {
            let page_of_rank: Vec<u16> = bincode::deserialize_from(&mut reader)?;
            let multi_pages: Vec<(u32, u32, u32)> = bincode::deserialize_from(&mut reader)?;
            ensure!(
                page_of_rank.len() as u64 == present.len()
                    && multi_pages.windows(2).all(|w| w[0].0 < w[1].0),
                "invalid cluster index"
            );
            let mut sentinels = 0usize;
            for (rank, id) in present.iter().enumerate() {
                let slot = page_of_rank[rank];
                if slot == u16::MAX {
                    sentinels += 1;
                    let i = multi_pages
                        .binary_search_by_key(&id, |&(s, _, _)| s)
                        .ok()
                        .context("missing multi_pages entry")?;
                    let (_, s, c) = multi_pages[i];
                    ensure!(
                        c >= 1
                            && (s as usize)
                                .checked_add(c as usize)
                                .is_some_and(|e| e <= pages.len()),
                        "invalid multi_pages entry"
                    );
                } else {
                    ensure!((slot as usize) < pages.len(), "page_of_rank out of bounds");
                }
            }
            ensure!(
                sentinels == multi_pages.len(),
                "extraneous multi_pages entry"
            );
            Some(ClusterIndex {
                page_of_rank: page_of_rank.into_boxed_slice(),
                multi_pages: multi_pages.into_boxed_slice(),
            })
        } else {
            None
        };
        ensure!(reader.is_empty(), "trailing index bytes");
        let (mut next, mut prev) = (0u64, None);
        for idx in &pages {
            ensure!(
                idx.offset == next
                    && idx.first <= idx.last
                    && idx.lo <= idx.hi
                    && (clustered || prev.is_none_or(|id| id <= idx.first))
                    && idx.raw as usize <= MAX_PAGE
                    && idx.packed as usize <= MAX_PAGE
                    && (idx.kind == PAGE_KIND_STANDARD || idx.kind == PAGE_KIND_MINIBLOCK),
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
            created_ms,
            file,
            pages,
            present,
            cluster,
            zstd,
        })
    }

    #[inline]
    pub(super) fn present_ids_cached(&self) -> Option<&RoaringBitmap> {
        Some(&self.present)
    }
    #[inline]
    pub(super) fn present_ids(&self) -> Result<&RoaringBitmap> {
        Ok(&self.present)
    }

    pub(super) fn overlapping_present_ids(&self, lo: i64, hi: i64) -> Result<RoaringBitmap> {
        if self.part.max < lo || self.part.min > hi {
            return Ok(RoaringBitmap::new());
        }
        if self.part.min >= lo && self.part.max <= hi {
            return Ok(self.present.clone());
        }
        let mut out = RoaringBitmap::new();
        if let Some(cl) = &self.cluster {
            let active: Vec<_> = self
                .pages
                .iter()
                .map(|i| i.lo <= hi && i.hi >= lo)
                .collect();
            if active.iter().all(|&v| v) {
                return Ok(self.present.clone());
            }
            if !active.iter().any(|&v| v) {
                return Ok(out);
            }
            return Ok(RoaringBitmap::from_sorted_iter(
                self.present.iter().enumerate().filter_map(|(rank, id)| {
                    active[cl.page_range(id, rank)]
                        .iter()
                        .any(|&v| v)
                        .then_some(id)
                }),
            )
            .expect("sorted present ids"));
        }
        for idx in &self.pages {
            if idx.lo <= hi && idx.hi >= lo {
                out.insert_range(idx.first..=idx.last);
            }
        }
        if !out.is_empty() {
            out &= &self.present;
        }
        Ok(out)
    }

    #[inline]
    pub(super) fn has_overlapping_page(&self, id: u32, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi || !self.present.contains(id) {
            return false;
        }
        if let Some(cl) = &self.cluster {
            return self.pages[cl.page_range(id, (self.present.rank(id) - 1) as usize)]
                .iter()
                .any(|i| i.lo <= hi && i.hi >= lo);
        }
        let s = self.pages.partition_point(|i| i.last < id);
        self.pages[s..]
            .iter()
            .take_while(|i| i.first <= id)
            .any(|i| i.lo <= hi && i.hi >= lo)
    }

    pub(super) fn intersects(&self, ids: std::ops::Range<u32>, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi || ids.is_empty() {
            return false;
        }
        if self.cluster.is_some() {
            return self.present.range_cardinality(ids.start..=ids.end - 1) > 0
                && ((self.part.min >= lo && self.part.max <= hi)
                    || ids
                        .into_iter()
                        .any(|id| self.has_overlapping_page(id, lo, hi)));
        }
        let s = self.pages.partition_point(|i| i.last < ids.start);
        self.pages[s..]
            .iter()
            .take_while(|i| i.first < ids.end)
            .any(|i| i.lo <= hi && i.hi >= lo)
    }

    pub(super) fn plan_pages(&self, ids: &[u32], lo: i64, hi: i64, plan: &mut PagePlanBuf) {
        plan.pages.clear();
        plan.ks.clear();
        if self.part.max < lo || self.part.min > hi || ids.is_empty() || self.pages.is_empty() {
            return;
        }
        if let Some(cl) = &self.cluster {
            plan.hits_scratch.clear();
            let push = |hits: &mut Vec<(u32, usize)>, id: u32, rank: usize, k: usize| {
                for p in cl.page_range(id, rank) {
                    if self.pages[p].lo <= hi && self.pages[p].hi >= lo {
                        hits.push((p as u32, k));
                    }
                }
            };
            let containers = (self.present.max().unwrap_or(0) / 65_536 + 1) as u64;
            if (ids.len() as u64).saturating_mul(containers + 8) < self.present.len() * 2 {
                for (k, &id) in ids.iter().enumerate() {
                    if self.present.contains(id) {
                        push(
                            &mut plan.hits_scratch,
                            id,
                            (self.present.rank(id) - 1) as usize,
                            k,
                        );
                    }
                }
            } else {
                let mut k = 0usize;
                for (rank, pid) in self.present.iter().enumerate() {
                    while k < ids.len() && ids[k] < pid {
                        k += 1;
                    }
                    if k == ids.len() {
                        break;
                    }
                    if ids[k] == pid {
                        push(&mut plan.hits_scratch, pid, rank, k);
                        k += 1;
                    }
                }
            }
            if plan.hits_scratch.is_empty() {
                return;
            }
            if plan.hits_scratch.len() < 256 || plan.hits_scratch.len() * 4 < self.pages.len() {
                plan.hits_scratch.sort_unstable();
                let mut s = 0usize;
                while s < plan.hits_scratch.len() {
                    let (p, ks_s) = (plan.hits_scratch[s].0, plan.ks.len());
                    while s < plan.hits_scratch.len() && plan.hits_scratch[s].0 == p {
                        plan.ks.push(plan.hits_scratch[s].1);
                        s += 1;
                    }
                    plan.pages.push(PageHit {
                        page_idx: p as usize,
                        ks: HitKs::Slice(ks_s..plan.ks.len()),
                    });
                }
            } else {
                plan.counts_scratch.clear();
                plan.counts_scratch.resize(self.pages.len(), 0);
                for &(p, _) in &plan.hits_scratch {
                    plan.counts_scratch[p as usize] += 1;
                }
                let mut run = 0usize;
                for (p, slot) in plan.counts_scratch.iter_mut().enumerate() {
                    let c = *slot as usize;
                    *slot = run as u32;
                    if c > 0 {
                        plan.pages.push(PageHit {
                            page_idx: p,
                            ks: HitKs::Slice(run..run + c),
                        });
                        run += c;
                    }
                }
                plan.ks.resize(run, 0);
                for &(p, k) in &plan.hits_scratch {
                    let dst = &mut plan.counts_scratch[p as usize];
                    plan.ks[*dst as usize] = k;
                    *dst += 1;
                }
            }
            return;
        }
        if self.part.late && !ids.iter().any(|id| self.present.contains(*id)) {
            return;
        }
        let (mut pos, mut j) = (0usize, 0usize);
        while pos < ids.len() {
            j += self.pages[j..].partition_point(|idx| idx.last < ids[pos]);
            if j == self.pages.len() {
                break;
            }
            let (page_idx, idx) = (j, &self.pages[j]);
            j += 1;
            pos += ids[pos..].partition_point(|&id| id < idx.first);
            if pos == ids.len() {
                break;
            }
            if ids[pos] > idx.last {
                continue;
            }
            let end = pos + ids[pos..].partition_point(|&id| id <= idx.last);
            if idx.lo <= hi && idx.hi >= lo {
                plan.pages.push(PageHit {
                    page_idx,
                    ks: HitKs::Range(pos..end),
                });
            }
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
    }

    #[inline]
    pub(super) fn read_local_range(&self, offset: u64, dst: &mut [u8]) -> Result<()> {
        let Source::Local(f) = &self.file else {
            anyhow::bail!("read_local_range on remote segment")
        };
        Ok(f.read_exact_at(dst, offset)?)
    }
    pub(super) fn read_remote_packed(
        &self,
        page_idx: usize,
        idx: &Index,
        budget: Option<&super::object::Budget>,
        packed: &mut Vec<u8>,
    ) -> Result<()> {
        let Source::Object(src) = &self.file else {
            anyhow::bail!("read_remote_packed on local segment")
        };
        src.page(
            page_idx,
            idx.offset,
            idx.raw as u64,
            budget,
            ensure_buf_len(packed, idx.packed as usize),
        )?;
        Ok(())
    }

    pub(super) fn decompress_into(
        &self,
        idx: &Index,
        packed: &[u8],
        raw_out: &mut [u8],
    ) -> Result<()> {
        ensure!(
            crc32fast::hash(packed) == idx.crc,
            "corrupt page in {} at {}",
            self.part.file,
            idx.offset
        );
        let n = if self.zstd {
            with_zstd_dctx(|d| {
                d.decompress_to_buffer(packed, raw_out)
                    .context("zstd page decompression failed")
            })?
        } else {
            lz4_flex::block::decompress_into(packed, raw_out)?
        };
        ensure!(n == idx.raw as usize, "page decompression mismatch");
        Ok(())
    }
    pub(super) fn decompress_owned(&self, idx: &Index, packed: &[u8]) -> Result<Box<[u8]>> {
        let mut raw = vec![0; idx.raw as usize];
        self.decompress_into(idx, packed, &mut raw)?;
        Ok(raw.into_boxed_slice())
    }
    fn decompress_page(&self, idx: &Index, packed: &[u8], raw_out: &mut Vec<u8>) -> Result<usize> {
        let dst = ensure_buf_len(raw_out, idx.raw as usize);
        self.decompress_into(idx, packed, dst)?;
        validate_raw_page(&raw_out[..idx.raw as usize], idx.kind)
    }

    fn coalesce_plan_span(
        &self,
        plan: &PagePlanBuf,
        start: usize,
        max_span: u64,
    ) -> (usize, u64, u64) {
        let first = &self.pages[plan.pages[start].page_idx];
        let (s, mut e, mut j) = (first.offset, first.offset + first.packed as u64, start + 1);
        while j < plan.pages.len() {
            let next = &self.pages[plan.pages[j].page_idx];
            let ne = next.offset + next.packed as u64;
            if next.offset.saturating_sub(e) <= COALESCE_GAP && ne - s <= max_span {
                (e, j) = (ne, j + 1);
            } else {
                break;
            }
        }
        (j, s, e)
    }

    fn plan_walk_wave(
        &self,
        plan: &PagePlanBuf,
        start: usize,
        max_bytes: u64,
    ) -> (
        usize,
        Vec<(usize, usize, u64)>,
        Vec<zm_core::io_uring::OwnedReadPlan>,
    ) {
        let (mut i, mut bytes, mut spans, mut reads) = (start, 0u64, Vec::new(), Vec::new());
        while i < plan.pages.len() && spans.len() < URING_WAVE_MAX_SPANS {
            let p_len = self.pages[plan.pages[i].page_idx].packed as u64;
            let cap = max_bytes.saturating_sub(bytes).min(URING_SPAN_MAX);
            if !spans.is_empty() && p_len > cap {
                break;
            }
            let (j, s, e) = self.coalesce_plan_span(plan, i, cap.max(p_len));
            spans.push((i, j, s));
            reads.push(zm_core::io_uring::OwnedReadPlan {
                offset: s,
                len: (e - s) as usize,
            });
            bytes += e - s;
            i = j;
        }
        (i, spans, reads)
    }

    pub(super) fn walk_coalesced(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        mut visit: impl FnMut(&Index, PageRef<'_>, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        let mut plan = std::mem::take(&mut buf.plan);
        self.plan_pages(ids, lo, hi, &mut plan);
        let result = (|| -> Result<()> {
            let total = plan.pages.len();
            if total == 0 {
                return Ok(());
            }
            let raw_buf = &mut buf.raw;
            let mut visit_span = |slice: &[u8], base: u64, hits: &[PageHit]| -> Result<()> {
                for hit in hits {
                    let idx = &self.pages[hit.page_idx];
                    let off = (idx.offset - base) as usize;
                    let count =
                        self.decompress_page(idx, &slice[off..off + idx.packed as usize], raw_buf)?;
                    visit(
                        idx,
                        PageRef::from_raw(idx.kind, &raw_buf[..idx.raw as usize], count),
                        plan.iter_ks(hit),
                        plan.ks_len(hit),
                    )?;
                }
                Ok(())
            };
            let Some(file) = self.local_file() else {
                for hit in &plan.pages {
                    let idx = &self.pages[hit.page_idx];
                    self.read_remote_packed(
                        hit.page_idx,
                        idx,
                        buf.budget.as_deref(),
                        &mut buf.packed,
                    )?;
                    let count =
                        self.decompress_page(idx, &buf.packed[..idx.packed as usize], raw_buf)?;
                    visit(
                        idx,
                        PageRef::from_raw(idx.kind, &raw_buf[..idx.raw as usize], count),
                        plan.iter_ks(hit),
                        plan.ks_len(hit),
                    )?;
                }
                return Ok(());
            };
            if zm_core::io_uring::is_active() {
                let wave0 = self.plan_walk_wave(&plan, 0, URING_SPAN_MAX);
                if wave0.2.len() >= 2 || wave0.0 < total {
                    let mut prefetched = 0usize;
                    let _ = run_uring_waves(
                        file,
                        (&mut buf.io_buf, &mut buf.io_buf_next),
                        wave0,
                        |w| &w.2,
                        |w| {
                            (w.0 < total)
                                .then(|| self.plan_walk_wave(&plan, w.0, URING_WAVE_MAX_BYTES))
                        },
                        |nw| {
                            if nw.0 < total && nw.0 >= prefetched {
                                prefetched =
                                    self.prefetch_plan(&plan, nw.0, FADVISE_LOOKAHEAD_BYTES);
                            }
                        },
                        &|| Ok(()),
                        |w, c, _| {
                            w.1.iter().enumerate().try_for_each(|(si, &(s, e, base))| {
                                visit_span(c.slice(si), base, &plan.pages[s..e])
                            })
                        },
                    )?;
                    return Ok(());
                }
            }
            let (mut prefetched, mut i) = (
                self.prefetch_plan(&plan, 0, FADVISE_LOOKAHEAD_BYTES),
                0usize,
            );
            while i < total {
                let (j, s, e) = self.coalesce_plan_span(&plan, i, COALESCE_MAX);
                if j < total && j >= prefetched {
                    prefetched = self.prefetch_plan(&plan, j, COALESCE_MAX);
                }
                let dst = ensure_buf_len(&mut buf.io_buf, (e - s) as usize);
                self.read_local_range(s, dst)?;
                visit_span(dst, s, &plan.pages[i..j])?;
                i = j;
            }
            Ok(())
        })();
        buf.plan = plan;
        result
    }

    pub(super) fn prefetch_plan(&self, plan: &PagePlanBuf, start: usize, max_bytes: u64) -> usize {
        let Some(file) = self.local_file() else {
            return start;
        };
        let (mut ranges, mut advised, mut i) =
            (smallvec::SmallVec::<[(u64, u64); 16]>::new(), 0u64, start);
        while i < plan.pages.len() && advised < max_bytes {
            let (j, s, e) = self.coalesce_plan_span(plan, i, COALESCE_MAX);
            ranges.push((s, e - s));
            advised += e - s;
            i = j;
        }
        if !ranges.is_empty() {
            zm_core::io_uring::fadvise_willneed_batch(file, &ranges);
        }
        i
    }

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
        self.walk_coalesced(ids, lo, hi, buf, |idx, page, ks, ks_len| {
            mark_present_raw_page(idx, page, ids, ks, ks_len, (lo, hi), hits)
        })
    }

    pub(super) fn verify(&self, buf: &mut Vec<u8>) -> Result<()> {
        let Some(file) = self.local_file() else {
            return Ok(());
        };
        let uring = zm_core::io_uring::is_active();
        let (chunk_max, mut spans, mut b) = (
            if uring { URING_SPAN_MAX } else { COALESCE_MAX },
            Vec::new(),
            0usize,
        );
        while b < self.pages.len() {
            let (off, mut e) = (self.pages[b].offset, b + 1);
            while e < self.pages.len()
                && self.pages[e].offset - off + self.pages[e].packed as u64 <= chunk_max
            {
                e += 1;
            }
            let len = (self.pages[e - 1].offset - off + self.pages[e - 1].packed as u64) as usize;
            spans.push((b, e, zm_core::io_uring::OwnedReadPlan { offset: off, len }));
            b = e;
        }
        let check_span = |b: usize, e: usize, slice: &[u8], base: u64| -> Result<()> {
            self.pages[b..e].iter().try_for_each(|p| {
                let pos = (p.offset - base) as usize;
                ensure!(
                    crc32fast::hash(&slice[pos..pos + p.packed as usize]) == p.crc,
                    "corrupt page in {} at {}",
                    self.part.file,
                    p.offset
                );
                Ok(())
            })
        };
        if uring && spans.len() >= 2 {
            let build = |s: usize, max_b: u64| {
                let (mut plans, mut bytes, mut i) = (Vec::new(), 0u64, s);
                while i < spans.len()
                    && plans.len() < URING_WAVE_MAX_SPANS
                    && (plans.is_empty() || bytes + spans[i].2.len as u64 <= max_b)
                {
                    plans.push(spans[i].2);
                    bytes += spans[i].2.len as u64;
                    i += 1;
                }
                (s, i, plans)
            };
            let mut slab_b = Vec::new();
            let _ = run_uring_waves(
                file,
                (buf, &mut slab_b),
                build(0, URING_SPAN_MAX),
                |w| &w.2,
                |w| (w.1 < spans.len()).then(|| build(w.1, URING_WAVE_MAX_BYTES)),
                |_| {},
                &|| Ok(()),
                |w, c, _| {
                    let ws = &spans[w.0..w.1];
                    let f = |(ci, &(b, e, p)): (
                        usize,
                        &(usize, usize, zm_core::io_uring::OwnedReadPlan),
                    )| check_span(b, e, c.slice(ci), p.offset);
                    if ws.len() >= 4 {
                        ws.par_iter().enumerate().try_for_each(f)
                    } else {
                        ws.iter().enumerate().try_for_each(f)
                    }
                },
            )?;
            if slab_b.capacity() > buf.capacity() {
                *buf = slab_b;
            }
            return Ok(());
        }
        let check_one = |(b, e, p): (usize, usize, zm_core::io_uring::OwnedReadPlan),
                         scratch: &mut Vec<u8>|
         -> Result<()> {
            let dst = ensure_buf_len(scratch, p.len);
            file.read_exact_at(dst, p.offset)?;
            check_span(b, e, dst, p.offset)
        };
        if spans.len() >= 4 {
            spans
                .into_par_iter()
                .try_for_each_init(Vec::new, |s, sp| check_one(sp, s))
        } else {
            spans.into_iter().try_for_each(|sp| check_one(sp, buf))
        }
    }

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
        self.walk_coalesced(ids, lo, hi, buf, |_, page, ks, ks_len| {
            decode_raw_page_points(page, ids, ks, ks_len, (lo, hi), rows, last_only)
        })
    }
}

pub(super) fn validate_raw_page(raw: &[u8], kind: u8) -> Result<usize> {
    match kind {
        PAGE_KIND_STANDARD => {
            ensure!(raw.len() >= 12, "page decompression mismatch");
            let count = le_u32(raw) as usize;
            ensure!(
                (1..=PAGE_SERIES).contains(&count) && 4 + 8 * count < raw.len(),
                "bad page directory"
            );
            Ok(count)
        }
        PAGE_KIND_MINIBLOCK => Ok(MiniHeader::parse(raw)?.n_series),
        _ => anyhow::bail!("unknown page kind {kind}"),
    }
}

#[inline]
pub(super) fn row_range(data: &[u8], n: usize, i: usize) -> Result<std::ops::Range<usize>> {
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
    Ok(a..b)
}

#[inline]
pub(super) fn row(data: &[u8], n: usize, i: usize) -> Result<&[u8]> {
    let r = row_range(data, n, i)?;
    Ok(&data[r])
}

pub(super) fn for_each_matching_col(
    page: PageRef<'_>,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    mut visit: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    if ks_len == 0 {
        return Ok(());
    }
    let view = page.mini_view()?;
    let id_at = |i: usize| match view {
        Some(v) => v.id(i),
        None => codec::read_id(page.raw, i),
    };
    if ks_len * 8 < page.count {
        for k in ks {
            let (target, mut lo, mut hi) = (ids[k], 0usize, page.count);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                match id_at(mid).cmp(&target) {
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => hi = mid,
                    std::cmp::Ordering::Equal => {
                        visit(k, mid)?;
                        break;
                    }
                }
            }
        }
    } else {
        let mut i = 0usize;
        for k in ks {
            let target = ids[k];
            while i < page.count && id_at(i) < target {
                i += 1;
            }
            if i == page.count {
                break;
            }
            if id_at(i) == target {
                visit(k, i)?;
                i += 1;
            }
        }
    }
    Ok(())
}

pub(super) fn mark_present_raw_page(
    idx: &Index,
    page: PageRef<'_>,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    (lo, hi): (i64, i64),
    hits: &mut [bool],
) -> Result<()> {
    let (full, view) = (idx.lo >= lo && idx.hi <= hi, page.mini_view()?);
    for_each_matching_col(page, ids, ks, ks_len, |k, i| {
        if !hits[k] {
            hits[k] = full
                || match view {
                    Some(v) => v.has_point_in(i, lo, hi)?,
                    None => codec::has_point_in(row(page.raw, page.count, i)?, lo, hi)?,
                };
        }
        Ok(())
    })
}

pub(super) fn decode_raw_page_points(
    page: PageRef<'_>,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    (lo, hi): (i64, i64),
    rows: &mut [Vec<Point>],
    last_only: bool,
) -> Result<()> {
    let (view, mut cur) = (page.mini_view()?, MiniCursor::default());
    for_each_matching_col(page, ids, ks, ks_len, |k, i| match view {
        Some(v) => v.decode_series_cursor(i, Some(&mut cur), lo, hi, &mut rows[k], last_only),
        None => codec::decode_selected(
            row(page.raw, page.count, i)?,
            lo,
            hi,
            &mut rows[k],
            last_only,
        ),
    })
}

struct PageBuf {
    idx: Index,
    raw: Vec<u8>,
    packed: Vec<u8>,
}
impl PageBuf {
    fn compress(mut self, zstd: bool) -> Result<Self> {
        self.idx.raw = self.raw.len() as u32;
        self.packed = compress_raw(&self.raw, zstd)?;
        ensure!(self.packed.len() <= MAX_PAGE, "compressed page too large");
        (self.idx.packed, self.idx.crc) = (self.packed.len() as u32, crc32fast::hash(&self.packed));
        Ok(self)
    }
}

struct PageAcc {
    std_dir: Vec<(u32, u32, u32)>,
    columns: Vec<u8>,
    std_bounds: (i64, i64),
    mini: MiniPageBuilder,
    mini_ids: Vec<SeriesId>,
    words: Vec<u64>,
    pending: Vec<PageBuf>,
    raw_pool: Vec<Vec<u8>>,
    count: u64,
    zstd: bool,
    clustered: bool,
    ids: Vec<SeriesId>,
    series_pages: Vec<(SeriesId, u32)>,
    emitted_pages: u32,
}
impl PageAcc {
    fn new(zstd: bool, clustered: bool) -> Self {
        Self {
            std_dir: vec![],
            columns: vec![],
            std_bounds: (i64::MAX, i64::MIN),
            mini: MiniPageBuilder::new(),
            mini_ids: vec![],
            words: vec![],
            pending: vec![],
            raw_pool: vec![],
            count: 0,
            zstd,
            clustered,
            ids: vec![],
            series_pages: vec![],
            emitted_pages: 0,
        }
    }
    fn add(&mut self, id: u32, points: &[SampleRef<'_>]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        if !self.clustered {
            self.ids.push(id);
        }
        if codec::miniblock::eligible(points) {
            if !self.clustered && !self.std_dir.is_empty() {
                self.flush_std()?;
            }
            if !self.mini.can_fit(id, points, PAGE_TARGET) {
                self.flush_mini()?;
            }
            self.mini.push(id, points);
            self.count += points.len() as u64;
            if self.mini.should_flush(PAGE_TARGET) {
                self.flush_mini()?;
            }
            return Ok(());
        }
        if !self.clustered && !self.mini.is_empty() {
            self.flush_mini()?;
        }
        let (mut tail, mut split) = (points, false);
        while !tail.is_empty() {
            let (mut n, mut plain) = (tail.len().min(COLUMN_POINTS), false);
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
            let start = self.columns.len() as u32;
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
            if !encoded {
                codec::encode(piece, &mut self.columns, &mut self.words)?;
            }
            self.std_dir.push((id, start, self.columns.len() as u32));
            self.std_bounds = (
                self.std_bounds.0.min(piece[0].ts),
                self.std_bounds.1.max(piece[n - 1].ts),
            );
            self.count += n as u64;
            split |= !rest.is_empty();
            if split || self.std_dir.len() == PAGE_SERIES || self.columns.len() >= PAGE_TARGET {
                self.flush_std()?;
            }
            tail = rest;
        }
        Ok(())
    }
    fn emit_page(&mut self, (first, last, lo, hi): (u32, u32, i64, i64), kind: u8, raw: Vec<u8>) {
        self.emitted_pages += 1;
        self.pending.push(PageBuf {
            idx: Index {
                first,
                last,
                lo,
                hi,
                offset: 0,
                packed: 0,
                raw: 0,
                crc: 0,
                kind,
            },
            raw,
            packed: Vec::new(),
        });
    }
    fn compress_all(&mut self) -> Result<()> {
        self.flush_std()?;
        self.flush_mini()?;
        let zstd = self.zstd;
        self.pending = std::mem::take(&mut self.pending)
            .into_iter()
            .map(|p| {
                let mut c = p.compress(zstd)?;
                c.raw = Vec::new();
                Ok(c)
            })
            .collect::<Result<_>>()?;
        Ok(())
    }
    fn flush_mini(&mut self) -> Result<()> {
        if self.mini.is_empty() {
            return Ok(());
        }
        let mut raw = self.raw_pool.pop().unwrap_or_default();
        let meta = self.mini.finish(&mut raw, &mut self.mini_ids)?;
        ensure!(raw.len() <= MAX_PAGE, "miniblock page exceeds max size");
        if self.clustered {
            let p = self.emitted_pages;
            self.series_pages
                .extend(self.mini_ids.iter().map(|&id| (id, p)));
        }
        self.emit_page(meta, PAGE_KIND_MINIBLOCK, raw);
        Ok(())
    }
    fn flush_std(&mut self) -> Result<()> {
        if self.std_dir.is_empty() {
            return Ok(());
        }
        if !self.std_dir.is_sorted_by_key(|&(id, _, _)| id) {
            self.std_dir.sort_unstable_by_key(|&(id, _, _)| id);
        }
        let (n, p) = (self.std_dir.len() as u32, self.emitted_pages);
        let mut raw = self.raw_pool.pop().unwrap_or_default();
        raw.clear();
        raw.reserve(4 + 8 * self.std_dir.len() + self.columns.len());
        raw.extend_from_slice(&n.to_le_bytes());
        let mut cur_off = 4 + 8 * n;
        for &(id, start, end) in &self.std_dir {
            raw.extend_from_slice(&id.to_le_bytes());
            raw.extend_from_slice(&cur_off.to_le_bytes());
            cur_off += end - start;
            if self.clustered {
                self.series_pages.push((id, p));
            }
        }
        for &(_, start, end) in &self.std_dir {
            raw.extend_from_slice(&self.columns[start as usize..end as usize]);
        }
        ensure!(raw.len() <= MAX_PAGE, "one series exceeds page size");
        let meta = (
            self.std_dir[0].0,
            self.std_dir.last().unwrap().0,
            self.std_bounds.0,
            self.std_bounds.1,
        );
        self.std_bounds = (i64::MAX, i64::MIN);
        self.std_dir.clear();
        self.columns.clear();
        self.emit_page(meta, PAGE_KIND_STANDARD, raw);
        Ok(())
    }
}

pub(super) struct Builder<'a> {
    file: BufWriter<&'a mut File>,
    pacer: super::checkpoint::Pacer,
    idx: Vec<Index>,
    acc: PageAcc,
    offset: u64,
    count: u64,
    late: bool,
    ids: RoaringBitmap,
    series_pages: Vec<(SeriesId, u32)>,
}
impl<'a> Builder<'a> {
    fn new(f: &'a mut File, late: bool, rate: usize, zstd: bool, clustered: bool) -> Self {
        let pacer = super::checkpoint::Pacer::new(rate);
        Self {
            file: BufWriter::with_capacity(pacer.chunk_size().min(1 << 20), f),
            pacer,
            idx: vec![],
            acc: PageAcc::new(zstd, clustered),
            offset: 0,
            count: 0,
            late,
            ids: RoaringBitmap::new(),
            series_pages: vec![],
        }
    }
    pub(super) fn add(&mut self, id: u32, points: &[SampleRef<'_>]) -> Result<()> {
        self.acc.add(id, points)?;
        if self.acc.pending.len() >= COMPRESS_BATCH || self.pacer.chunk_size() != usize::MAX {
            self.drain_pending()?;
        }
        Ok(())
    }
    fn write_compressed(&mut self, page: &PageBuf) -> Result<()> {
        for chunk in page.packed.chunks(self.pacer.chunk_size()) {
            self.file.write_all(chunk)?;
            self.pacer.account(self.file.get_ref(), chunk.len())?;
        }
        let mut idx = page.idx.clone();
        idx.offset = self.offset;
        self.offset += idx.packed as u64;
        self.idx.push(idx);
        Ok(())
    }
    fn drain_pending(&mut self) -> Result<()> {
        if self.acc.pending.is_empty() {
            return Ok(());
        }
        let (zstd, pending) = (self.acc.zstd, std::mem::take(&mut self.acc.pending));
        let pages: Vec<_> = if pending.len() >= 2 && self.pacer.chunk_size() == usize::MAX {
            pending
                .into_par_iter()
                .map(|p| p.compress(zstd))
                .collect::<Result<_>>()?
        } else {
            pending
                .into_iter()
                .map(|p| p.compress(zstd))
                .collect::<Result<_>>()?
        };
        for mut page in pages {
            self.write_compressed(&page)?;
            if self.acc.raw_pool.len() < COMPRESS_BATCH {
                page.raw.clear();
                self.acc.raw_pool.push(page.raw);
            }
        }
        Ok(())
    }
    fn absorb_chunk(&mut self, chunk: PageAcc) -> Result<()> {
        let base = self.idx.len() as u32;
        for page in &chunk.pending {
            self.write_compressed(page)?;
        }
        self.count += chunk.count;
        if chunk.clustered {
            self.series_pages
                .extend(chunk.series_pages.into_iter().map(|(id, p)| (id, base + p)));
        } else {
            for id in chunk.ids {
                self.ids.try_push(id)?;
            }
        }
        Ok(())
    }
    fn finish(mut self, file: String, level: u8) -> Result<Part> {
        self.acc.flush_std()?;
        self.acc.flush_mini()?;
        self.drain_pending()?;
        self.count += self.acc.count;
        if self.acc.clustered {
            self.series_pages.extend(self.acc.series_pages);
        } else {
            for id in self.acc.ids {
                self.ids.try_push(id)?;
            }
        }
        let clustered = self.acc.clustered;
        let really_clustered = clustered && !self.idx.windows(2).all(|w| w[0].last <= w[1].first);
        let mut payload = bincode::serialize(&self.idx)?;
        let (mut page_of_rank, mut multi_pages) = (Vec::new(), Vec::new());
        if clustered {
            self.series_pages.sort_unstable();
            let mut i = 0usize;
            while i < self.series_pages.len() {
                let id = self.series_pages[i].0;
                let mut j = i + 1;
                while j < self.series_pages.len() && self.series_pages[j].0 == id {
                    j += 1;
                }
                self.ids.try_push(id)?;
                if really_clustered {
                    let (count, first_page) = ((j - i) as u32, self.series_pages[i].1);
                    if count == 1 && first_page < u16::MAX as u32 {
                        page_of_rank.push(first_page as u16);
                    } else {
                        ensure!(
                            self.series_pages[i..j]
                                .windows(2)
                                .all(|w| w[0].1 + 1 == w[1].1),
                            "non-consecutive multi-page series"
                        );
                        page_of_rank.push(u16::MAX);
                        multi_pages.push((id, first_page, count));
                    }
                }
                i = j;
            }
        }
        self.ids.optimize();
        self.ids.serialize_into(&mut payload)?;
        if really_clustered {
            bincode::serialize_into(&mut payload, &page_of_rank)?;
            bincode::serialize_into(&mut payload, &multi_pages)?;
        }
        let mut flags = (u8::from(self.acc.zstd) * IDX_FLAG_ZSTD)
            | (u8::from(really_clustered) * IDX_FLAG_CLUSTERED);
        let index_bytes = match (payload.len() >= 256).then(|| lz4_flex::block::compress(&payload))
        {
            Some(c) if c.len() + 5 < payload.len() + 1 => {
                flags |= IDX_FLAG_INDEX_LZ4;
                [&[flags][..], &(payload.len() as u32).to_le_bytes(), &c].concat()
            }
            _ => [&[flags][..], &payload].concat(),
        };
        ensure!(index_bytes.len() <= MAX_PAGE, "segment index too large");
        self.file.write_all(&index_bytes)?;
        self.file
            .write_all(&(index_bytes.len() as u64).to_le_bytes())?;
        self.file
            .write_all(&crc32fast::hash(&index_bytes).to_le_bytes())?;
        self.file.write_all(FOOTER_V7)?;
        self.file.flush()?;
        Ok(Part {
            file,
            level,
            late: self.late,
            count: self.count,
            min: self.idx.iter().map(|i| i.lo).min().unwrap_or(i64::MAX),
            max: self.idx.iter().map(|i| i.hi).max().unwrap_or(i64::MIN),
            size: self.offset + 20 + index_bytes.len() as u64,
        })
    }
}

fn column_cut(points: &[SampleRef<'_>]) -> usize {
    const MIN: usize = 256;
    if points.len() <= MIN {
        return points.len();
    }
    let (mut start, mut step) = (0, points[1].ts.wrapping_sub(points[0].ts));
    for i in 2..points.len() {
        let next = points[i].ts.wrapping_sub(points[i - 1].ts);
        if next != step {
            if i - start >= MIN {
                return if start == 0 { i } else { start };
            }
            (start, step) = (i - 1, next);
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
        let mut b = Builder::new(f, late, 0, level >= 1, false);
        emit(&mut b)?;
        part = Some(b.finish(file.clone(), level)?);
        Ok(())
    })?;
    part.context("missing generated segment part")
}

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
            .map(|f| Builder::new(f, false, rate, false, false))
            .collect();
        emit(&mut builders)?;
        let parts = builders
            .into_iter()
            .zip(names)
            .map(|(b, n)| b.finish(n.clone(), 0))
            .collect::<Result<Vec<_>>>()?;
        let to_sync: Vec<_> = files
            .iter()
            .zip(&parts)
            .filter_map(|(f, p)| (p.count > 0).then_some(f))
            .collect();
        zm_core::io_uring::fsync_batch(&to_sync)?;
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

struct BuildCfg<'a> {
    dir: &'a Path,
    file: String,
    level: u8,
    late: bool,
    catalog: Option<&'a RwLock<Catalog>>,
    rate: usize,
    zstd: bool,
}

fn build_segment_chunked<R: Send>(
    cfg: BuildCfg<'_>,
    mut ids: Vec<SeriesId>,
    build_chunk: impl Fn(&[SeriesId], &mut PageAcc) -> Result<R> + Sync,
    mut on_chunk: impl FnMut(R),
) -> Result<Arc<Segment>> {
    let clustered = cfg.catalog.is_some() && ids.len() >= 2;
    if let Some(cat) = cfg.catalog
        && clustered
    {
        cluster::sort_by_cluster_locked(cat, &mut ids);
    }
    let mut part = None;
    atomic_file(cfg.dir, &cfg.file, |f| {
        let mut builder = Builder::new(f, cfg.late, cfg.rate, cfg.zstd, clustered);
        if cfg.rate == 0 && ids.len() >= MERGE_CHUNK * 2 {
            let chunks: Vec<_> = ids.chunks(MERGE_CHUNK).collect();
            for wave in chunks.chunks(PAR_WAVE_CHUNKS) {
                let built: Vec<_> = wave
                    .par_iter()
                    .map(|chunk| -> Result<_> {
                        let mut acc = PageAcc::new(cfg.zstd, clustered);
                        let extra = build_chunk(chunk, &mut acc)?;
                        acc.compress_all()?;
                        Ok((acc, extra))
                    })
                    .collect::<Result<_>>()?;
                for (acc, extra) in built {
                    on_chunk(extra);
                    builder.absorb_chunk(acc)?;
                }
            }
        } else {
            for chunk in ids.chunks(MERGE_CHUNK) {
                on_chunk(build_chunk(chunk, &mut builder.acc)?);
                if builder.acc.pending.len() >= COMPRESS_BATCH
                    || builder.pacer.chunk_size() != usize::MAX
                {
                    builder.drain_pending()?;
                }
            }
        }
        part = Some(builder.finish(cfg.file.clone(), cfg.level)?);
        Ok(())
    })?;
    Ok(Arc::new(Segment::open(
        cfg.dir,
        part.context("missing segment part")?,
    )?))
}

#[allow(clippy::too_many_arguments)]
pub fn seal(
    dir: &Path,
    file: String,
    head: &Head,
    late: bool,
    latest: &mut LatestSummary,
    catalog: Option<&RwLock<Catalog>>,
    rate: usize,
    zstd: bool,
) -> Result<Arc<Segment>> {
    let mut active = Vec::new();
    head.active_series(&mut active);
    build_segment_chunked(
        BuildCfg {
            dir,
            file,
            level: 0,
            late,
            catalog,
            rate,
            zstd,
        },
        active,
        |chunk, acc| {
            let (mut rec, mut series) = (Vec::new(), Vec::new());
            for &id in chunk {
                series.clear();
                head.visit(id, head.len(), i64::MIN, i64::MAX, |p, is_late| {
                    if late == is_late {
                        series.push(p);
                    }
                    true
                });
                if series.is_empty() {
                    continue;
                }
                if late {
                    series.sort_unstable_by_key(|p| p.ts);
                } else {
                    rec.push((id, last_from_sample(series[0])));
                    series.reverse();
                }
                acc.add(id, &series)?;
            }
            Ok(rec)
        },
        |rec: Vec<(SeriesId, Last)>| rec.into_iter().for_each(|(id, l)| latest.record(id, l)),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn merge(
    dir: &Path,
    file: String,
    inputs: &[Arc<Segment>],
    level: u8,
    retain_from: i64,
    catalog: Option<&RwLock<Catalog>>,
    rate: usize,
    zstd: bool,
) -> Result<Arc<Segment>> {
    let mut union = RoaringBitmap::new();
    for seg in inputs {
        union |= seg.present_ids()?;
    }
    let ids: Vec<_> = union.into_iter().collect();
    build_segment_chunked(
        BuildCfg {
            dir,
            file,
            level,
            late: inputs.iter().all(|p| p.part.late),
            catalog,
            rate,
            zstd,
        },
        ids,
        |chunk, acc| {
            let (mut buf, k) = (Buffers::default(), chunk.len());
            let mut pairs: Vec<_> = chunk.iter().enumerate().map(|(p, &id)| (id, p)).collect();
            if !pairs.is_sorted_by_key(|&(id, _)| id) {
                pairs.sort_unstable_by_key(|&(id, _)| id);
            }
            let (mut sorted_ids, mut pos_to_sorted) = (Vec::with_capacity(k), vec![0usize; k]);
            for (si, &(id, orig)) in pairs.iter().enumerate() {
                sorted_ids.push(id);
                pos_to_sorted[orig] = si;
            }
            let mut rows = vec![Vec::new(); k];
            for seg in inputs {
                seg.collect(&sorted_ids, retain_from, i64::MAX, &mut rows, &mut buf)?;
            }
            for (orig, &id) in chunk.iter().enumerate() {
                let row = &mut rows[pos_to_sorted[orig]];
                if row.is_empty() {
                    continue;
                }
                if !row.is_sorted_by_key(|p| p.ts) {
                    row.sort_unstable_by_key(|p| p.ts);
                }
                let first = row.partition_point(|p| p.ts < retain_from);
                if first < row.len() {
                    let refs: smallvec::SmallVec<[SampleRef<'_>; 64]> =
                        row[first..].iter().map(Point::as_ref).collect();
                    acc.add(id, &refs)?;
                }
            }
            Ok(())
        },
        |()| {},
    )
}

pub(super) struct Cursor<'a> {
    segment: &'a Segment,
    buf: Buffers,
    iter: roaring::bitmap::IntoIter,
    batch_ids: Vec<SeriesId>,
    batch_rows: Vec<Vec<Point>>,
    pos: usize,
}
impl<'a> Cursor<'a> {
    pub(super) fn new(segment: &'a Segment) -> Result<Self> {
        let mut this = Self {
            segment,
            buf: Buffers::default(),
            iter: segment.present.clone().into_iter(),
            batch_ids: Vec::with_capacity(256),
            batch_rows: Vec::with_capacity(256),
            pos: 0,
        };
        this.refill()?;
        Ok(this)
    }
    fn refill(&mut self) -> Result<()> {
        self.batch_ids.clear();
        self.batch_ids.extend(self.iter.by_ref().take(256));
        self.pos = 0;
        self.batch_rows.resize_with(self.batch_ids.len(), Vec::new);
        self.batch_rows.truncate(self.batch_ids.len());
        self.batch_rows.iter_mut().for_each(Vec::clear);
        if !self.batch_ids.is_empty() {
            self.segment.collect(
                &self.batch_ids,
                i64::MIN,
                i64::MAX,
                &mut self.batch_rows,
                &mut self.buf,
            )?;
        }
        Ok(())
    }
    pub(super) fn id(&self) -> Option<SeriesId> {
        self.batch_ids.get(self.pos).copied()
    }
    pub(super) fn take(&mut self, out: &mut Vec<Point>) -> Result<()> {
        ensure!(self.pos < self.batch_ids.len(), "cursor exhausted");
        out.append(&mut self.batch_rows[self.pos]);
        self.pos += 1;
        if self.pos == self.batch_ids.len() {
            self.refill()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{NAME, encode_key, fingerprint};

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
            let part = generate(dir.path(), format!("hot-{k}.zms"), 0, |out| {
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
            None,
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
            assert_eq!(
                rows[1].iter().map(|p| (p.ts, p.bits)).collect::<Vec<_>>(),
                expected
            );
            assert!(rows[2].is_empty());
            for (idx, ts) in [(0, [0, 1]), (3, [2 * n - 2, 2 * n - 1])] {
                let exp: Vec<_> = ts.into_iter().filter(|t| (lo..=hi).contains(t)).collect();
                assert_eq!(rows[idx].iter().map(|p| p.ts).collect::<Vec<_>>(), exp);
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
        let cold = generate(dir.path(), "cold-l1.zms".into(), 1, emit).unwrap();
        assert!(cold.size < hot.size);
        let seg_hot = Segment::open(dir.path(), hot).unwrap();
        let seg_cold = Segment::open(dir.path(), cold).unwrap();
        assert!(!seg_hot.zstd && seg_cold.zstd);
        seg_cold.verify(&mut Vec::new()).unwrap();
        let (mut buf, ids) = (Buffers::default(), (0..256).step_by(7).collect::<Vec<_>>());
        let (mut rh, mut rc) = (vec![vec![]; ids.len()], vec![vec![]; ids.len()]);
        seg_hot
            .collect(&ids, i64::MIN, i64::MAX, &mut rh, &mut buf)
            .unwrap();
        seg_cold
            .collect(&ids, i64::MIN, i64::MAX, &mut rc, &mut buf)
            .unwrap();
        assert_eq!(rh, rc);
        assert_eq!(
            seg_hot.present_ids().unwrap(),
            seg_cold.present_ids().unwrap()
        );
    }

    #[test]
    fn clustered_segment_localizes_metrics_and_supports_cursor_merge_and_miniblock() {
        let dir = tempfile::tempdir().unwrap();
        let (mut cat, mut head, mut key, mut metric_b_ids) = (
            Catalog::with_capacity(4096),
            Head::for_series(4096),
            Vec::new(),
            Vec::new(),
        );
        let base_ts = 1_700_000_000_000i64;
        for i in 0..2000u32 {
            let (m, metric, svc, pod) = (
                i % 4,
                format!("metric_{}_total", i % 4),
                format!("svc-{}", (i / 4) % 5),
                format!("pod-{i:05}"),
            );
            key.clear();
            encode_key(
                &mut [(NAME, &metric), ("pod", &pod), ("service", &svc)],
                &mut key,
            )
            .unwrap();
            let id = cat.insert(fingerprint(&key), &key).unwrap();
            if m == 1 {
                metric_b_ids.push(id);
            }
            for k in 0..if m == 3 { 4 } else { 80 } {
                head.append(
                    id,
                    SampleRef::float(base_ts + k * 15_000, (id as f64) + (k as f64) * 0.5),
                    false,
                );
            }
        }
        let cat_lock = RwLock::new(cat);
        let mut summary = LatestSummary::new(2000);
        let seg = seal(
            dir.path(),
            "clustered.zms".into(),
            &head,
            false,
            &mut summary,
            Some(&cat_lock),
            0,
            true,
        )
        .unwrap();
        assert!(seg.is_clustered());
        assert!(seg.pages.iter().any(|p| p.kind == PAGE_KIND_MINIBLOCK));
        assert!(seg.pages.iter().any(|p| p.kind == PAGE_KIND_STANDARD));
        let mut plan = PagePlanBuf::default();
        seg.plan_pages(&metric_b_ids, base_ts, base_ts + 2_000_000, &mut plan);
        assert!(plan.pages.len() <= (seg.pages.len() / 2).max(2));
        let (mut buf, mut rows) = (Buffers::default(), vec![vec![]; metric_b_ids.len()]);
        seg.collect(&metric_b_ids, i64::MIN, i64::MAX, &mut rows, &mut buf)
            .unwrap();
        for (&id, row) in metric_b_ids.iter().zip(&rows) {
            assert_eq!(row.len(), 80);
            for (k, p) in row.iter().enumerate() {
                assert_eq!(
                    (p.ts, p.value()),
                    (
                        base_ts + (k as i64) * 15_000,
                        (id as f64) + (k as f64) * 0.5
                    )
                );
            }
        }
        let (mut cursor, mut seen, mut pts) = (Cursor::new(&seg).unwrap(), 0u32, Vec::new());
        while let Some(id) = cursor.id() {
            assert_eq!(id, seen);
            pts.clear();
            cursor.take(&mut pts).unwrap();
            assert_eq!(pts.len(), if id % 4 == 3 { 4 } else { 80 });
            seen += 1;
        }
        assert_eq!(seen, 2000);
        let merged = merge(
            dir.path(),
            "clustered-merged.zms".into(),
            &[seg],
            1,
            base_ts + 30_000,
            Some(&cat_lock),
            0,
            true,
        )
        .unwrap();
        let mut rows2 = vec![vec![]; metric_b_ids.len()];
        merged
            .collect(&metric_b_ids, i64::MIN, i64::MAX, &mut rows2, &mut buf)
            .unwrap();
        for row in &rows2 {
            assert_eq!((row.len(), row[0].ts), (78, base_ts + 30_000));
        }
    }

    #[test]
    fn corrupt_and_truncated_segments_fail_cleanly_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let pts = [SampleRef::float(100, 1.5), SampleRef::float(200, 2.5)];
        let part = generate(dir.path(), "valid.zms".into(), 0, |b| b.add(0, &pts)).unwrap();
        let original = std::fs::read(dir.path().join("valid.zms")).unwrap();
        for short in [0usize, 1, 19, 20, original.len() - 1] {
            let mut p = part.clone();
            p.size = short as u64;
            std::fs::write(dir.path().join("valid.zms"), &original[..short]).unwrap();
            assert!(Segment::open(dir.path(), p).is_err(), "short={short}");
        }
        for pos in [original.len() - 1, original.len() - 10, original.len() - 19] {
            let mut bad = original.clone();
            bad[pos] ^= 0x55;
            std::fs::write(dir.path().join("valid.zms"), &bad).unwrap();
            assert!(Segment::open(dir.path(), part.clone()).is_err());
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

//! Immutable, checksummed v0.7 column segments (`ZMSEG007`) with:
//! - Metric & low-cardinality label clustering (`segment/cluster.rs`),
//! - Byte-driven 128 KiB pages (Standard + MiniBlock short-series encoding),
//! - Parallel page compression (LZ4 hot L0, Zstd L1+),
//! - Exact page-level SeriesId planning, coalesced `pread`, and `posix_fadvise` prefetch.
use std::{
    fs::File,
    io::{BufWriter, Write},
    os::unix::fs::FileExt,
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use super::{
    codec::{
        self,
        miniblock::{MiniPageBuilder, MiniPageView},
    },
    head::{Head, Last, LatestSummary},
    journal::{atomic_file, le_u32, le_u64, read_tail},
};
use crate::{
    catalog::Catalog,
    model::{Point, SampleRef, SeriesId},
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
const MERGE_CHUNK: usize = 4096;

pub(super) const COALESCE_GAP: u64 = 64 * 1024;
pub(super) const COALESCE_MAX: u64 = 4 * 1024 * 1024;
pub(super) const URING_SPAN_MAX: u64 = 2 * 1024 * 1024;
pub(super) const URING_WAVE_MAX_SPANS: usize = 16;
pub(super) const URING_WAVE_MAX_BYTES: u64 = 4 * 1024 * 1024;
const FADVISE_LOOKAHEAD_BYTES: u64 = 12 * 1024 * 1024;

std::thread_local! {
    static ZSTD_DCTX: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        const { std::cell::RefCell::new(None) };
}

fn zstd_decompress_into(packed: &[u8], raw_out: &mut [u8]) -> Result<usize> {
    ZSTD_DCTX.with(|cell| {
        let mut slot = cell.borrow_mut();
        let dctx = match slot.as_mut() {
            Some(d) => d,
            None => slot
                .insert(zstd::bulk::Decompressor::new().context("zstd decompressor init failed")?),
        };
        dctx.decompress_to_buffer(packed, raw_out)
            .context("zstd page decompression failed")
    })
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
    // Sorted by series_id: (series_id, start_page, page_count) for multi-page or >= 65535 page idx.
    multi_pages: Box<[(u32, u32, u32)]>,
}

impl ClusterIndex {
    #[inline]
    fn page_range(&self, id: SeriesId, rank: usize) -> std::ops::Range<usize> {
        let slot = self.page_of_rank[rank];
        if slot != u16::MAX {
            let p = slot as usize;
            p..p + 1
        } else {
            let idx = self
                .multi_pages
                .binary_search_by_key(&id, |&(sid, _, _)| sid)
                .expect("multi_pages entry validated on open");
            let (_, start, count) = self.multi_pages[idx];
            start as usize..(start + count) as usize
        }
    }
}

enum Source {
    Local(File),
    Object(Box<super::object::raw::Source>),
}

pub struct Segment {
    // Process-local identity. Paths and page offsets may be reused after compaction.
    pub(super) cache_id: u64,
    // Stable only across verified relocation of the same immutable data.
    pub(super) input_id: u64,
    pub part: Part,
    pub created_ms: i64,
    file: Source,
    pub(super) pages: Vec<Index>,
    present: RoaringBitmap,
    cluster: Option<ClusterIndex>,
    zstd: bool,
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
            HitKs::Range(r) => r.len(),
            HitKs::Slice(r) => r.len(),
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
        ensure!(
            magic == FOOTER_V7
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
        let len = len_u64 as usize;
        let mut buf = vec![0; len];
        let index_start = size - 20 - len_u64;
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
        let zstd = flags & IDX_FLAG_ZSTD != 0;
        let clustered = flags & IDX_FLAG_CLUSTERED != 0;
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
                page_of_rank.len() as u64 == present.len(),
                "clustered page_of_rank length mismatch"
            );
            ensure!(
                multi_pages.windows(2).all(|w| w[0].0 < w[1].0),
                "unsorted multi_pages index"
            );
            for &(sid, start, count) in &multi_pages {
                ensure!(
                    present.contains(sid)
                        && count >= 1
                        && (start as usize)
                            .checked_add(count as usize)
                            .is_some_and(|e| e <= pages.len()),
                    "invalid multi_pages entry"
                );
            }
            for &slot in &page_of_rank {
                ensure!(
                    slot == u16::MAX || (slot as usize) < pages.len(),
                    "page_of_rank out of bounds"
                );
            }
            if !multi_pages.is_empty() || page_of_rank.contains(&u16::MAX) {
                // Verify every u16::MAX sentinel resolves to an entry in multi_pages.
                let mut sentinels = 0usize;
                for (rank, id) in present.iter().enumerate() {
                    if page_of_rank[rank] == u16::MAX {
                        sentinels += 1;
                        ensure!(
                            multi_pages
                                .binary_search_by_key(&id, |&(sid, _, _)| sid)
                                .is_ok(),
                            "missing multi_pages entry for sentinel"
                        );
                    }
                }
                ensure!(
                    sentinels == multi_pages.len(),
                    "extraneous multi_pages entry"
                );
            }
            Some(ClusterIndex {
                page_of_rank: page_of_rank.into_boxed_slice(),
                multi_pages: multi_pages.into_boxed_slice(),
            })
        } else {
            None
        };
        ensure!(reader.is_empty(), "trailing index bytes");

        let mut next = 0u64;
        let mut prev = None;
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

    /// Exact set of series IDs stored in this segment that appear in pages overlapping `[lo, hi]`.
    pub(super) fn overlapping_present_ids(&self, lo: i64, hi: i64) -> Result<RoaringBitmap> {
        if self.part.max < lo || self.part.min > hi {
            return Ok(RoaringBitmap::new());
        }
        if self.part.min >= lo && self.part.max <= hi {
            return Ok(self.present.clone());
        }
        if let Some(cl) = &self.cluster {
            let mut active_page = vec![false; self.pages.len()];
            let mut any = false;
            for (p, idx) in self.pages.iter().enumerate() {
                if idx.lo <= hi && idx.hi >= lo {
                    active_page[p] = true;
                    any = true;
                }
            }
            if !any {
                return Ok(RoaringBitmap::new());
            }
            let mut out = RoaringBitmap::new();
            for (rank, id) in self.present.iter().enumerate() {
                let range = cl.page_range(id, rank);
                if active_page[range].iter().any(|&v| v) {
                    let _ = out.try_push(id);
                }
            }
            return Ok(out);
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
        ranges &= &self.present;
        Ok(ranges)
    }

    /// Fast check whether `id` can appear in any page overlapping `[lo, hi]`.
    #[inline]
    pub(super) fn has_overlapping_page(&self, id: u32, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi || !self.present.contains(id) {
            return false;
        }
        if let Some(cl) = &self.cluster {
            let rank = (self.present.rank(id) - 1) as usize;
            let range = cl.page_range(id, rank);
            return self.pages[range]
                .iter()
                .any(|idx| idx.lo <= hi && idx.hi >= lo);
        }
        let start = self.pages.partition_point(|idx| idx.last < id);
        self.pages[start..]
            .iter()
            .take_while(|idx| idx.first <= id)
            .any(|idx| idx.lo <= hi && idx.hi >= lo)
    }

    /// Conservative check whether any series in `ids` appears in a page overlapping `[lo, hi]`.
    pub(super) fn intersects(&self, ids: std::ops::Range<u32>, lo: i64, hi: i64) -> bool {
        if self.part.max < lo || self.part.min > hi || ids.is_empty() {
            return false;
        }
        if let Some(cl) = &self.cluster {
            let end_incl = ids.end - 1;
            let range_count = self.present.range_cardinality(ids.start..=end_incl);
            if range_count == 0 {
                return false;
            }
            if self.part.min >= lo && self.part.max <= hi {
                return true;
            }
            for id in ids {
                if self.present.contains(id) {
                    let rank = (self.present.rank(id) - 1) as usize;
                    let range = cl.page_range(id, rank);
                    if self.pages[range]
                        .iter()
                        .any(|idx| idx.lo <= hi && idx.hi >= lo)
                    {
                        return true;
                    }
                }
            }
            return false;
        }
        let start = self.pages.partition_point(|idx| idx.last < ids.start);
        self.pages[start..]
            .iter()
            .take_while(|idx| idx.first < ids.end)
            .any(|idx| idx.lo <= hi && idx.hi >= lo)
    }

    /// Plan all pages overlapping `[lo, hi]` that match sorted unique `ids`,
    /// returning hits strictly ordered by `page_idx` (= physical file offset).
    pub(super) fn plan_pages(&self, ids: &[u32], lo: i64, hi: i64, plan: &mut PagePlanBuf) {
        plan.pages.clear();
        plan.ks.clear();
        if self.part.max < lo || self.part.min > hi || ids.is_empty() || self.pages.is_empty() {
            return;
        }
        if let Some(cl) = &self.cluster {
            plan.hits_scratch.clear();
            let max_id = self.present.max().unwrap_or(0);
            let num_containers = (max_id / 65_536 + 1) as u64;
            if (ids.len() as u64).saturating_mul(num_containers + 8) < self.present.len() * 2 {
                // Selective path: O(|ids| * containers) via bitmap rank.
                for (k, &id) in ids.iter().enumerate() {
                    if !self.present.contains(id) {
                        continue;
                    }
                    let rank = (self.present.rank(id) - 1) as usize;
                    for p in cl.page_range(id, rank) {
                        let idx = &self.pages[p];
                        if idx.lo <= hi && idx.hi >= lo {
                            plan.hits_scratch.push((p as u32, k));
                        }
                    }
                }
            } else {
                // Wide path: single linear merge over `present.iter()` and `ids`.
                let mut k = 0usize;
                let ids_len = ids.len();
                for (rank, pid) in self.present.iter().enumerate() {
                    while k < ids_len && ids[k] < pid {
                        k += 1;
                    }
                    if k == ids_len {
                        break;
                    }
                    if ids[k] == pid {
                        for p in cl.page_range(pid, rank) {
                            let idx = &self.pages[p];
                            if idx.lo <= hi && idx.hi >= lo {
                                plan.hits_scratch.push((p as u32, k));
                            }
                        }
                        k += 1;
                    }
                }
            }

            if plan.hits_scratch.is_empty() {
                return;
            }
            if plan.hits_scratch.len() < 256 || plan.hits_scratch.len() * 4 < self.pages.len() {
                plan.hits_scratch.sort_unstable();
                let mut start = 0usize;
                while start < plan.hits_scratch.len() {
                    let p = plan.hits_scratch[start].0;
                    let ks_start = plan.ks.len();
                    let mut end = start;
                    while end < plan.hits_scratch.len() && plan.hits_scratch[end].0 == p {
                        plan.ks.push(plan.hits_scratch[end].1);
                        end += 1;
                    }
                    plan.pages.push(PageHit {
                        page_idx: p as usize,
                        ks: HitKs::Slice(ks_start..plan.ks.len()),
                    });
                    start = end;
                }
            } else {
                // Counting-sort grouping by `page_idx`: O(hits + pages), preserves ascending `k`.
                plan.counts_scratch.clear();
                plan.counts_scratch.resize(self.pages.len(), 0);
                for &(p, _) in &plan.hits_scratch {
                    plan.counts_scratch[p as usize] += 1;
                }
                let mut running = 0usize;
                for (p, slot) in plan.counts_scratch.iter_mut().enumerate() {
                    let c = *slot as usize;
                    *slot = running as u32;
                    if c > 0 {
                        plan.pages.push(PageHit {
                            page_idx: p,
                            ks: HitKs::Slice(running..running + c),
                        });
                        running += c;
                    }
                }
                plan.ks.resize(running, 0);
                for &(p, k) in &plan.hits_scratch {
                    let dst = &mut plan.counts_scratch[p as usize];
                    plan.ks[*dst as usize] = k;
                    *dst += 1;
                }
            }
            return;
        }

        // Unclustered segment: pages are monotonically ordered by SeriesId.
        if self.part.late && !ids.iter().any(|id| self.present.contains(*id)) {
            return;
        }
        let mut pos = 0;
        let mut j = 0;
        while pos < ids.len() {
            let id = ids[pos];
            j += self.pages[j..].partition_point(|idx| idx.last < id);
            if j == self.pages.len() {
                break;
            }
            let page_idx = j;
            let idx = &self.pages[page_idx];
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
        let Source::Local(file) = &self.file else {
            anyhow::bail!("read_local_range called on non-local segment");
        };
        file.read_exact_at(dst, offset)?;
        Ok(())
    }

    pub(super) fn read_remote_packed(
        &self,
        page_idx: usize,
        idx: &Index,
        budget: Option<&super::object::Budget>,
        packed: &mut Vec<u8>,
    ) -> Result<()> {
        let Source::Object(src) = &self.file else {
            anyhow::bail!("read_remote_packed called on local segment");
        };
        packed.resize(idx.packed as usize, 0);
        src.page(page_idx, idx.offset, idx.raw as u64, budget, packed)?;
        Ok(())
    }

    /// Verify page CRC32, decompress into `raw_out`, and validate page directory header.
    /// Returns the number of series in the page.
    pub(super) fn decompress_page(
        &self,
        idx: &Index,
        packed: &[u8],
        raw_out: &mut Vec<u8>,
    ) -> Result<usize> {
        ensure!(
            crc32fast::hash(packed) == idx.crc,
            "corrupt page in {} at {}",
            self.part.file,
            idx.offset
        );
        raw_out.resize(idx.raw as usize, 0);
        let n = if self.zstd {
            zstd_decompress_into(packed, raw_out)?
        } else {
            lz4_flex::block::decompress_into(packed, raw_out)?
        };
        ensure!(n == raw_out.len(), "page decompression mismatch");
        validate_raw_page(raw_out, idx.kind)
    }

    fn read_page(&self, page_idx: usize, idx: &Index, buf: &mut Buffers) -> Result<usize> {
        buf.packed.resize(idx.packed as usize, 0);
        match &self.file {
            Source::Local(f) => f.read_exact_at(&mut buf.packed, idx.offset)?,
            Source::Object(src) => {
                src.page(
                    page_idx,
                    idx.offset,
                    idx.raw as u64,
                    buf.budget.as_deref(),
                    &mut buf.packed,
                )?;
            }
        }
        self.decompress_page(idx, &buf.packed, &mut buf.raw)
    }

    /// Plan a wave of coalesced byte spans for `walk_coalesced` starting at `start`.
    fn plan_walk_wave(
        &self,
        plan: &PagePlanBuf,
        start: usize,
        max_bytes: u64,
        spans: &mut Vec<(usize, usize, u64)>,
        read_plans: &mut Vec<zm_core::io_uring::OwnedReadPlan>,
    ) -> usize {
        spans.clear();
        read_plans.clear();
        let total = plan.pages.len();
        let mut i = start;
        let mut wave_bytes = 0u64;
        while i < total && spans.len() < URING_WAVE_MAX_SPANS {
            let first_idx = &self.pages[plan.pages[i].page_idx];
            let span_start = first_idx.offset;
            let first_len = first_idx.packed as u64;
            if !spans.is_empty() && wave_bytes + first_len > max_bytes {
                break;
            }
            let mut span_end = span_start + first_len;
            let mut j = i + 1;
            while j < total {
                let next_idx = &self.pages[plan.pages[j].page_idx];
                let gap = next_idx.offset.saturating_sub(span_end);
                let new_end = next_idx.offset + next_idx.packed as u64;
                let new_span_len = new_end - span_start;
                if gap <= COALESCE_GAP
                    && new_span_len <= URING_SPAN_MAX
                    && wave_bytes + new_span_len <= max_bytes
                {
                    span_end = new_end;
                    j += 1;
                } else {
                    break;
                }
            }
            let span_len = span_end - span_start;
            spans.push((i, j, span_start));
            read_plans.push(zm_core::io_uring::OwnedReadPlan {
                offset: span_start,
                len: span_len as usize,
            });
            wave_bytes += span_len;
            i = j;
        }
        i
    }

    /// Visit all planned pages using double-buffered `io_uring` pipelined waves on Linux
    /// (overlapping disk I/O of wave K+1 with decompression + `visit` of wave K) or
    /// coalesced `pread` + batched `fadvise` prefetch on POSIX.
    pub(super) fn walk_coalesced(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        mut visit: impl FnMut(&Index, &[u8], usize, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        let mut plan = std::mem::take(&mut buf.plan);
        self.plan_pages(ids, lo, hi, &mut plan);
        let result = (|| -> Result<()> {
            let total = plan.pages.len();
            if total == 0 {
                return Ok(());
            }
            let Some(file) = self.local_file() else {
                for hit in &plan.pages {
                    let idx = &self.pages[hit.page_idx];
                    let count = self.read_page(hit.page_idx, idx, buf)?;
                    visit(idx, &buf.raw, count, plan.iter_ks(hit), plan.ks_len(hit))?;
                }
                return Ok(());
            };

            if zm_core::io_uring::is_active() {
                let mut cur_spans = Vec::new();
                let mut cur_plans = Vec::new();
                let mut cur_end =
                    self.plan_walk_wave(&plan, 0, URING_SPAN_MAX, &mut cur_spans, &mut cur_plans);
                if cur_plans.len() >= 2 || cur_end < total {
                    let mut next_spans = Vec::new();
                    let mut next_plans = Vec::new();
                    let mut prefetched_through = 0usize;
                    let mut slab_a = std::mem::take(&mut buf.io_buf);
                    let mut slab_b = std::mem::take(&mut buf.io_buf_next);
                    let walk_res = (|| -> Result<()> {
                        let mut completed = zm_core::io_uring::submit_reads(
                            file,
                            &cur_plans,
                            std::mem::take(&mut slab_a),
                        )?
                        .finish()?;
                        loop {
                            let next_end = if cur_end < total {
                                self.plan_walk_wave(
                                    &plan,
                                    cur_end,
                                    URING_WAVE_MAX_BYTES,
                                    &mut next_spans,
                                    &mut next_plans,
                                )
                            } else {
                                next_spans.clear();
                                next_plans.clear();
                                cur_end
                            };
                            let next_flight = if !next_plans.is_empty() {
                                let flight = zm_core::io_uring::submit_reads(
                                    file,
                                    &next_plans,
                                    std::mem::take(&mut slab_b),
                                )?;
                                // Skip redundant fadvise for spans already submitted into `next_flight`.
                                if next_end < total && next_end >= prefetched_through {
                                    prefetched_through = self.prefetch_plan(
                                        &plan,
                                        next_end,
                                        FADVISE_LOOKAHEAD_BYTES,
                                    );
                                }
                                Some(flight)
                            } else {
                                None
                            };

                            for (span_idx, &(start_i, end_i, span_start)) in
                                cur_spans.iter().enumerate()
                            {
                                let slice = completed.slice(span_idx);
                                for hit in &plan.pages[start_i..end_i] {
                                    let idx = &self.pages[hit.page_idx];
                                    let off = (idx.offset - span_start) as usize;
                                    let packed = &slice[off..off + idx.packed as usize];
                                    let count = self.decompress_page(idx, packed, &mut buf.raw)?;
                                    visit(
                                        idx,
                                        &buf.raw,
                                        count,
                                        plan.iter_ks(hit),
                                        plan.ks_len(hit),
                                    )?;
                                }
                            }

                            let recycled = completed.into_slab();
                            let Some(flight) = next_flight else {
                                slab_a = recycled;
                                return Ok(());
                            };
                            completed = flight.finish()?;
                            slab_b = recycled;
                            std::mem::swap(&mut cur_spans, &mut next_spans);
                            std::mem::swap(&mut cur_plans, &mut next_plans);
                            cur_end = next_end;
                        }
                    })();
                    if slab_a.capacity() > buf.io_buf.capacity() {
                        buf.io_buf = slab_a;
                    }
                    if slab_b.capacity() > buf.io_buf_next.capacity() {
                        buf.io_buf_next = slab_b;
                    }
                    return walk_res;
                }
            }

            // Single-span fast path or POSIX fallback with coalesced pread + batched fadvise.
            let mut prefetched_through = self.prefetch_plan(&plan, 0, FADVISE_LOOKAHEAD_BYTES);
            let mut i = 0usize;
            while i < total {
                let first_idx = &self.pages[plan.pages[i].page_idx];
                let span_start = first_idx.offset;
                let mut span_end = span_start + first_idx.packed as u64;
                let mut j = i + 1;
                while j < total {
                    let next_idx = &self.pages[plan.pages[j].page_idx];
                    let gap = next_idx.offset.saturating_sub(span_end);
                    let new_end = next_idx.offset + next_idx.packed as u64;
                    if gap <= COALESCE_GAP && new_end - span_start <= COALESCE_MAX {
                        span_end = new_end;
                        j += 1;
                    } else {
                        break;
                    }
                }
                if j < total && j >= prefetched_through {
                    prefetched_through = self.prefetch_plan(&plan, j, COALESCE_MAX);
                }
                let span_len = (span_end - span_start) as usize;
                buf.io_buf.resize(span_len, 0);
                self.read_local_range(span_start, &mut buf.io_buf[..span_len])?;
                for hit in &plan.pages[i..j] {
                    let idx = &self.pages[hit.page_idx];
                    let off = (idx.offset - span_start) as usize;
                    let packed = &buf.io_buf[off..off + idx.packed as usize];
                    let count = self.decompress_page(idx, packed, &mut buf.raw)?;
                    visit(idx, &buf.raw, count, plan.iter_ks(hit), plan.ks_len(hit))?;
                }
                i = j;
            }
            Ok(())
        })();
        buf.plan = plan;
        result
    }

    /// Issue batched advisory `POSIX_FADV_WILLNEED` hints for coalesced spans starting at `start`
    /// up to `max_bytes`, returning the ending plan index advised through.
    pub(super) fn prefetch_plan(&self, plan: &PagePlanBuf, start: usize, max_bytes: u64) -> usize {
        let Some(file) = self.local_file() else {
            return start;
        };
        if start >= plan.pages.len() {
            return start;
        }
        let mut ranges = smallvec::SmallVec::<[(u64, u64); 16]>::new();
        let mut advised = 0u64;
        let mut i = start;
        while i < plan.pages.len() && advised < max_bytes {
            let first = &self.pages[plan.pages[i].page_idx];
            let span_start = first.offset;
            let mut span_end = span_start + first.packed as u64;
            let mut j = i + 1;
            while j < plan.pages.len() {
                let next = &self.pages[plan.pages[j].page_idx];
                let gap = next.offset.saturating_sub(span_end);
                let new_end = next.offset + next.packed as u64;
                if gap <= COALESCE_GAP && new_end - span_start <= COALESCE_MAX {
                    span_end = new_end;
                    j += 1;
                } else {
                    break;
                }
            }
            let len = span_end - span_start;
            ranges.push((span_start, len));
            advised += len;
            i = j;
        }
        if !ranges.is_empty() {
            zm_core::io_uring::fadvise_willneed_batch(file, &ranges);
        }
        i
    }

    /// Mark `hits[k] = true` for every sorted ID `ids[k]` that has at least one sample in `[lo, hi]`.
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
        self.walk_coalesced(ids, lo, hi, buf, |idx, raw, count, ks, ks_len| {
            mark_present_raw_page(idx, raw, count, ids, ks, ks_len, (lo, hi), hits)
        })
    }

    /// Check sealed bytes on recovery. Uses double-buffered `io_uring` pipelined reads
    /// overlapped with Rayon CRC32 verification on Linux, or parallel positional preads
    /// across 4 MiB page groups on POSIX while bounding peak memory.
    pub(super) fn verify(&self, buf: &mut Vec<u8>) -> Result<()> {
        let file = match &self.file {
            Source::Local(file) => file,
            Source::Object(_) => return Ok(()),
        };
        let uring_active = zm_core::io_uring::is_active();
        let chunk_max = if uring_active {
            URING_SPAN_MAX
        } else {
            COALESCE_MAX
        };
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        let mut begin = 0;
        while begin < self.pages.len() {
            let offset = self.pages[begin].offset;
            let mut end = begin + 1;
            while end < self.pages.len()
                && self.pages[end].offset - offset + (self.pages[end].packed as u64) <= chunk_max
            {
                end += 1;
            }
            ranges.push((begin, end));
            begin = end;
        }

        if uring_active && ranges.len() >= 2 {
            let build_wave =
                |start: usize, max_bytes: u64| -> (usize, Vec<zm_core::io_uring::OwnedReadPlan>) {
                    let mut plans = Vec::new();
                    let mut bytes = 0u64;
                    let mut idx = start;
                    while idx < ranges.len() && plans.len() < URING_WAVE_MAX_SPANS {
                        let (b, e) = ranges[idx];
                        let off = self.pages[b].offset;
                        let last = &self.pages[e - 1];
                        let len = last.offset - off + last.packed as u64;
                        if !plans.is_empty() && bytes + len > max_bytes {
                            break;
                        }
                        plans.push(zm_core::io_uring::OwnedReadPlan {
                            offset: off,
                            len: len as usize,
                        });
                        bytes += len;
                        idx += 1;
                    }
                    (idx, plans)
                };

            let mut slab_a = std::mem::take(buf);
            let mut slab_b = Vec::new();
            let mut w_start = 0usize;
            let (mut w_end, plans0) = build_wave(0, URING_SPAN_MAX);
            let verify_res = (|| -> Result<()> {
                let mut completed =
                    zm_core::io_uring::submit_reads(file, &plans0, std::mem::take(&mut slab_a))?
                        .finish()?;
                let mut jobs: Vec<(usize, usize)> = Vec::new();
                loop {
                    let (next_end, next_plans) = if w_end < ranges.len() {
                        build_wave(w_end, URING_WAVE_MAX_BYTES)
                    } else {
                        (w_end, Vec::new())
                    };
                    let next_flight = if !next_plans.is_empty() {
                        Some(zm_core::io_uring::submit_reads(
                            file,
                            &next_plans,
                            std::mem::take(&mut slab_b),
                        )?)
                    } else {
                        None
                    };

                    let wave_ranges = &ranges[w_start..w_end];
                    jobs.clear();
                    for (chunk_idx, &(b, e)) in wave_ranges.iter().enumerate() {
                        for page_idx in b..e {
                            jobs.push((chunk_idx, page_idx));
                        }
                    }
                    let check_page = |&(chunk_idx, page_idx): &(usize, usize)| -> Result<()> {
                        let (b, _) = wave_ranges[chunk_idx];
                        let base_off = self.pages[b].offset;
                        let page = &self.pages[page_idx];
                        let pos = (page.offset - base_off) as usize;
                        let packed = &completed.slice(chunk_idx)[pos..pos + page.packed as usize];
                        ensure!(
                            crc32fast::hash(packed) == page.crc,
                            "corrupt page in {} at {}",
                            self.part.file,
                            page.offset
                        );
                        Ok(())
                    };
                    if jobs.len() >= 4 {
                        jobs.par_iter().try_for_each(check_page)?;
                    } else {
                        for job in &jobs {
                            check_page(job)?;
                        }
                    }

                    let recycled = completed.into_slab();
                    let Some(flight) = next_flight else {
                        slab_a = recycled;
                        return Ok(());
                    };
                    completed = flight.finish()?;
                    slab_b = recycled;
                    w_start = w_end;
                    w_end = next_end;
                }
            })();
            *buf = if slab_a.capacity() >= slab_b.capacity() {
                slab_a
            } else {
                slab_b
            };
            return verify_res;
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

    /// IDs are sorted and unique. Decode each touched page just once using coalesced I/O.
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
        self.walk_coalesced(ids, lo, hi, buf, |idx, raw, count, ks, ks_len| {
            decode_raw_page_points(
                idx.kind, raw, count, ids, ks, ks_len, lo, hi, rows, last_only,
            )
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
        PAGE_KIND_MINIBLOCK => {
            let view = MiniPageView::parse(raw)?;
            Ok(view.series_count())
        }
        _ => anyhow::bail!("unknown page kind {kind}"),
    }
}

#[inline]
pub(super) fn row(data: &[u8], n: usize, i: usize) -> Result<&[u8]> {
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

#[inline]
fn find_standard_id(raw: &[u8], count: usize, target: u32) -> Option<usize> {
    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mid_id = codec::read_id(raw, mid);
        if mid_id < target {
            lo = mid + 1;
        } else if mid_id > target {
            hi = mid;
        } else {
            return Some(mid);
        }
    }
    None
}

/// Visit matching `(k, col_idx)` pairs in a raw Standard or MiniBlock page without decoding untouched series.
pub(super) fn for_each_matching_col(
    kind: u8,
    raw: &[u8],
    count: usize,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    mut visit: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    if ks_len == 0 {
        return Ok(());
    }
    let use_binary = ks_len * 8 < count;
    match kind {
        PAGE_KIND_STANDARD => {
            if use_binary {
                for k in ks {
                    if let Some(col_idx) = find_standard_id(raw, count, ids[k]) {
                        visit(k, col_idx)?;
                    }
                }
            } else {
                let mut i = 0usize;
                for k in ks {
                    let target = ids[k];
                    while i < count && codec::read_id(raw, i) < target {
                        i += 1;
                    }
                    if i == count {
                        break;
                    }
                    if codec::read_id(raw, i) == target {
                        visit(k, i)?;
                        i += 1;
                    }
                }
            }
        }
        PAGE_KIND_MINIBLOCK => {
            let view = MiniPageView::parse(raw)?;
            if use_binary {
                for k in ks {
                    if let Some(col_idx) = view.find_id(ids[k]) {
                        visit(k, col_idx)?;
                    }
                }
            } else {
                let mut i = 0usize;
                for k in ks {
                    let target = ids[k];
                    while i < count && view.id(i) < target {
                        i += 1;
                    }
                    if i == count {
                        break;
                    }
                    if view.id(i) == target {
                        visit(k, i)?;
                        i += 1;
                    }
                }
            }
        }
        _ => anyhow::bail!("unknown page kind {kind}"),
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn mark_present_raw_page(
    idx: &Index,
    raw: &[u8],
    count: usize,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    (lo, hi): (i64, i64),
    hits: &mut [bool],
) -> Result<()> {
    let fully_contained = idx.lo >= lo && idx.hi <= hi;
    match idx.kind {
        PAGE_KIND_STANDARD => {
            for_each_matching_col(idx.kind, raw, count, ids, ks, ks_len, |k, i| {
                if !hits[k]
                    && (fully_contained || codec::has_point_in(row(raw, count, i)?, lo, hi)?)
                {
                    hits[k] = true;
                }
                Ok(())
            })
        }
        PAGE_KIND_MINIBLOCK => {
            let view = MiniPageView::parse(raw)?;
            for_each_matching_col(idx.kind, raw, count, ids, ks, ks_len, |k, i| {
                if !hits[k] && (fully_contained || view.has_point_in(i, lo, hi)?) {
                    hits[k] = true;
                }
                Ok(())
            })
        }
        k => anyhow::bail!("unknown page kind {k}"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_raw_page_points(
    kind: u8,
    raw: &[u8],
    count: usize,
    ids: &[u32],
    ks: HitKsIter<'_>,
    ks_len: usize,
    lo: i64,
    hi: i64,
    rows: &mut [Vec<Point>],
    last_only: bool,
) -> Result<()> {
    match kind {
        PAGE_KIND_STANDARD => for_each_matching_col(kind, raw, count, ids, ks, ks_len, |k, i| {
            codec::decode_selected(row(raw, count, i)?, lo, hi, &mut rows[k], last_only)
        }),
        PAGE_KIND_MINIBLOCK => {
            let view = MiniPageView::parse(raw)?;
            for_each_matching_col(kind, raw, count, ids, ks, ks_len, |k, i| {
                view.decode_series(i, lo, hi, &mut rows[k], last_only)
            })
        }
        k => anyhow::bail!("unknown page kind {k}"),
    }
}

struct PendingPage {
    first: u32,
    last: u32,
    lo: i64,
    hi: i64,
    kind: u8,
    raw: Vec<u8>,
}

struct CompressedPage {
    first: u32,
    last: u32,
    lo: i64,
    hi: i64,
    kind: u8,
    raw_len: u32,
    packed: Vec<u8>,
    crc: u32,
    raw: Vec<u8>,
}

pub(super) struct Builder<'a> {
    file: BufWriter<&'a mut File>,
    pacer: super::checkpoint::Pacer,
    idx: Vec<Index>,
    // Standard page accumulator: (id, start_off, end_off) into `columns`.
    std_dir: Vec<(u32, u32, u32)>,
    columns: Vec<u8>,
    std_lo: i64,
    std_hi: i64,
    // MiniBlock short-series page accumulator.
    mini: MiniPageBuilder,
    mini_ids_scratch: Vec<SeriesId>,
    words: Vec<u64>,
    // Parallel compression pipeline.
    pending: Vec<PendingPage>,
    raw_pool: Vec<Vec<u8>>,
    offset: u64,
    count: u64,
    late: bool,
    zstd: bool,
    clustered: bool,
    ids: RoaringBitmap,
    series_pages: Vec<(SeriesId, u32)>,
}

impl<'a> Builder<'a> {
    fn new(f: &'a mut File, late: bool, rate: usize, zstd: bool, clustered: bool) -> Self {
        let pacer = super::checkpoint::Pacer::new(rate);
        Self {
            file: BufWriter::with_capacity(pacer.chunk_size().min(1024 * 1024), f),
            pacer,
            idx: vec![],
            std_dir: vec![],
            columns: vec![],
            std_lo: i64::MAX,
            std_hi: i64::MIN,
            mini: MiniPageBuilder::new(),
            mini_ids_scratch: vec![],
            words: vec![],
            pending: vec![],
            raw_pool: vec![],
            offset: 0,
            count: 0,
            late,
            zstd,
            clustered,
            ids: RoaringBitmap::new(),
            series_pages: vec![],
        }
    }

    #[inline]
    fn next_page_idx(&self) -> u32 {
        (self.idx.len() + self.pending.len()) as u32
    }

    fn take_raw_buf(&mut self) -> Vec<u8> {
        self.raw_pool.pop().unwrap_or_default()
    }

    pub(super) fn add(&mut self, id: u32, points: &[SampleRef<'_>]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        if !self.clustered {
            self.ids.try_push(id)?;
        }

        // Route short plain float series (<= 16 points, u32 ts span) into MiniBlock pages.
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

        // Standard columnar path (long series, detailed/histogram series, or >49-day span).
        if !self.clustered && !self.mini.is_empty() {
            self.flush_mini()?;
        }
        let mut tail = points;
        let mut split = false;
        while !tail.is_empty() {
            let mut n = tail.len().min(COLUMN_POINTS);
            let mut plain = false;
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
            let end = self.columns.len() as u32;
            self.std_dir.push((id, start, end));
            self.std_lo = self.std_lo.min(piece[0].ts);
            self.std_hi = self.std_hi.max(piece[n - 1].ts);
            self.count += n as u64;
            if !rest.is_empty() {
                split = true;
            }
            if !rest.is_empty()
                || split
                || self.std_dir.len() == PAGE_SERIES
                || self.columns.len() >= PAGE_TARGET
            {
                self.flush_std()?;
            }
            tail = rest;
        }
        Ok(())
    }

    fn flush_mini(&mut self) -> Result<()> {
        if self.mini.is_empty() {
            return Ok(());
        }
        let mut raw = self.take_raw_buf();
        let (first, last, lo, hi) = self.mini.finish(&mut raw, &mut self.mini_ids_scratch)?;
        ensure!(raw.len() <= MAX_PAGE, "miniblock page exceeds max size");
        let page_idx = self.next_page_idx();
        if self.clustered {
            for &id in &self.mini_ids_scratch {
                self.series_pages.push((id, page_idx));
            }
        }
        self.pending.push(PendingPage {
            first,
            last,
            lo,
            hi,
            kind: PAGE_KIND_MINIBLOCK,
            raw,
        });
        if self.pending.len() >= COMPRESS_BATCH || self.pacer.chunk_size() != usize::MAX {
            self.drain_pending()?;
        }
        Ok(())
    }

    fn flush_std(&mut self) -> Result<()> {
        if self.std_dir.is_empty() {
            return Ok(());
        }
        if !self.std_dir.is_sorted_by_key(|&(id, _, _)| id) {
            self.std_dir.sort_unstable_by_key(|&(id, _, _)| id);
        }
        let n = self.std_dir.len() as u32;
        let page_idx = self.next_page_idx();
        let mut raw = self.take_raw_buf();
        raw.clear();
        raw.reserve(4 + 8 * self.std_dir.len() + self.columns.len());
        raw.extend_from_slice(&n.to_le_bytes());
        let mut cur_off = 4 + 8 * n;
        for &(id, start, end) in &self.std_dir {
            raw.extend_from_slice(&id.to_le_bytes());
            raw.extend_from_slice(&cur_off.to_le_bytes());
            cur_off += end - start;
            if self.clustered {
                self.series_pages.push((id, page_idx));
            }
        }
        for &(_, start, end) in &self.std_dir {
            raw.extend_from_slice(&self.columns[start as usize..end as usize]);
        }
        ensure!(raw.len() <= MAX_PAGE, "one series exceeds page size");
        let first = self.std_dir[0].0;
        let last = self.std_dir.last().unwrap().0;
        let lo = self.std_lo;
        let hi = self.std_hi;
        self.std_lo = i64::MAX;
        self.std_hi = i64::MIN;
        self.std_dir.clear();
        self.columns.clear();

        self.pending.push(PendingPage {
            first,
            last,
            lo,
            hi,
            kind: PAGE_KIND_STANDARD,
            raw,
        });
        if self.pending.len() >= COMPRESS_BATCH || self.pacer.chunk_size() != usize::MAX {
            self.drain_pending()?;
        }
        Ok(())
    }

    fn drain_pending(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let zstd = self.zstd;
        let compress_with = |compressor: &mut Option<zstd::bulk::Compressor<'static>>,
                             page: PendingPage|
         -> Result<CompressedPage> {
            let raw_len = page.raw.len();
            let packed = if zstd {
                let comp = match compressor {
                    Some(c) => c,
                    None => compressor.insert(
                        zstd::bulk::Compressor::new(ZSTD_LEVEL)
                            .context("zstd compressor init failed")?,
                    ),
                };
                comp.compress(&page.raw)
                    .context("zstd page compression failed")?
            } else {
                lz4_flex::block::compress(&page.raw)
            };
            ensure!(packed.len() <= MAX_PAGE, "compressed page too large");
            let crc = crc32fast::hash(&packed);
            Ok(CompressedPage {
                first: page.first,
                last: page.last,
                lo: page.lo,
                hi: page.hi,
                kind: page.kind,
                raw_len: raw_len as u32,
                packed,
                crc,
                raw: page.raw,
            })
        };

        let pending = std::mem::take(&mut self.pending);
        let compressed: Vec<CompressedPage> =
            if pending.len() >= 2 && self.pacer.chunk_size() == usize::MAX {
                pending
                    .into_par_iter()
                    .map_init(|| None, compress_with)
                    .collect::<Result<Vec<_>>>()?
            } else {
                let mut compressor = None;
                pending
                    .into_iter()
                    .map(|page| compress_with(&mut compressor, page))
                    .collect::<Result<Vec<_>>>()?
            };

        for mut page in compressed {
            let bytes = &page.packed;
            for chunk in bytes.chunks(self.pacer.chunk_size()) {
                self.file.write_all(chunk)?;
                self.pacer.account(self.file.get_ref(), chunk.len())?;
            }
            self.idx.push(Index {
                first: page.first,
                last: page.last,
                lo: page.lo,
                hi: page.hi,
                offset: self.offset,
                raw: page.raw_len,
                packed: bytes.len() as u32,
                crc: page.crc,
                kind: page.kind,
            });
            self.offset += bytes.len() as u64;
            if self.raw_pool.len() < COMPRESS_BATCH {
                page.raw.clear();
                self.raw_pool.push(page.raw);
            }
        }
        Ok(())
    }

    fn finish(mut self, file: String, level: u8) -> Result<Part> {
        self.flush_std()?;
        self.flush_mini()?;
        self.drain_pending()?;

        // If a clustered segment happened to produce monotonically ordered non-overlapping
        // pages (e.g. a single page), omit the cluster lookup table for zero overhead.
        let mut really_clustered = self.clustered;
        if really_clustered && self.idx.windows(2).all(|w| w[0].last <= w[1].first) {
            really_clustered = false;
        }

        let mut payload = bincode::serialize(&self.idx)?;
        if self.clustered {
            self.series_pages.sort_unstable();
            let mut page_of_rank: Vec<u16> = Vec::new();
            let mut multi_pages: Vec<(u32, u32, u32)> = Vec::new();
            let mut i = 0usize;
            while i < self.series_pages.len() {
                let id = self.series_pages[i].0;
                let mut j = i + 1;
                while j < self.series_pages.len() && self.series_pages[j].0 == id {
                    j += 1;
                }
                self.ids.try_push(id)?;
                if really_clustered {
                    let count = (j - i) as u32;
                    let first_page = self.series_pages[i].1;
                    if count == 1 && first_page < u16::MAX as u32 {
                        page_of_rank.push(first_page as u16);
                    } else {
                        ensure!(
                            self.series_pages[i..j]
                                .windows(2)
                                .all(|w| w[0].1 + 1 == w[1].1),
                            "non-consecutive multi-page series in clustered segment"
                        );
                        page_of_rank.push(u16::MAX);
                        multi_pages.push((id, first_page, count));
                    }
                }
                i = j;
            }
            self.ids.optimize();
            self.ids.serialize_into(&mut payload)?;
            if really_clustered {
                bincode::serialize_into(&mut payload, &page_of_rank)?;
                bincode::serialize_into(&mut payload, &multi_pages)?;
            }
        } else {
            self.ids.optimize();
            self.ids.serialize_into(&mut payload)?;
        }

        let mut flags = 0u8;
        if self.zstd {
            flags |= IDX_FLAG_ZSTD;
        }
        if really_clustered {
            flags |= IDX_FLAG_CLUSTERED;
        }
        let index_bytes = if payload.len() >= 256 {
            let compressed = lz4_flex::block::compress(&payload);
            if compressed.len() + 5 < payload.len() + 1 {
                flags |= IDX_FLAG_INDEX_LZ4;
                let mut out = Vec::with_capacity(5 + compressed.len());
                out.push(flags);
                out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
                out.extend_from_slice(&compressed);
                out
            } else {
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(flags);
                out.extend_from_slice(&payload);
                out
            }
        } else {
            let mut out = Vec::with_capacity(1 + payload.len());
            out.push(flags);
            out.extend_from_slice(&payload);
            out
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
        let mut builder = Builder::new(f, late, 0, level >= 1, false);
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
            .map(|f| Builder::new(f, false, rate, false, false))
            .collect();
        emit(&mut builders)?;
        let parts = builders
            .into_iter()
            .zip(names)
            .map(|(b, name)| b.finish(name.clone(), 0))
            .collect::<Result<Vec<_>>>()?;
        let to_sync: Vec<&File> = files
            .iter()
            .zip(&parts)
            .filter_map(|(file, part)| (part.count > 0).then_some(file))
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
    let clustered = if let Some(cat_lock) = catalog
        && active.len() >= 2
    {
        cluster::sort_by_cluster_locked(cat_lock, &mut active);
        true
    } else {
        false
    };

    let mut part = None;
    atomic_file(dir, &file, |f| {
        let mut builder = Builder::new(f, late, rate, zstd, clustered);
        let mut series = Vec::new();
        for &id in &active {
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
                latest.record(id, Last::from_sample(series[0]));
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

enum CursorInner {
    Sequential {
        page: usize,
        kind: u8,
        n: usize,
        pos: usize,
    },
    Clustered {
        iter: roaring::bitmap::IntoIter,
        batch_ids: Vec<SeriesId>,
        batch_rows: Vec<Vec<Point>>,
        pos: usize,
    },
}

pub(super) struct Cursor<'a> {
    segment: &'a Segment,
    buf: Buffers,
    inner: CursorInner,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(segment: &'a Segment) -> Result<Self> {
        if segment.cluster.is_none() {
            let mut this = Self {
                segment,
                buf: Buffers::default(),
                inner: CursorInner::Sequential {
                    page: 0,
                    kind: PAGE_KIND_STANDARD,
                    n: 0,
                    pos: 0,
                },
            };
            this.next_page()?;
            Ok(this)
        } else {
            let mut this = Self {
                segment,
                buf: Buffers::default(),
                inner: CursorInner::Clustered {
                    iter: segment.present.clone().into_iter(),
                    batch_ids: Vec::with_capacity(256),
                    batch_rows: Vec::with_capacity(256),
                    pos: 0,
                },
            };
            this.refill_batch()?;
            Ok(this)
        }
    }

    fn next_page(&mut self) -> Result<()> {
        let CursorInner::Sequential { page, kind, n, pos } = &mut self.inner else {
            unreachable!()
        };
        if let Some(idx) = self.segment.pages.get(*page) {
            let page_idx = *page;
            *page += 1;
            *kind = idx.kind;
            *n = self.segment.read_page(page_idx, idx, &mut self.buf)?;
        } else {
            *n = 0;
        }
        *pos = 0;
        Ok(())
    }

    fn refill_batch(&mut self) -> Result<()> {
        let CursorInner::Clustered {
            iter,
            batch_ids,
            batch_rows,
            pos,
        } = &mut self.inner
        else {
            unreachable!()
        };
        batch_ids.clear();
        for id in iter.by_ref().take(256) {
            batch_ids.push(id);
        }
        *pos = 0;
        if batch_ids.is_empty() {
            batch_rows.clear();
            return Ok(());
        }
        batch_rows.resize_with(batch_ids.len(), Vec::new);
        batch_rows.truncate(batch_ids.len());
        for row in batch_rows.iter_mut() {
            row.clear();
        }
        self.segment
            .collect(batch_ids, i64::MIN, i64::MAX, batch_rows, &mut self.buf)?;
        Ok(())
    }

    pub(super) fn id(&self) -> Option<SeriesId> {
        match &self.inner {
            CursorInner::Sequential { kind, n, pos, .. } => {
                if *pos >= *n {
                    return None;
                }
                match *kind {
                    PAGE_KIND_STANDARD => Some(codec::read_id(&self.buf.raw, *pos)),
                    PAGE_KIND_MINIBLOCK => {
                        MiniPageView::parse(&self.buf.raw).ok().map(|v| v.id(*pos))
                    }
                    _ => None,
                }
            }
            CursorInner::Clustered { batch_ids, pos, .. } => batch_ids.get(*pos).copied(),
        }
    }

    pub(super) fn take(&mut self, out: &mut Vec<Point>) -> Result<()> {
        let id = self.id().context("cursor exhausted")?;
        match &mut self.inner {
            CursorInner::Sequential { .. } => {
                while self.id() == Some(id) {
                    let (kind, n, pos) = match self.inner {
                        CursorInner::Sequential { kind, n, pos, .. } => (kind, n, pos),
                        _ => unreachable!(),
                    };
                    match kind {
                        PAGE_KIND_STANDARD => {
                            let data = row(&self.buf.raw, n, pos)?;
                            codec::decode(data, i64::MIN, i64::MAX, out)?;
                        }
                        PAGE_KIND_MINIBLOCK => {
                            let view = MiniPageView::parse(&self.buf.raw)?;
                            view.decode_series(pos, i64::MIN, i64::MAX, out, false)?;
                        }
                        _ => anyhow::bail!("unknown page kind {kind}"),
                    }
                    let exhausted = match &mut self.inner {
                        CursorInner::Sequential { pos, n, .. } => {
                            *pos += 1;
                            *pos == *n
                        }
                        _ => unreachable!(),
                    };
                    if exhausted {
                        self.next_page()?;
                    }
                }
            }
            CursorInner::Clustered {
                batch_ids,
                batch_rows,
                pos,
                ..
            } => {
                out.append(&mut batch_rows[*pos]);
                *pos += 1;
                if *pos == batch_ids.len() {
                    self.refill_batch()?;
                }
            }
        }
        Ok(())
    }
}

/// Merge input segments in cluster-ordered chunks with bounded memory and coalesced I/O.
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
    let mut ordered_ids: Vec<SeriesId> = union.into_iter().collect();
    let clustered = if let Some(cat_lock) = catalog
        && ordered_ids.len() >= 2
    {
        cluster::sort_by_cluster_locked(cat_lock, &mut ordered_ids);
        true
    } else {
        false
    };

    let mut part = None;
    atomic_file(dir, &file, |f| {
        let late = inputs.iter().all(|p| p.part.late);
        let mut builder = Builder::new(f, late, rate, zstd, clustered);
        let mut buf = Buffers::default();
        let mut sorted_pairs: Vec<(SeriesId, usize)> = Vec::with_capacity(MERGE_CHUNK);
        let mut sorted_ids: Vec<SeriesId> = Vec::with_capacity(MERGE_CHUNK);
        let mut pos_to_sorted: Vec<usize> = Vec::with_capacity(MERGE_CHUNK);
        let mut chunk_rows: Vec<Vec<Point>> = Vec::with_capacity(MERGE_CHUNK);

        for chunk in ordered_ids.chunks(MERGE_CHUNK) {
            let k = chunk.len();
            sorted_pairs.clear();
            for (pos, &id) in chunk.iter().enumerate() {
                sorted_pairs.push((id, pos));
            }
            if !sorted_pairs.is_sorted_by_key(|&(id, _)| id) {
                sorted_pairs.sort_unstable_by_key(|&(id, _)| id);
            }
            sorted_ids.clear();
            pos_to_sorted.resize(k, 0);
            for (sorted_idx, &(id, orig_pos)) in sorted_pairs.iter().enumerate() {
                sorted_ids.push(id);
                pos_to_sorted[orig_pos] = sorted_idx;
            }
            chunk_rows.resize_with(k, Vec::new);
            chunk_rows.truncate(k);
            for row in &mut chunk_rows {
                row.clear();
            }

            for seg in inputs {
                seg.collect(
                    &sorted_ids,
                    retain_from,
                    i64::MAX,
                    &mut chunk_rows,
                    &mut buf,
                )?;
            }

            for (orig_pos, &id) in chunk.iter().enumerate() {
                let row = &mut chunk_rows[pos_to_sorted[orig_pos]];
                if row.is_empty() {
                    continue;
                }
                if !row.is_sorted_by_key(|p| p.ts) {
                    row.sort_unstable_by_key(|p| p.ts);
                }
                let first = row.partition_point(|p| p.ts < retain_from);
                if first < row.len() {
                    let mut refs = smallvec::SmallVec::<[SampleRef<'_>; 64]>::new();
                    refs.extend(row[first..].iter().map(Point::as_ref));
                    builder.add(id, &refs)?;
                }
            }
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
        let cold = generate(dir.path(), "cold-l1.zms".into(), 1, emit).unwrap();
        assert!(
            cold.size < hot.size,
            "expected Zstd L1 ({}) < LZ4 L0 ({})",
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
    fn clustered_segment_localizes_metrics_and_supports_cursor_merge_and_miniblock() {
        let dir = tempfile::tempdir().unwrap();
        let mut cat = Catalog::with_capacity(4096);
        let mut head = Head::for_series(4096);
        let mut key = Vec::new();
        let mut metric_b_ids = Vec::new();
        let base_ts = 1_700_000_000_000i64;

        // Interleave 4 metrics across 2000 series: metrics 0..3 with 60 points (Standard)
        // and metric 3 with 4 points (MiniBlock short-series).
        for i in 0..2000u32 {
            let m = i % 4;
            let metric = format!("metric_{m}_total");
            let svc = format!("svc-{}", (i / 4) % 5);
            let pod = format!("pod-{i:05}");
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
            let n_pts = if m == 3 { 4 } else { 80 };
            for k in 0..n_pts {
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
        assert!(
            seg.pages.iter().any(|p| p.kind == PAGE_KIND_MINIBLOCK),
            "short series should use MiniBlock pages"
        );
        assert!(
            seg.pages.iter().any(|p| p.kind == PAGE_KIND_STANDARD),
            "long series should use Standard pages"
        );

        // Querying ONLY metric_1 (25% of series) should touch far fewer pages than the full segment!
        let mut plan = PagePlanBuf::default();
        seg.plan_pages(&metric_b_ids, base_ts, base_ts + 2_000_000, &mut plan);
        assert!(
            plan.pages.len() <= (seg.pages.len() / 2).max(2),
            "metric_1 touched {} / {} pages (expected clustered localization)",
            plan.pages.len(),
            seg.pages.len()
        );

        // Exact data verification via collect and via Cursor (used by retention).
        let mut buf = Buffers::default();
        let mut rows = vec![vec![]; metric_b_ids.len()];
        seg.collect(&metric_b_ids, i64::MIN, i64::MAX, &mut rows, &mut buf)
            .unwrap();
        for (&id, row) in metric_b_ids.iter().zip(&rows) {
            assert_eq!(row.len(), 80);
            for (k, p) in row.iter().enumerate() {
                assert_eq!(p.ts, base_ts + (k as i64) * 15_000);
                assert_eq!(p.value(), (id as f64) + (k as f64) * 0.5);
            }
        }

        // Verify Cursor yields strictly ascending SeriesId order across clustered segment.
        let mut cursor = Cursor::new(&seg).unwrap();
        let mut seen = 0u32;
        let mut pts = Vec::new();
        while let Some(id) = cursor.id() {
            assert_eq!(id, seen);
            pts.clear();
            cursor.take(&mut pts).unwrap();
            assert_eq!(pts.len(), if id % 4 == 3 { 4 } else { 80 });
            seen += 1;
        }
        assert_eq!(seen, 2000);

        // Merge with clustering and verify roundtrip.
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
            assert_eq!(row.len(), 78);
            assert_eq!(row[0].ts, base_ts + 30_000);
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

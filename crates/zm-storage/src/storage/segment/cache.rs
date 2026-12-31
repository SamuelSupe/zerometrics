//! Query-independent, decoded data from checksummed immutable pages. No
//! selectors, time ranges, aggregates or head samples are part of the cache.
use super::{Buffers, Index, Segment, codec, row};
use crate::storage::{Stats, floats::Column};
use anyhow::{Result, ensure};
use hashbrown::HashMap;
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

const SHARDS: usize = 64;
type Key = (u64, u64);

pub(in crate::storage) fn next_id() -> u64 {
    static ID: AtomicU64 = AtomicU64::new(1);
    ID.fetch_add(1, Relaxed)
}

struct Page {
    columns: Vec<(u32, Option<Arc<Column>>)>,
    bytes: usize,
}

struct PageStamps {
    columns: Vec<(u32, codec::StampSpan)>,
    bytes: usize,
}

#[derive(Clone)]
enum Cached {
    Page(Arc<Page>),
    Stamps(Arc<PageStamps>),
}

impl Cached {
    #[inline]
    fn bytes(&self) -> usize {
        match self {
            Self::Page(p) => p.bytes,
            Self::Stamps(s) => s.bytes,
        }
    }
}

#[derive(Default)]
struct Shard {
    map: HashMap<Key, Cached>,
    order: VecDeque<Key>,
    bytes: usize,
}

impl Shard {
    fn insert(&mut self, key: Key, entry: Cached, capacity: usize, retired: &mut Vec<Cached>) {
        let bytes = entry.bytes();
        if let Some(existing) = self.map.get(&key) {
            match (existing, &entry) {
                // Never downgrade a decoded Page to Stamps, and ignore duplicate inserts.
                (Cached::Page(_), _) | (Cached::Stamps(_), Cached::Stamps(_)) => return,
                (Cached::Stamps(_), Cached::Page(_)) => {
                    if let Some(prev) = self.map.remove(&key) {
                        self.bytes -= prev.bytes();
                        retired.push(prev);
                    }
                    if let Some(pos) = self.order.iter().position(|k| k == &key) {
                        self.order.remove(pos);
                    }
                }
            }
        }
        while self.bytes + bytes > capacity {
            let old = self.order.pop_front().expect("nonempty block cache");
            let prev = self.map.remove(&old).expect("cache and queue agree");
            self.bytes -= prev.bytes();
            retired.push(prev);
        }
        self.bytes += bytes;
        self.order.push_back(key);
        self.map.insert(key, entry);
    }
}

pub(in crate::storage) struct Blocks {
    shards: Box<[Mutex<Shard>]>,
    capacity: usize,
}

impl Blocks {
    pub(in crate::storage) fn new(mib: usize) -> Self {
        let shards = (0..SHARDS).map(|_| Mutex::new(Shard::default())).collect();
        Self {
            shards,
            capacity: mib * 1024 * 1024 / SHARDS,
        }
    }
    pub(in crate::storage) fn bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lock().bytes).sum()
    }

    #[inline]
    fn shard_for(&self, key: Key) -> &Mutex<Shard> {
        let hash = (key.1 ^ key.0.rotate_left(29)).wrapping_mul(0x9e3779b97f4a7c15);
        &self.shards[(hash >> (64 - SHARDS.trailing_zeros())) as usize]
    }

    fn page(
        &self,
        seg: &Segment,
        idx: &Index,
        buf: &mut Buffers,
        stats: &Stats,
    ) -> Result<Arc<Page>> {
        let key = (seg.cache_id, idx.offset);
        let shard = self.shard_for(key);
        if self.capacity != 0
            && let Some(Cached::Page(hit)) = shard.lock().map.get(&key).cloned()
        {
            stats.query_block_hits.fetch_add(1, Relaxed);
            return Ok(hit);
        }
        stats.query_block_misses.fetch_add(1, Relaxed);
        // Duplicate misses may run concurrently. Never hold a lock over
        // pread, checksumming, decompression or the final drop of old pages.
        let n = seg.read_page(idx, buf)?;
        let mut columns = Vec::with_capacity(n);
        let mut pairs = Vec::new();
        let mut words = Vec::new();
        let mut bytes = 192 + n * size_of::<(u32, Option<Arc<Column>>)>();
        for i in 0..n {
            let data = row(&buf.raw, n, i)?;
            let col = if codec::plain(data) {
                let decoded = if let Some(grid) = codec::regular_values(data, &mut words)? {
                    Column::from_values(grid.first, grid.stride, &mut words, grid.packed)
                } else {
                    pairs.clear();
                    codec::decode_selected(data, i64::MIN, i64::MAX, &mut pairs, false)?;
                    Column::new(&pairs)
                };
                decoded.map(|c| {
                    bytes += c.bytes();
                    Arc::new(c)
                })
            } else {
                None
            };
            columns.push((codec::read_id(&buf.raw, i), col));
            // Very compressible pages can expand far beyond their encoded
            // size. Send them through the ordinary per-series selector.
            ensure!(bytes <= 16 * 1024 * 1024, "large decoded page");
        }
        let page = Arc::new(Page { columns, bytes });
        if bytes <= self.capacity {
            let mut retired = Vec::new();
            let mut s = shard.lock();
            if let Some(Cached::Page(hit)) = s.map.get(&key) {
                return Ok(hit.clone());
            }
            s.insert(key, Cached::Page(page.clone()), self.capacity, &mut retired);
            drop(s);
            drop(retired);
        }
        Ok(page)
    }

    fn stamps(
        &self,
        seg: &Segment,
        idx: &Index,
        buf: &mut Buffers,
        stats: &Stats,
    ) -> Result<Cached> {
        let key = (seg.cache_id, idx.offset);
        let shard = self.shard_for(key);
        if self.capacity != 0
            && let Some(hit) = shard.lock().map.get(&key).cloned()
        {
            stats.query_block_hits.fetch_add(1, Relaxed);
            return Ok(hit);
        }
        stats.query_block_misses.fetch_add(1, Relaxed);
        let n = seg.read_page(idx, buf)?;
        let mut columns = Vec::with_capacity(n);
        let mut bytes = 128 + n * size_of::<(u32, codec::StampSpan)>();
        for i in 0..n {
            let span = codec::read_stamps(row(&buf.raw, n, i)?)?;
            bytes += span.bytes();
            columns.push((codec::read_id(&buf.raw, i), span));
        }
        let stamps = Arc::new(PageStamps { columns, bytes });
        let entry = Cached::Stamps(stamps);
        if bytes <= self.capacity {
            let mut retired = Vec::new();
            let mut s = shard.lock();
            if let Some(hit) = s.map.get(&key) {
                return Ok(hit.clone());
            }
            s.insert(key, entry.clone(), self.capacity, &mut retired);
            drop(s);
            drop(retired);
        }
        Ok(entry)
    }

    /// Check `ids[ks]` against a cached entry; returns `true` if every ID was resolved,
    /// or `false` if a non-plain column (`None`) needs raw page inspection.
    fn mark_cached_entry(
        entry: &Cached,
        idx: &Index,
        ids: &[u32],
        ks: std::ops::Range<usize>,
        lo: i64,
        hi: i64,
        hits: &mut [bool],
    ) -> bool {
        match entry {
            Cached::Page(page) => {
                let mut i = page.columns.partition_point(|(id, _)| *id < ids[ks.start]);
                let mut need_raw = false;
                for k in ks {
                    if hits[k] {
                        continue;
                    }
                    while let Some((id, _)) = page.columns.get(i) {
                        if *id >= ids[k] {
                            break;
                        }
                        i += 1;
                    }
                    if let Some((id, col)) = page.columns.get(i)
                        && *id == ids[k]
                    {
                        if idx.lo >= lo && idx.hi <= hi {
                            hits[k] = true;
                        } else if let Some(col) = col {
                            if col.has_point_in(lo, hi) {
                                hits[k] = true;
                            }
                        } else {
                            need_raw = true;
                        }
                        i += 1;
                    }
                }
                !need_raw
            }
            Cached::Stamps(stamps) => {
                let mut i = stamps
                    .columns
                    .partition_point(|(id, _)| *id < ids[ks.start]);
                for k in ks {
                    if hits[k] {
                        continue;
                    }
                    while let Some((id, _)) = stamps.columns.get(i) {
                        if *id >= ids[k] {
                            break;
                        }
                        i += 1;
                    }
                    if let Some((id, span)) = stamps.columns.get(i)
                        && *id == ids[k]
                    {
                        if (idx.lo >= lo && idx.hi <= hi) || span.has_point_in(lo, hi) {
                            hits[k] = true;
                        }
                        i += 1;
                    }
                }
                true
            }
        }
    }

    /// Cache-backed existence probe for sorted unique `ids` in `[lo, hi]`.
    /// Uses already-decoded `Page` or compact timestamp-only `PageStamps` entries to avoid
    /// repeating `pread + CRC32 + LZ4/Zstd` decompression across narrow-window metadata queries.
    pub(in crate::storage) fn mark_present(
        &self,
        seg: &Segment,
        ids: &[u32],
        (lo, hi): (i64, i64),
        hits: &mut [bool],
        buf: &mut Buffers,
        stats: &Stats,
    ) -> Result<()> {
        if seg.part.max < lo || seg.part.min > hi || ids.is_empty() {
            return Ok(());
        }
        if self.capacity == 0 {
            return seg.mark_present(ids, lo, hi, hits, buf);
        }
        seg.matching_pages(ids, lo, hi, |idx, ks| {
            if ks.clone().all(|k| hits[k]) {
                return Ok(());
            }
            let entry = self.stamps(seg, idx, buf, stats)?;
            if !Self::mark_cached_entry(&entry, idx, ids, ks.clone(), lo, hi, hits) {
                seg.mark_present_page(idx, ids, ks, (lo, hi), hits, buf)?;
            }
            Ok(())
        })
    }

    /// Strictly non-blocking existence probe using only already-cached `Blocks` entries.
    /// Returns `true` if every overlapping page was resolved purely from memory, or `false`
    /// if any page missed the cache (caller should fall back to blocking I/O).
    pub(in crate::storage) fn try_mark_present_cached(
        &self,
        seg: &Segment,
        ids: &[u32],
        lo: i64,
        hi: i64,
        hits: &mut [bool],
        stats: &Stats,
    ) -> bool {
        if seg.part.max < lo || seg.part.min > hi || ids.is_empty() {
            return true;
        }
        if self.capacity == 0 {
            return false;
        }
        let mut all_cached = true;
        let _ = seg.matching_pages(ids, lo, hi, |idx, ks| {
            if !all_cached || ks.clone().all(|k| hits[k]) {
                return Ok(());
            }
            let key = (seg.cache_id, idx.offset);
            let entry = self.shard_for(key).lock().map.get(&key).cloned();
            let Some(entry) = entry else {
                all_cached = false;
                return Ok(());
            };
            stats.query_block_hits.fetch_add(1, Relaxed);
            if !Self::mark_cached_entry(&entry, idx, ids, ks, lo, hi, hits) {
                all_cached = false;
            }
            Ok(())
        });
        all_cached
    }

    pub(in crate::storage) fn visit(
        &self,
        seg: &Segment,
        ids: &[u32],
        range: std::ops::RangeInclusive<i64>,
        buf: &mut Buffers,
        stats: &Stats,
        mut visit: impl FnMut(usize, &Arc<Column>) -> Result<()>,
    ) -> Result<()> {
        let (lo, hi) = range.into_inner();
        seg.matching_pages(ids, lo, hi, |idx, ks| {
            let page = self.page(seg, idx, buf, stats)?;
            let mut i = page.columns.partition_point(|(id, _)| *id < ids[ks.start]);
            for k in ks {
                while let Some((id, col)) = page.columns.get(i) {
                    if *id > ids[k] {
                        break;
                    }
                    i += 1;
                    if *id == ids[k] {
                        visit(k, col.as_ref().ok_or(crate::storage::floats::Unsupported)?)?;
                        break;
                    }
                }
            }
            Ok(())
        })
    }
}

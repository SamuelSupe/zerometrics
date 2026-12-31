//! Unified query-independent page cache over checksummed immutable pages.
//!
//! Cache misses verify CRC32, decompress raw page bytes (using Segment-Major coalesced
//! `pread` + `posix_fadvise`), and store ONLY the decompressed page + directory without
//! eagerly decoding all 512–8,192 series or running `float_flags` on untouched series.
//! Individual `SeriesId` columns are decoded on demand and cached lazily per slot under
//! exact shard byte accounting.
use super::{
    Buffers, COALESCE_GAP, COALESCE_MAX, HitKsIter, Index, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD,
    PagePlanBuf, Segment, URING_SPAN_MAX, URING_WAVE_MAX_BYTES, URING_WAVE_MAX_SPANS, codec,
    for_each_matching_col, mark_present_raw_page, row, validate_raw_page,
};
use crate::storage::{Stats, floats::Column};
use anyhow::Result;
use hashbrown::HashMap;
use parking_lot::Mutex;
use rayon::prelude::*;
use std::{
    collections::VecDeque,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
};

type Key = (u64, u64);

pub(in crate::storage) fn next_id() -> u64 {
    static ID: AtomicU64 = AtomicU64::new(1);
    ID.fetch_add(1, Relaxed)
}

enum DecodedCol {
    Plain(Arc<Column>),
    Unsupported,
}

pub(in crate::storage) struct CachedPage {
    pub(in crate::storage) raw: Box<[u8]>,
    pub(in crate::storage) kind: u8,
    pub(in crate::storage) series_count: usize,
    base_bytes: usize,
    charged_bytes: AtomicUsize,
    cols: OnceLock<Box<[OnceLock<DecodedCol>]>>,
}

impl CachedPage {
    pub(super) fn new(raw: Box<[u8]>, kind: u8) -> Result<Self> {
        let series_count = validate_raw_page(&raw, kind)?;
        let base_bytes = size_of::<Self>() + 64 + raw.len();
        Ok(Self {
            raw,
            kind,
            series_count,
            base_bytes,
            charged_bytes: AtomicUsize::new(0),
            cols: OnceLock::new(),
        })
    }

    #[inline]
    fn total_bytes(&self) -> usize {
        self.base_bytes + self.charged_bytes.load(Relaxed)
    }
}

#[derive(Default)]
struct Shard {
    map: HashMap<Key, Arc<CachedPage>>,
    order: VecDeque<Key>,
    bytes: usize,
}

impl Shard {
    fn insert(
        &mut self,
        key: Key,
        page: Arc<CachedPage>,
        capacity: usize,
        retired: &mut Vec<Arc<CachedPage>>,
    ) -> Arc<CachedPage> {
        if let Some(existing) = self.map.get(&key) {
            return existing.clone();
        }
        let bytes = page.total_bytes();
        if bytes > capacity {
            return page;
        }
        while self.bytes + bytes > capacity {
            let old = self.order.pop_front().expect("nonempty block cache");
            let prev = self.map.remove(&old).expect("cache and queue agree");
            self.bytes -= prev.total_bytes();
            retired.push(prev);
        }
        self.bytes += bytes;
        self.order.push_back(key);
        self.map.insert(key, page.clone());
        page
    }

    /// Evict older pages (never evicting `keep_key`) to make room for `add_bytes`
    /// of lazily decoded column data on `keep_key`. Returns true if room was made.
    fn make_room_for_upgrade(
        &mut self,
        keep_key: Key,
        add_bytes: usize,
        capacity: usize,
        retired: &mut Vec<Arc<CachedPage>>,
    ) -> bool {
        if add_bytes > capacity {
            return false;
        }
        while self.bytes + add_bytes > capacity {
            let Some(front) = self.order.front().copied() else {
                return false;
            };
            if front == keep_key {
                if self.order.len() <= 1 {
                    return false;
                }
                self.order.pop_front();
                self.order.push_back(front);
                continue;
            }
            self.order.pop_front();
            let prev = self.map.remove(&front).expect("cache and queue agree");
            self.bytes -= prev.total_bytes();
            retired.push(prev);
        }
        true
    }
}

pub(in crate::storage) struct Blocks {
    shards: Box<[Mutex<Shard>]>,
    shard_mask: usize,
    capacity: usize,
}

enum WaveItem {
    Hit(Arc<CachedPage>),
    Miss { read_idx: usize, in_span_off: usize },
}

#[derive(Default)]
struct ColdWave {
    start_plan_idx: usize,
    end_plan_idx: usize,
    items: Vec<WaveItem>,
    read_plans: Vec<zm_core::io_uring::OwnedReadPlan>,
    miss_count: usize,
}

impl ColdWave {
    fn clear(&mut self) {
        self.start_plan_idx = 0;
        self.end_plan_idx = 0;
        self.items.clear();
        self.read_plans.clear();
        self.miss_count = 0;
    }
}

const MAX_SKIP_HITS_IN_WAVE: usize = 64;

impl Blocks {
    pub(in crate::storage) fn new(mib: usize) -> Self {
        let num_shards = if mib == 0 {
            1
        } else {
            // Keep per-shard capacity >= 1 MiB for small caches so 128 KiB pages fit cleanly,
            // scaling up to 64 shards for large multi-GiB caches.
            (mib / 2).clamp(1, 64).next_power_of_two().min(64)
        };
        let shards = (0..num_shards)
            .map(|_| Mutex::new(Shard::default()))
            .collect();
        let total = mib.saturating_mul(1024 * 1024);
        Self {
            shards,
            shard_mask: num_shards - 1,
            capacity: total / num_shards,
        }
    }

    pub(in crate::storage) fn bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lock().bytes).sum()
    }

    #[cfg(test)]
    pub(in crate::storage) fn decoded_columns_count(&self) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.lock()
                    .map
                    .values()
                    .map(|p| {
                        p.cols.get().map_or(0, |arr| {
                            arr.iter().filter(|slot| slot.get().is_some()).count()
                        })
                    })
                    .sum::<usize>()
            })
            .sum()
    }

    #[inline]
    fn shard_for(&self, key: Key) -> &Mutex<Shard> {
        let hash = (key.1 ^ key.0.rotate_left(29)).wrapping_mul(0x9e3779b97f4a7c15);
        let idx = ((hash >> 56) as usize) & self.shard_mask;
        &self.shards[idx]
    }

    #[inline]
    fn get(&self, key: Key) -> Option<Arc<CachedPage>> {
        if self.capacity == 0 {
            return None;
        }
        self.shard_for(key).lock().map.get(&key).cloned()
    }

    fn insert_page(&self, key: Key, page: Arc<CachedPage>) -> Arc<CachedPage> {
        if self.capacity == 0 || page.total_bytes() > self.capacity {
            return page;
        }
        let mut retired = Vec::new();
        let out = {
            let mut shard = self.shard_for(key).lock();
            shard.insert(key, page, self.capacity, &mut retired)
        };
        drop(retired);
        out
    }

    /// Decode ONLY `col_idx` on demand from a cached raw page and lazily cache the
    /// resulting `Arc<Column>` under exact shard byte accounting.
    fn decode_column(
        &self,
        key: Key,
        page: &Arc<CachedPage>,
        col_idx: usize,
        words: &mut Vec<u64>,
        pairs: &mut Vec<[u64; 2]>,
    ) -> Result<Arc<Column>> {
        if let Some(arr) = page.cols.get()
            && let Some(slot) = arr[col_idx].get()
        {
            return match slot {
                DecodedCol::Plain(col) => Ok(col.clone()),
                DecodedCol::Unsupported => Err(crate::storage::floats::Unsupported.into()),
            };
        }

        let decoded: Option<Arc<Column>> = match page.kind {
            PAGE_KIND_STANDARD => {
                let data = row(&page.raw, page.series_count, col_idx)?;
                if codec::plain(data) {
                    let col = if let Some(grid) = codec::regular_values(data, words)? {
                        Column::from_values(grid.first, grid.stride, words, grid.packed)
                    } else {
                        pairs.clear();
                        codec::decode_selected(data, i64::MIN, i64::MAX, pairs, false)?;
                        Column::new(pairs)
                    };
                    col.map(Arc::new)
                } else {
                    None
                }
            }
            PAGE_KIND_MINIBLOCK => {
                let view = codec::miniblock::MiniPageView::parse(&page.raw)?;
                view.decode_all_pairs(col_idx, pairs)?;
                Column::new(pairs).map(Arc::new)
            }
            k => anyhow::bail!("unknown page kind {k}"),
        };

        if self.capacity > 0 {
            let col_bytes = decoded.as_ref().map_or(0, |c| c.bytes());
            let mut retired = Vec::new();
            {
                let mut shard = self.shard_for(key).lock();
                if shard
                    .map
                    .get(&key)
                    .is_some_and(|existing| Arc::ptr_eq(existing, page))
                {
                    let array_bytes = if page.cols.get().is_none() {
                        page.series_count * size_of::<OnceLock<DecodedCol>>()
                    } else {
                        0
                    };
                    let add_bytes = col_bytes + array_bytes;
                    if page.total_bytes() + add_bytes <= self.capacity
                        && shard.make_room_for_upgrade(key, add_bytes, self.capacity, &mut retired)
                    {
                        let arr = page.cols.get_or_init(|| {
                            (0..page.series_count)
                                .map(|_| OnceLock::new())
                                .collect::<Vec<_>>()
                                .into_boxed_slice()
                        });
                        let mut charged = array_bytes;
                        if arr[col_idx].get().is_none() {
                            let entry = match &decoded {
                                Some(c) => DecodedCol::Plain(c.clone()),
                                None => DecodedCol::Unsupported,
                            };
                            let _ = arr[col_idx].set(entry);
                            charged += col_bytes;
                        }
                        if charged > 0 {
                            page.charged_bytes.fetch_add(charged, Relaxed);
                            shard.bytes += charged;
                        }
                    }
                }
            }
            drop(retired);
        }

        decoded.ok_or_else(|| crate::storage::floats::Unsupported.into())
    }

    /// Unified Segment-Major cached page scanner with coalesced cold `pread`,
    /// `posix_fadvise` lookahead, and parallel Rayon CRC/decompression for multi-page
    /// cold spans (outside all cache shard locks).
    #[allow(clippy::too_many_arguments)]
    pub(in crate::storage) fn visit_pages(
        &self,
        seg: &Segment,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        on_page: impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        self.visit_pages_inner(seg, ids, lo, hi, buf, stats, check, true, on_page)
    }

    /// Strictly sequential variant of `visit_pages` for callers holding locks
    /// (such as `Writer::commit` -> `Snapshot::latest_for_write`), ensuring Rayon
    /// is never invoked while any write/catalog lock is held.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::storage) fn visit_pages_seq(
        &self,
        seg: &Segment,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        on_page: impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        self.visit_pages_inner(seg, ids, lo, hi, buf, stats, check, false, on_page)
    }

    /// Plan a wave of cold cache misses (and any interleaved cache hits in exact plan order)
    /// starting at `start_idx`. Returns `true` if at least one cold miss was planned.
    #[allow(clippy::too_many_arguments)]
    fn plan_cold_wave(
        &self,
        seg: &Segment,
        plan: &PagePlanBuf,
        start_idx: usize,
        assume_first_miss: bool,
        span_max: u64,
        max_spans: usize,
        wave_max_bytes: u64,
        wave: &mut ColdWave,
    ) -> bool {
        wave.clear();
        let total = plan.pages.len();
        if start_idx >= total {
            return false;
        }
        wave.start_plan_idx = start_idx;
        let mut wave_bytes = 0u64;
        // Active coalescing span: (read_idx, span_start, span_end)
        let mut active_span: Option<(usize, u64, u64)> = None;
        let mut last_miss_items_len = 0usize;
        let mut consecutive_hits = 0usize;
        let mut j = start_idx;

        while j < total {
            let hit_j = &plan.pages[j];
            let idx_j = &seg.pages[hit_j.page_idx];
            let page_len = idx_j.packed as u64;

            // If we have an active span, check whether `j` could still coalesce into it.
            if let Some((_, span_start, span_end)) = active_span {
                let gap = idx_j.offset.saturating_sub(span_end);
                let new_end = idx_j.offset + page_len;
                let new_span_len = new_end - span_start;
                if gap > COALESCE_GAP
                    || new_span_len > span_max
                    || wave_bytes + new_span_len > wave_max_bytes
                {
                    let len = (span_end - span_start) as usize;
                    wave.read_plans.push(zm_core::io_uring::OwnedReadPlan {
                        offset: span_start,
                        len,
                    });
                    wave_bytes += len as u64;
                    active_span = None;
                    if wave.read_plans.len() >= max_spans || wave_bytes >= wave_max_bytes {
                        break;
                    }
                }
            }

            let cached = if j == start_idx && assume_first_miss {
                None
            } else {
                self.get((seg.cache_id, idx_j.offset))
            };

            if let Some(page) = cached {
                if consecutive_hits >= MAX_SKIP_HITS_IN_WAVE {
                    break;
                }
                consecutive_hits += 1;
                wave.items.push(WaveItem::Hit(page));
                j += 1;
                continue;
            }

            consecutive_hits = 0;
            if let Some((read_idx, span_start, ref mut span_end)) = active_span {
                let in_span_off = (idx_j.offset - span_start) as usize;
                *span_end = idx_j.offset + page_len;
                wave.items.push(WaveItem::Miss {
                    read_idx,
                    in_span_off,
                });
                wave.miss_count += 1;
                last_miss_items_len = wave.items.len();
                j += 1;
            } else {
                // Start a new span if within wave limits (always accept the very first miss).
                if !wave.read_plans.is_empty() && wave_bytes + page_len > wave_max_bytes {
                    break;
                }
                let read_idx = wave.read_plans.len();
                let span_start = idx_j.offset;
                let span_end = span_start + page_len;
                active_span = Some((read_idx, span_start, span_end));
                wave.items.push(WaveItem::Miss {
                    read_idx,
                    in_span_off: 0,
                });
                wave.miss_count += 1;
                last_miss_items_len = wave.items.len();
                j += 1;
            }
        }

        if let Some((_, span_start, span_end)) = active_span {
            wave.read_plans.push(zm_core::io_uring::OwnedReadPlan {
                offset: span_start,
                len: (span_end - span_start) as usize,
            });
        }

        if wave.miss_count == 0 {
            wave.clear();
            return false;
        }
        // Drop trailing cache hits after the last cold miss so they are served with `check()?`
        // in the outer loop or next wave.
        wave.items.truncate(last_miss_items_len);
        wave.end_plan_idx = start_idx + last_miss_items_len;
        true
    }

    /// Decompress (parallel Rayon outside shard locks when `allow_parallel`), install in cache,
    /// and deliver every page in `wave` in exact plan order.
    #[allow(clippy::too_many_arguments)]
    fn process_wave<'s>(
        &self,
        seg: &Segment,
        plan: &PagePlanBuf,
        wave: &ColdWave,
        span_bytes: impl Fn(usize) -> &'s [u8] + Sync,
        stats: &Stats,
        allow_parallel: bool,
        on_page: &mut impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        let parallel_min = if seg.is_zstd() { 4 } else { 8 };
        if allow_parallel && wave.miss_count >= parallel_min {
            let miss_positions: Vec<(usize, usize, usize)> = wave
                .items
                .iter()
                .enumerate()
                .filter_map(|(offset_idx, item)| match *item {
                    WaveItem::Miss {
                        read_idx,
                        in_span_off,
                    } => Some((offset_idx, read_idx, in_span_off)),
                    WaveItem::Hit(_) => None,
                })
                .collect();
            let decoded: Vec<(usize, Arc<CachedPage>)> = miss_positions
                .into_par_iter()
                .map(
                    |(offset_idx, read_idx, in_span_off)| -> Result<(usize, Arc<CachedPage>)> {
                        let hit_m = &plan.pages[wave.start_plan_idx + offset_idx];
                        let idx_m = &seg.pages[hit_m.page_idx];
                        let packed =
                            &span_bytes(read_idx)[in_span_off..in_span_off + idx_m.packed as usize];
                        let mut raw = Vec::new();
                        seg.decompress_page(idx_m, packed, &mut raw)?;
                        let page = Arc::new(CachedPage::new(raw.into_boxed_slice(), idx_m.kind)?);
                        Ok((offset_idx, page))
                    },
                )
                .collect::<Result<Vec<_>>>()?;
            let mut dec_iter = decoded.into_iter();
            for (offset_idx, item) in wave.items.iter().enumerate() {
                let hit_m = &plan.pages[wave.start_plan_idx + offset_idx];
                let idx_m = &seg.pages[hit_m.page_idx];
                let page = match item {
                    WaveItem::Hit(hit) => {
                        stats.query_block_hits.fetch_add(1, Relaxed);
                        hit.clone()
                    }
                    WaveItem::Miss { .. } => {
                        let (idx_check, p) = dec_iter.next().expect("decoded miss count");
                        debug_assert_eq!(idx_check, offset_idx);
                        stats.query_block_misses.fetch_add(1, Relaxed);
                        self.insert_page((seg.cache_id, idx_m.offset), p)
                    }
                };
                on_page(&page, idx_m, plan.iter_ks(hit_m), plan.ks_len(hit_m))?;
            }
        } else {
            for (offset_idx, item) in wave.items.iter().enumerate() {
                let hit_m = &plan.pages[wave.start_plan_idx + offset_idx];
                let idx_m = &seg.pages[hit_m.page_idx];
                let page = match item {
                    WaveItem::Hit(hit) => {
                        stats.query_block_hits.fetch_add(1, Relaxed);
                        hit.clone()
                    }
                    WaveItem::Miss {
                        read_idx,
                        in_span_off,
                    } => {
                        let packed = &span_bytes(*read_idx)
                            [*in_span_off..*in_span_off + idx_m.packed as usize];
                        let mut raw = Vec::new();
                        seg.decompress_page(idx_m, packed, &mut raw)?;
                        let p = Arc::new(CachedPage::new(raw.into_boxed_slice(), idx_m.kind)?);
                        stats.query_block_misses.fetch_add(1, Relaxed);
                        self.insert_page((seg.cache_id, idx_m.offset), p)
                    }
                };
                on_page(&page, idx_m, plan.iter_ks(hit_m), plan.ks_len(hit_m))?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_pages_inner(
        &self,
        seg: &Segment,
        ids: &[u32],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        allow_parallel: bool,
        mut on_page: impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        let mut plan = std::mem::take(&mut buf.plan);
        seg.plan_pages(ids, lo, hi, &mut plan);
        let result = (|| -> Result<()> {
            let total = plan.pages.len();
            if total == 0 {
                return Ok(());
            }
            let local_file = seg.local_file();
            let uring_active = local_file.is_some() && zm_core::io_uring::is_active();
            let mut prefetched_through = 0usize;
            let mut wave_cur = ColdWave::default();
            let mut wave_next = ColdWave::default();
            let mut i = 0usize;
            while i < total {
                check()?;
                let hit_i = &plan.pages[i];
                let idx_i = &seg.pages[hit_i.page_idx];
                let key_i = (seg.cache_id, idx_i.offset);
                if let Some(page) = self.get(key_i) {
                    stats.query_block_hits.fetch_add(1, Relaxed);
                    on_page(&page, idx_i, plan.iter_ks(hit_i), plan.ks_len(hit_i))?;
                    i += 1;
                    continue;
                }
                let Some(file) = local_file else {
                    seg.read_remote_packed(
                        hit_i.page_idx,
                        idx_i,
                        buf.budget.as_deref(),
                        &mut buf.packed,
                    )?;
                    let mut raw = Vec::new();
                    seg.decompress_page(idx_i, &buf.packed, &mut raw)?;
                    let page = Arc::new(CachedPage::new(raw.into_boxed_slice(), idx_i.kind)?);
                    stats.query_block_misses.fetch_add(1, Relaxed);
                    let page = self.insert_page(key_i, page);
                    on_page(&page, idx_i, plan.iter_ks(hit_i), plan.ks_len(hit_i))?;
                    i += 1;
                    continue;
                };

                // Local cache miss at `i`.
                if uring_active {
                    // Wave 0 caps at <= 2 MiB per span & total so large contiguous scans start
                    // Rayon decompression after the first 2 MiB while Wave 1 (2–4 MiB) is in-flight.
                    let planned = self.plan_cold_wave(
                        seg,
                        &plan,
                        i,
                        true,
                        URING_SPAN_MAX,
                        URING_WAVE_MAX_SPANS,
                        URING_SPAN_MAX,
                        &mut wave_cur,
                    );
                    debug_assert!(planned);
                    if wave_cur.read_plans.len() >= 2 || wave_cur.end_plan_idx < total {
                        let mut slab_a = std::mem::take(&mut buf.io_buf);
                        let mut slab_b = std::mem::take(&mut buf.io_buf_next);
                        let wave_res = (|| -> Result<usize> {
                            let mut completed = zm_core::io_uring::submit_reads(
                                file,
                                &wave_cur.read_plans,
                                std::mem::take(&mut slab_a),
                            )?
                            .finish()?;
                            loop {
                                let next_start = wave_cur.end_plan_idx;
                                let has_next = if next_start < total {
                                    self.plan_cold_wave(
                                        seg,
                                        &plan,
                                        next_start,
                                        false,
                                        URING_SPAN_MAX,
                                        URING_WAVE_MAX_SPANS,
                                        URING_WAVE_MAX_BYTES,
                                        &mut wave_next,
                                    )
                                } else {
                                    false
                                };
                                let next_flight = if has_next {
                                    let flight = zm_core::io_uring::submit_reads(
                                        file,
                                        &wave_next.read_plans,
                                        std::mem::take(&mut slab_b),
                                    )?;
                                    // Issue batched fadvise only beyond the already-submitted wave.
                                    if wave_next.end_plan_idx < total
                                        && wave_next.end_plan_idx >= prefetched_through
                                    {
                                        prefetched_through = seg.prefetch_plan(
                                            &plan,
                                            wave_next.end_plan_idx,
                                            COALESCE_MAX * 2,
                                        );
                                    }
                                    Some(flight)
                                } else {
                                    None
                                };

                                self.process_wave(
                                    seg,
                                    &plan,
                                    &wave_cur,
                                    |span_idx| completed.slice(span_idx),
                                    stats,
                                    allow_parallel,
                                    &mut on_page,
                                )?;

                                let recycled = completed.into_slab();
                                let done_through = wave_cur.end_plan_idx;
                                let Some(flight) = next_flight else {
                                    slab_a = recycled;
                                    return Ok(done_through);
                                };

                                if let Err(err) = check() {
                                    slab_b = flight.take_slab();
                                    slab_a = recycled;
                                    return Err(err);
                                }

                                completed = flight.finish()?;
                                slab_b = recycled;
                                std::mem::swap(&mut wave_cur, &mut wave_next);
                            }
                        })();
                        if slab_a.capacity() > buf.io_buf.capacity() {
                            buf.io_buf = slab_a;
                        }
                        if slab_b.capacity() > buf.io_buf_next.capacity() {
                            buf.io_buf_next = slab_b;
                        }
                        i = wave_res?;
                        continue;
                    }
                } else {
                    // POSIX path: coalesce single span (gap <= 64 KiB, span <= 4 MiB).
                    let planned = self.plan_cold_wave(
                        seg,
                        &plan,
                        i,
                        true,
                        COALESCE_MAX,
                        1,
                        COALESCE_MAX,
                        &mut wave_cur,
                    );
                    debug_assert!(planned);
                }

                let j = wave_cur.end_plan_idx;
                if j < total && j >= prefetched_through {
                    prefetched_through = seg.prefetch_plan(&plan, j, COALESCE_MAX * 2);
                }
                let span = wave_cur.read_plans[0];
                buf.io_buf.resize(span.len, 0);
                seg.read_local_range(span.offset, &mut buf.io_buf[..span.len])?;
                let io_slice = &buf.io_buf[..span.len];
                self.process_wave(
                    seg,
                    &plan,
                    &wave_cur,
                    |_| io_slice,
                    stats,
                    allow_parallel,
                    &mut on_page,
                )?;
                i = j;
            }
            Ok(())
        })();
        buf.plan = plan;
        result
    }

    /// Cache-backed existence probe for sorted unique `ids` in `[lo, hi]`.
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
        self.visit_pages(
            seg,
            ids,
            lo,
            hi,
            buf,
            stats,
            &|| Ok(()),
            |page, idx, ks, ks_len| {
                mark_present_raw_page(
                    idx,
                    &page.raw,
                    page.series_count,
                    ids,
                    ks,
                    ks_len,
                    (lo, hi),
                    hits,
                )
            },
        )
    }

    /// Strictly non-blocking existence probe using only already-cached `Blocks` entries.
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
        let mut plan = super::PagePlanBuf::default();
        seg.plan_pages(ids, lo, hi, &mut plan);
        for hit in &plan.pages {
            if plan.iter_ks(hit).all(|k| hits[k]) {
                continue;
            }
            let idx = &seg.pages[hit.page_idx];
            let Some(page) = self.get((seg.cache_id, idx.offset)) else {
                return false;
            };
            stats.query_block_hits.fetch_add(1, Relaxed);
            if mark_present_raw_page(
                idx,
                &page.raw,
                page.series_count,
                ids,
                plan.iter_ks(hit),
                plan.ks_len(hit),
                (lo, hi),
                hits,
            )
            .is_err()
            {
                return false;
            }
        }
        true
    }

    /// Visit plain float columns on demand for `Snapshot::float_rows` / `float_spans`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::storage) fn visit(
        &self,
        seg: &Segment,
        ids: &[u32],
        range: std::ops::RangeInclusive<i64>,
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        mut visit: impl FnMut(usize, &Arc<Column>) -> Result<()>,
    ) -> Result<()> {
        let (lo, hi) = range.into_inner();
        let mut words = std::mem::take(&mut buf.words);
        let mut pairs = std::mem::take(&mut buf.pairs);
        let result = self.visit_pages(
            seg,
            ids,
            lo,
            hi,
            buf,
            stats,
            check,
            |page, idx, ks, ks_len| {
                let key = (seg.cache_id, idx.offset);
                for_each_matching_col(
                    page.kind,
                    &page.raw,
                    page.series_count,
                    ids,
                    ks,
                    ks_len,
                    |k, col_idx| {
                        let col = self.decode_column(key, page, col_idx, &mut words, &mut pairs)?;
                        visit(k, &col)
                    },
                )
            },
        );
        buf.words = words;
        buf.pairs = pairs;
        result
    }
}

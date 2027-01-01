//! Unified query-independent page cache over checksummed immutable pages.
//! Caches decompressed bytes + `MiniHeader` with lazy per-series `Arc<Column>`
//! decoding, 1 shard lock/page on cold decode, zero-alloc warm fast-path, and Rayon batching.
use super::{
    Buffers, COALESCE_GAP, COALESCE_MAX, HitKsIter, Index, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD,
    PagePlanBuf, PageRef, Segment, URING_SPAN_MAX, URING_WAVE_MAX_BYTES, URING_WAVE_MAX_SPANS,
    codec, ensure_buf_len, for_each_matching_col, mark_present_raw_page, row, run_uring_waves,
    validate_raw_page,
};
use crate::storage::{
    Stats,
    codec::miniblock::{MiniCursor, MiniHeader, MiniPageView},
    floats::{Column, Unsupported},
};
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
type DecodeJob = (Key, Arc<CachedPage>, Vec<(usize, usize)>);
const MAX_SKIP_HITS_IN_WAVE: usize = 64;
const PAR_DECODE_BATCH_PAGES: usize = 32;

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
    pub(in crate::storage) mini: Option<MiniHeader>,
    base_bytes: usize,
    charged_bytes: AtomicUsize,
    cols: OnceLock<Box<[OnceLock<DecodedCol>]>>,
}
impl CachedPage {
    pub(super) fn new(raw: Box<[u8]>, kind: u8) -> Result<Self> {
        let (series_count, mini) = if kind == PAGE_KIND_MINIBLOCK {
            let h = MiniHeader::parse(&raw)?;
            (h.n_series, Some(h))
        } else {
            (validate_raw_page(&raw, kind)?, None)
        };
        let base_bytes = size_of::<Self>() + 64 + raw.len();
        Ok(Self {
            raw,
            kind,
            series_count,
            mini,
            base_bytes,
            charged_bytes: AtomicUsize::new(0),
            cols: OnceLock::new(),
        })
    }
    #[inline]
    pub(in crate::storage) fn mini_view(&self) -> Option<MiniPageView<'_>> {
        self.mini.map(|h| MiniPageView::from_header(&self.raw, h))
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
    fn evict_until(
        &mut self,
        keep: Option<Key>,
        need: usize,
        cap: usize,
        retired: &mut Vec<Arc<CachedPage>>,
    ) -> bool {
        if need > cap {
            return false;
        }
        while self.bytes + need > cap {
            let Some(front) = self.order.front().copied() else {
                return false;
            };
            if keep == Some(front) {
                if self.order.len() <= 1 {
                    return false;
                }
                self.order.rotate_left(1);
                continue;
            }
            self.order.pop_front();
            let prev = self.map.remove(&front).expect("cache and queue agree");
            self.bytes -= prev.total_bytes();
            retired.push(prev);
        }
        true
    }
    fn insert(
        &mut self,
        key: Key,
        page: Arc<CachedPage>,
        cap: usize,
        retired: &mut Vec<Arc<CachedPage>>,
    ) -> Arc<CachedPage> {
        if let Some(existing) = self.map.get(&key) {
            return existing.clone();
        }
        let bytes = page.total_bytes();
        if !self.evict_until(None, bytes, cap, retired) {
            return page;
        }
        self.bytes += bytes;
        self.order.push_back(key);
        self.map.insert(key, page.clone());
        page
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

impl Blocks {
    pub(in crate::storage) fn new(mib: usize) -> Self {
        let n = if mib == 0 {
            1
        } else {
            (mib / 2).clamp(1, 64).next_power_of_two().min(64)
        };
        Self {
            shards: (0..n).map(|_| Mutex::new(Shard::default())).collect(),
            shard_mask: n - 1,
            capacity: mib.saturating_mul(1024 * 1024) / n,
        }
    }
    pub(in crate::storage) fn bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lock().bytes).sum()
    }
    #[inline]
    fn shard_for(&self, key: Key) -> &Mutex<Shard> {
        let h = (key.1 ^ key.0.rotate_left(29)).wrapping_mul(0x9e3779b97f4a7c15);
        &self.shards[((h >> 56) as usize) & self.shard_mask]
    }
    #[inline]
    fn get(&self, key: Key) -> Option<Arc<CachedPage>> {
        (self.capacity > 0)
            .then(|| self.shard_for(key).lock().map.get(&key).cloned())
            .flatten()
    }
    fn insert_page(&self, key: Key, page: Arc<CachedPage>) -> Arc<CachedPage> {
        if self.capacity == 0 || page.total_bytes() > self.capacity {
            return page;
        }
        let mut retired = Vec::new();
        let out = self
            .shard_for(key)
            .lock()
            .insert(key, page, self.capacity, &mut retired);
        drop(retired);
        out
    }

    fn decode_page_batch(
        &self,
        key: Key,
        page: &Arc<CachedPage>,
        targets: &[(usize, usize)],
        words: &mut Vec<u64>,
        pairs: &mut Vec<[u64; 2]>,
        out: &mut Vec<(usize, Option<Arc<Column>>)>,
    ) -> Result<()> {
        out.clear();
        out.reserve(targets.len());
        let (arr, mut misses) = (page.cols.get(), Vec::new());
        for &(k, col_idx) in targets {
            match arr.and_then(|a| a[col_idx].get()) {
                Some(DecodedCol::Plain(c)) => out.push((k, Some(c.clone()))),
                Some(DecodedCol::Unsupported) => return Err(Unsupported.into()),
                None => {
                    misses.push((out.len(), col_idx));
                    out.push((k, None));
                }
            }
        }
        if misses.is_empty() {
            return Ok(());
        }
        let (mini_view, mut mini_cur) = (page.mini_view(), MiniCursor::default());
        for &(slot, col_idx) in &misses {
            out[slot].1 = match page.kind {
                PAGE_KIND_STANDARD => {
                    let data = row(&page.raw, page.series_count, col_idx)?;
                    if !codec::plain(data) {
                        None
                    } else if let Some(grid) = codec::regular_values(data, words)? {
                        Column::from_values(grid.first, grid.stride, words, grid.packed)
                            .map(Arc::new)
                    } else {
                        pairs.clear();
                        codec::decode_selected(data, i64::MIN, i64::MAX, pairs, false)?;
                        Column::new(pairs).map(Arc::new)
                    }
                }
                PAGE_KIND_MINIBLOCK => {
                    mini_view
                        .expect("validated MiniHeader")
                        .decode_all_pairs_cursor(col_idx, &mut mini_cur, pairs)?;
                    Column::new(pairs).map(Arc::new)
                }
                k => anyhow::bail!("unknown page kind {k}"),
            };
        }
        if self.capacity > 0 {
            let mut retired = Vec::new();
            {
                let mut shard = self.shard_for(key).lock();
                if shard.map.get(&key).is_some_and(|e| Arc::ptr_eq(e, page)) {
                    let arr_bytes = usize::from(page.cols.get().is_none())
                        * page.series_count
                        * size_of::<OnceLock<DecodedCol>>();
                    if arr_bytes == 0
                        || (page.total_bytes() + arr_bytes <= self.capacity
                            && shard.evict_until(Some(key), arr_bytes, self.capacity, &mut retired))
                    {
                        let arr = page.cols.get_or_init(|| {
                            (0..page.series_count).map(|_| OnceLock::new()).collect()
                        });
                        let mut charged = arr_bytes;
                        shard.bytes += arr_bytes;
                        for &(slot, col_idx) in &misses {
                            if arr[col_idx].get().is_some() {
                                continue;
                            }
                            let cb = out[slot].1.as_ref().map_or(0, |c| c.bytes());
                            if page.total_bytes() + charged + cb <= self.capacity
                                && shard.evict_until(Some(key), cb, self.capacity, &mut retired)
                            {
                                let e = out[slot].1.as_ref().map_or(DecodedCol::Unsupported, |c| {
                                    DecodedCol::Plain(c.clone())
                                });
                                if arr[col_idx].set(e).is_ok() {
                                    charged += cb;
                                    shard.bytes += cb;
                                }
                            }
                        }
                        if charged > 0 {
                            page.charged_bytes.fetch_add(charged, Relaxed);
                        }
                    }
                }
            }
            drop(retired);
        }
        if misses.iter().any(|&(slot, _)| out[slot].1.is_none()) {
            return Err(Unsupported.into());
        }
        Ok(())
    }

    fn plan_cold_wave(
        &self,
        seg: &Segment,
        plan: &PagePlanBuf,
        start_idx: usize,
        assume_first_miss: bool,
        (span_max, max_spans, wave_max_bytes): (u64, usize, u64),
    ) -> Option<ColdWave> {
        let total = plan.pages.len();
        if start_idx >= total {
            return None;
        }
        let mut wave = ColdWave {
            start_plan_idx: start_idx,
            ..Default::default()
        };
        let (mut wave_bytes, mut active, mut last_miss_len, mut hits_in_row, mut j) =
            (0u64, None::<(usize, u64, u64)>, 0usize, 0usize, start_idx);
        while j < total {
            let idx_j = &seg.pages[plan.pages[j].page_idx];
            let page_len = idx_j.packed as u64;
            if let Some((_, s, e)) = active {
                let ne = idx_j.offset + page_len;
                if idx_j.offset.saturating_sub(e) > COALESCE_GAP
                    || ne - s > span_max
                    || wave_bytes + (ne - s) > wave_max_bytes
                {
                    let len = (e - s) as usize;
                    wave.read_plans
                        .push(zm_core::io_uring::OwnedReadPlan { offset: s, len });
                    wave_bytes += len as u64;
                    active = None;
                    if wave.read_plans.len() >= max_spans || wave_bytes >= wave_max_bytes {
                        break;
                    }
                }
            }
            if !(j == start_idx && assume_first_miss)
                && let Some(page) = self.get((seg.cache_id, idx_j.offset))
            {
                if hits_in_row >= MAX_SKIP_HITS_IN_WAVE {
                    break;
                }
                hits_in_row += 1;
                wave.items.push(WaveItem::Hit(page));
                j += 1;
                continue;
            }
            hits_in_row = 0;
            if let Some((read_idx, s, ref mut e)) = active {
                *e = idx_j.offset + page_len;
                wave.items.push(WaveItem::Miss {
                    read_idx,
                    in_span_off: (idx_j.offset - s) as usize,
                });
            } else {
                if !wave.read_plans.is_empty() && wave_bytes + page_len > wave_max_bytes {
                    break;
                }
                let read_idx = wave.read_plans.len();
                active = Some((read_idx, idx_j.offset, idx_j.offset + page_len));
                wave.items.push(WaveItem::Miss {
                    read_idx,
                    in_span_off: 0,
                });
            }
            wave.miss_count += 1;
            last_miss_len = wave.items.len();
            j += 1;
        }
        if let Some((_, s, e)) = active {
            wave.read_plans.push(zm_core::io_uring::OwnedReadPlan {
                offset: s,
                len: (e - s) as usize,
            });
        }
        if wave.miss_count == 0 {
            return None;
        }
        wave.items.truncate(last_miss_len);
        wave.end_plan_idx = start_idx + last_miss_len;
        Some(wave)
    }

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
        let decode_miss =
            |(off_idx, read_idx, in_off): (usize, usize, usize)| -> Result<Arc<CachedPage>> {
                let idx_m = &seg.pages[plan.pages[wave.start_plan_idx + off_idx].page_idx];
                let packed = &span_bytes(read_idx)[in_off..in_off + idx_m.packed as usize];
                Ok(Arc::new(CachedPage::new(
                    seg.decompress_owned(idx_m, packed)?,
                    idx_m.kind,
                )?))
            };
        let mut par = (allow_parallel && wave.miss_count >= if seg.is_zstd() { 4 } else { 8 })
            .then(|| {
                let jobs: Vec<_> = wave
                    .items
                    .iter()
                    .enumerate()
                    .filter_map(|(o, it)| match *it {
                        WaveItem::Miss {
                            read_idx,
                            in_span_off,
                        } => Some((o, read_idx, in_span_off)),
                        WaveItem::Hit(_) => None,
                    })
                    .collect();
                jobs.into_par_iter()
                    .map(decode_miss)
                    .collect::<Result<Vec<_>>>()
                    .map(Vec::into_iter)
            })
            .transpose()?;
        for (off_idx, item) in wave.items.iter().enumerate() {
            let hit_m = &plan.pages[wave.start_plan_idx + off_idx];
            let idx_m = &seg.pages[hit_m.page_idx];
            let page = match *item {
                WaveItem::Hit(ref hit) => {
                    stats.query_block_hits.fetch_add(1, Relaxed);
                    hit.clone()
                }
                WaveItem::Miss {
                    read_idx,
                    in_span_off,
                } => {
                    let p = match par.as_mut() {
                        Some(it) => it.next().expect("decoded miss count"),
                        None => decode_miss((off_idx, read_idx, in_span_off))?,
                    };
                    stats.query_block_misses.fetch_add(1, Relaxed);
                    self.insert_page((seg.cache_id, idx_m.offset), p)
                }
            };
            on_page(&page, idx_m, plan.iter_ks(hit_m), plan.ks_len(hit_m))?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::storage) fn visit_pages(
        &self,
        seg: &Segment,
        ids: &[u32],
        (lo, hi): (i64, i64),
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
            let (mut prefetched, mut i) = (0usize, 0usize);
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
                    let raw = seg.decompress_owned(idx_i, &buf.packed[..idx_i.packed as usize])?;
                    let page = self.insert_page(key_i, Arc::new(CachedPage::new(raw, idx_i.kind)?));
                    stats.query_block_misses.fetch_add(1, Relaxed);
                    on_page(&page, idx_i, plan.iter_ks(hit_i), plan.ks_len(hit_i))?;
                    i += 1;
                    continue;
                };
                let limits = if uring_active {
                    (URING_SPAN_MAX, URING_WAVE_MAX_SPANS, URING_SPAN_MAX)
                } else {
                    (COALESCE_MAX, 1, COALESCE_MAX)
                };
                let wave = self
                    .plan_cold_wave(seg, &plan, i, true, limits)
                    .expect("miss planned");
                if uring_active && (wave.read_plans.len() >= 2 || wave.end_plan_idx < total) {
                    let last = run_uring_waves(
                        file,
                        (&mut buf.io_buf, &mut buf.io_buf_next),
                        wave,
                        |w| &w.read_plans,
                        |w| {
                            self.plan_cold_wave(
                                seg,
                                &plan,
                                w.end_plan_idx,
                                false,
                                (URING_SPAN_MAX, URING_WAVE_MAX_SPANS, URING_WAVE_MAX_BYTES),
                            )
                        },
                        |nw| {
                            if nw.end_plan_idx < total && nw.end_plan_idx >= prefetched {
                                prefetched =
                                    seg.prefetch_plan(&plan, nw.end_plan_idx, COALESCE_MAX * 2);
                            }
                        },
                        check,
                        |w, c| {
                            self.process_wave(
                                seg,
                                &plan,
                                w,
                                |si| c.slice(si),
                                stats,
                                allow_parallel,
                                &mut on_page,
                            )
                        },
                    )?;
                    i = last.end_plan_idx;
                    continue;
                }
                if wave.end_plan_idx < total && wave.end_plan_idx >= prefetched {
                    prefetched = seg.prefetch_plan(&plan, wave.end_plan_idx, COALESCE_MAX * 2);
                }
                let span = wave.read_plans[0];
                let dst = ensure_buf_len(&mut buf.io_buf, span.len);
                seg.read_local_range(span.offset, dst)?;
                self.process_wave(
                    seg,
                    &plan,
                    &wave,
                    |_| dst,
                    stats,
                    allow_parallel,
                    &mut on_page,
                )?;
                i = wave.end_plan_idx;
            }
            Ok(())
        })();
        buf.plan = plan;
        result
    }

    pub(in crate::storage) fn mark_present(
        &self,
        seg: &Segment,
        ids: &[u32],
        range: (i64, i64),
        hits: &mut [bool],
        buf: &mut Buffers,
        stats: &Stats,
    ) -> Result<()> {
        if seg.part.max < range.0 || seg.part.min > range.1 || ids.is_empty() {
            return Ok(());
        }
        if self.capacity == 0 {
            return seg.mark_present(ids, range.0, range.1, hits, buf);
        }
        self.visit_pages(
            seg,
            ids,
            range,
            buf,
            stats,
            &|| Ok(()),
            true,
            |page, idx, ks, ks_len| {
                mark_present_raw_page(
                    idx,
                    PageRef::from_cached(page),
                    ids,
                    ks,
                    ks_len,
                    range,
                    hits,
                )
            },
        )
    }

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
        let mut plan = PagePlanBuf::default();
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
                PageRef::from_cached(&page),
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

    fn flush_decode_batch(
        &self,
        batch: &mut Vec<DecodeJob>,
        words: &mut Vec<u64>,
        pairs: &mut Vec<[u64; 2]>,
        one: &mut Vec<(usize, Option<Arc<Column>>)>,
        visit: &mut impl FnMut(usize, &Arc<Column>) -> Result<()>,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let total_cols: usize = batch.iter().map(|(_, _, t)| t.len()).sum();
        if batch.len() >= 4 && total_cols >= 512 {
            let res: Vec<_> = batch
                .par_iter()
                .map_init(
                    || (Vec::new(), Vec::new()),
                    |(w, p), (key, page, targets)| {
                        let mut out = Vec::new();
                        self.decode_page_batch(*key, page, targets, w, p, &mut out)?;
                        Ok::<_, anyhow::Error>(out)
                    },
                )
                .collect::<Result<_>>()?;
            for cols in res {
                for (k, col) in cols {
                    visit(k, col.as_ref().expect("validated column"))?;
                }
            }
        } else {
            for (key, page, targets) in batch.iter() {
                self.decode_page_batch(*key, page, targets, words, pairs, one)?;
                for (k, col) in one.drain(..) {
                    visit(k, col.as_ref().expect("validated column"))?;
                }
            }
        }
        batch.clear();
        Ok(())
    }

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
        let (mut words, mut pairs) = (
            std::mem::take(&mut buf.words),
            std::mem::take(&mut buf.pairs),
        );
        let (mut batch, mut one) = (Vec::<DecodeJob>::new(), Vec::new());
        let result = (|| -> Result<()> {
            self.visit_pages(
                seg,
                ids,
                (lo, hi),
                buf,
                stats,
                check,
                true,
                |page, idx, ks, ks_len| {
                    let mut targets = Vec::new();
                    let arr = batch.is_empty().then(|| page.cols.get()).flatten();
                    for_each_matching_col(PageRef::from_cached(page), ids, ks, ks_len, |k, c| {
                        if let Some(arr) = arr {
                            match arr[c].get() {
                                Some(DecodedCol::Plain(col)) => return visit(k, col),
                                Some(DecodedCol::Unsupported) => return Err(Unsupported.into()),
                                None => {}
                            }
                        }
                        if targets.is_empty() {
                            targets.reserve(ks_len.min(page.series_count));
                        }
                        targets.push((k, c));
                        Ok(())
                    })?;
                    if !targets.is_empty() {
                        batch.push(((seg.cache_id, idx.offset), page.clone(), targets));
                        if batch.len() >= PAR_DECODE_BATCH_PAGES {
                            self.flush_decode_batch(
                                &mut batch, &mut words, &mut pairs, &mut one, &mut visit,
                            )?;
                        }
                    }
                    Ok(())
                },
            )?;
            self.flush_decode_batch(&mut batch, &mut words, &mut pairs, &mut one, &mut visit)
        })();
        (buf.words, buf.pairs) = (words, pairs);
        result
    }
}

#[cfg(test)]
impl Blocks {
    pub(in crate::storage) fn decoded_columns_count(&self) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.lock()
                    .map
                    .values()
                    .map(|p| {
                        p.cols
                            .get()
                            .map_or(0, |a| a.iter().filter(|x| x.get().is_some()).count())
                    })
                    .sum::<usize>()
            })
            .sum()
    }
}

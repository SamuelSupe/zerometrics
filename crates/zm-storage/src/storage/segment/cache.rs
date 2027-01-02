//! Unified query-independent page cache over checksummed immutable pages.
//! Caches decompressed bytes + `MiniHeader` with lazy per-series `Arc<Column>`
//! decoding, 1 shard lock/page on cold decode, zero-alloc warm fast-path, and Rayon batching.
use super::{
    Buffers, COALESCE_GAP, COALESCE_MAX, HitKsIter, Index, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD,
    PagePlanBuf, PageRef, Segment, URING_SPAN_MAX, URING_WAVE_MAX_BYTES, URING_WAVE_MAX_SPANS,
    codec, ensure_buf_len, for_each_matching_col, mark_present_raw_page, row, run_uring_waves,
    validate_raw_page,
};
use crate::{
    model::Point,
    storage::{
        Stats,
        codec::{
            DetailedColumn,
            miniblock::{MiniCursor, MiniHeader, MiniPageView},
        },
        floats::{Column, Unsupported},
    },
};
use anyhow::Result;
use hashbrown::HashMap;
use parking_lot::{Condvar, Mutex};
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

/// Size the isolated leaf-only page-decompression pool from the global Rayon thread count:
/// - `<= 1`: `0` (no pool; decode inline)
/// - `2..=8`: `rayon_threads` (zero regression on 2..8-core hosts)
/// - `> 8`: `(rayon_threads / 2).clamp(8, 32)` (scales smoothly on 16..64+ core servers while
///   capping leaf-pool threads at 32 so huge hosts don't spawn excessive extra threads).
#[inline]
fn decode_pool_threads(rayon_threads: usize) -> usize {
    if rayon_threads <= 1 {
        0
    } else if rayon_threads <= 8 {
        rayon_threads
    } else {
        (rayon_threads / 2).clamp(8, 32)
    }
}

/// Isolated pure-CPU leaf thread pool for cold page decompression on non-Rayon callers.
///
/// Tasks submitted here NEVER touch `Blocks` shard locks, `InflightSlot::wait()`, or the
/// global Rayon pool. This preserves multi-core cold decompression speedup for single-thread
/// callers while making pool-starvation deadlocks impossible even if all global Rayon workers
/// are blocked in `InflightSlot::wait()` waiting on this caller's `LeaderGuard`s.
fn decode_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let n = decode_pool_threads(rayon::current_num_threads());
        if n == 0 {
            return None;
        }
        rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .thread_name(|i| format!("zm-page-dec-{i}"))
            .build()
            .ok()
    })
    .as_ref()
}

pub(in crate::storage) fn next_id() -> u64 {
    static ID: AtomicU64 = AtomicU64::new(1);
    ID.fetch_add(1, Relaxed)
}

pub(in crate::storage) enum DecodedCol {
    Plain(Arc<Column>),
    Detailed(Arc<DetailedColumn>),
    Unsupported,
}

enum InflightState {
    Pending,
    Ready(Arc<CachedPage>),
    Aborted,
}

struct InflightSlot {
    state: Mutex<InflightState>,
    cv: Condvar,
}
impl InflightSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(InflightState::Pending),
            cv: Condvar::new(),
        }
    }
    fn resolve(&self, page: Arc<CachedPage>) {
        let mut g = self.state.lock();
        *g = InflightState::Ready(page);
        self.cv.notify_all();
    }
    fn abort(&self) {
        let mut g = self.state.lock();
        if matches!(*g, InflightState::Pending) {
            *g = InflightState::Aborted;
            self.cv.notify_all();
        }
    }
    fn wait(&self) -> Option<Arc<CachedPage>> {
        let mut g = self.state.lock();
        while matches!(*g, InflightState::Pending) {
            self.cv.wait(&mut g);
        }
        match &*g {
            InflightState::Ready(p) => Some(p.clone()),
            InflightState::Aborted | InflightState::Pending => None,
        }
    }
}

struct LeaderGuard<'a> {
    blocks: &'a Blocks,
    key: Key,
    slot: Arc<InflightSlot>,
    done: bool,
}
impl LeaderGuard<'_> {
    fn complete(mut self, page: Arc<CachedPage>) -> Arc<CachedPage> {
        self.done = true;
        let out = self.blocks.finish_inflight(self.key, &self.slot, page);
        self.slot.resolve(out.clone());
        out
    }
}
impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.blocks.abort_inflight(self.key, &self.slot);
            self.slot.abort();
        }
    }
}

enum ProbeResult<'a> {
    Hit(Arc<CachedPage>),
    Wait(Arc<InflightSlot>),
    Leader(Option<LeaderGuard<'a>>),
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
    pub(in crate::storage) fn decoded_col(&self, col_idx: usize) -> Option<&DecodedCol> {
        self.cols.get().and_then(|a| a[col_idx].get())
    }
    pub(in crate::storage) fn probe_col_ts_sorted(
        &self,
        col_idx: usize,
        mini_cur: &mut MiniCursor,
        targets: &[i64],
        out: &mut Vec<Point>,
    ) -> Result<()> {
        if let Some(decoded) = self.decoded_col(col_idx) {
            match decoded {
                DecodedCol::Plain(c) => {
                    for &t in targets {
                        if let Some(pt) = c.get_point(t) {
                            out.push(pt);
                        }
                    }
                    return Ok(());
                }
                DecodedCol::Detailed(dc) => {
                    dc.probe_ts_sorted(&self.raw, targets, out);
                    return Ok(());
                }
                DecodedCol::Unsupported => {}
            }
        }
        match self.kind {
            PAGE_KIND_STANDARD => {
                codec::probe_ts_sorted(row(&self.raw, self.series_count, col_idx)?, targets, out)
            }
            PAGE_KIND_MINIBLOCK => self
                .mini_view()
                .expect("validated MiniHeader")
                .probe_ts_sorted(col_idx, Some(mini_cur), targets, out),
            k => anyhow::bail!("unknown page kind {k}"),
        }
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
    seg_counts: HashMap<u64, usize>,
    inflight: HashMap<Key, Arc<InflightSlot>>,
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
            if let Some(c) = self.seg_counts.get_mut(&front.0) {
                *c -= 1;
                if *c == 0 {
                    self.seg_counts.remove(&front.0);
                }
            }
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
        *self.seg_counts.entry(key.0).or_insert(0) += 1;
        self.map.insert(key, page.clone());
        page
    }
    fn evict_segment(&mut self, cache_id: u64, retired: &mut Vec<Arc<CachedPage>>) {
        if self.seg_counts.remove(&cache_id).is_none() {
            return;
        }
        for (_, page) in self.map.extract_if(|k, _| k.0 == cache_id) {
            self.bytes -= page.total_bytes();
            retired.push(page);
        }
        self.order.retain(|k| k.0 != cache_id);
    }
}

pub(in crate::storage) struct Blocks {
    shards: Box<[Mutex<Shard>]>,
    shard_mask: usize,
    capacity: usize,
}

enum WaveItem<'a> {
    Hit(Arc<CachedPage>),
    Resolved(Arc<CachedPage>),
    Wait(Arc<InflightSlot>),
    Leader {
        read_idx: usize,
        in_span_off: usize,
        guard: Option<LeaderGuard<'a>>,
    },
}
#[derive(Default)]
struct ColdWave<'a> {
    start_plan_idx: usize,
    end_plan_idx: usize,
    items: Vec<WaveItem<'a>>,
    read_plans: Vec<zm_core::io_uring::OwnedReadPlan>,
    miss_count: usize,
}
impl ColdWave<'_> {
    #[inline]
    fn has_waits(&self) -> bool {
        self.items.iter().any(|it| matches!(it, WaveItem::Wait(_)))
    }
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
    #[inline]
    pub(in crate::storage) fn is_enabled(&self) -> bool {
        self.capacity > 0
    }
    pub(in crate::storage) fn bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lock().bytes).sum()
    }
    pub(in crate::storage) fn evict_segment(&self, cache_id: u64) {
        if self.capacity == 0 {
            return;
        }
        let mut retired = Vec::new();
        for shard in &self.shards {
            shard.lock().evict_segment(cache_id, &mut retired);
        }
        drop(retired);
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
    fn claim_or_get(&self, key: Key) -> ProbeResult<'_> {
        if self.capacity == 0 {
            return ProbeResult::Leader(None);
        }
        let mut shard = self.shard_for(key).lock();
        if let Some(page) = shard.map.get(&key) {
            return ProbeResult::Hit(page.clone());
        }
        if let Some(slot) = shard.inflight.get(&key) {
            return ProbeResult::Wait(slot.clone());
        }
        let slot = Arc::new(InflightSlot::new());
        shard.inflight.insert(key, slot.clone());
        ProbeResult::Leader(Some(LeaderGuard {
            blocks: self,
            key,
            slot,
            done: false,
        }))
    }
    fn finish_inflight(
        &self,
        key: Key,
        slot: &Arc<InflightSlot>,
        page: Arc<CachedPage>,
    ) -> Arc<CachedPage> {
        let mut retired = Vec::new();
        let out = {
            let mut shard = self.shard_for(key).lock();
            if shard
                .inflight
                .get(&key)
                .is_some_and(|s| Arc::ptr_eq(s, slot))
            {
                shard.inflight.remove(&key);
            }
            if self.capacity > 0 && page.total_bytes() <= self.capacity {
                shard.insert(key, page, self.capacity, &mut retired)
            } else {
                page
            }
        };
        drop(retired);
        out
    }
    fn abort_inflight(&self, key: Key, slot: &Arc<InflightSlot>) {
        let mut shard = self.shard_for(key).lock();
        if shard
            .inflight
            .get(&key)
            .is_some_and(|s| Arc::ptr_eq(s, slot))
        {
            shard.inflight.remove(&key);
        }
    }
    fn load_single_local_page(
        &self,
        seg: &Segment,
        idx: &Index,
        stats: &Stats,
    ) -> Result<Arc<CachedPage>> {
        let key = (seg.cache_id, idx.offset);
        loop {
            match self.claim_or_get(key) {
                ProbeResult::Hit(p) => {
                    stats.query_block_hits.fetch_add(1, Relaxed);
                    return Ok(p);
                }
                ProbeResult::Wait(slot) => {
                    if let Some(p) = slot.wait() {
                        stats.query_block_hits.fetch_add(1, Relaxed);
                        return Ok(p);
                    }
                }
                ProbeResult::Leader(guard) => {
                    let mut packed = vec![0u8; idx.packed as usize];
                    seg.read_local_range(idx.offset, &mut packed)?;
                    let raw = seg.decompress_owned(idx, &packed)?;
                    let page = Arc::new(CachedPage::new(raw, idx.kind)?);
                    let cached = match guard {
                        Some(g) => g.complete(page),
                        None => page,
                    };
                    stats.query_block_misses.fetch_add(1, Relaxed);
                    return Ok(cached);
                }
            }
        }
    }

    pub(in crate::storage) fn cache_detailed_cols(
        &self,
        key: Key,
        page: &Arc<CachedPage>,
        cols: Vec<(usize, Arc<DetailedColumn>)>,
    ) {
        if self.capacity == 0 || cols.is_empty() {
            return;
        }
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
                    let arr = page
                        .cols
                        .get_or_init(|| (0..page.series_count).map(|_| OnceLock::new()).collect());
                    let mut charged = arr_bytes;
                    shard.bytes += arr_bytes;
                    for (col_idx, dc) in cols {
                        if arr[col_idx].get().is_some() {
                            continue;
                        }
                        let cb = dc.bytes();
                        if page.total_bytes() + charged + cb <= self.capacity
                            && shard.evict_until(Some(key), cb, self.capacity, &mut retired)
                            && arr[col_idx].set(DecodedCol::Detailed(dc)).is_ok()
                        {
                            charged += cb;
                            shard.bytes += cb;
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
                Some(DecodedCol::Detailed(_) | DecodedCol::Unsupported) => {
                    return Err(Unsupported.into());
                }
                None => {
                    misses.push((out.len(), col_idx, true));
                    out.push((k, None));
                }
            }
        }
        if misses.is_empty() {
            return Ok(());
        }
        let (mini_view, mut mini_cur) = (page.mini_view(), MiniCursor::default());
        for (slot, col_idx, is_plain) in &mut misses {
            out[*slot].1 = match page.kind {
                PAGE_KIND_STANDARD => {
                    let data = row(&page.raw, page.series_count, *col_idx)?;
                    if !codec::plain(data) {
                        *is_plain = false;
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
                        .decode_all_pairs_cursor(*col_idx, &mut mini_cur, pairs)?;
                    Column::new(pairs).map(Arc::new)
                }
                k => anyhow::bail!("unknown page kind {k}"),
            };
        }
        if self.capacity > 0 && misses.iter().any(|&(_, _, is_plain)| is_plain) {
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
                        for &(slot, col_idx, is_plain) in &misses {
                            if !is_plain || arr[col_idx].get().is_some() {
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
        if misses.iter().any(|&(slot, _, _)| out[slot].1.is_none()) {
            return Err(Unsupported.into());
        }
        Ok(())
    }

    fn plan_cold_wave<'a>(
        &'a self,
        seg: &Segment,
        plan: &PagePlanBuf,
        start_idx: usize,
        mut first_guard: Option<Option<LeaderGuard<'a>>>,
        (span_max, max_spans, wave_max_bytes): (u64, usize, u64),
    ) -> Option<ColdWave<'a>> {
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
            if active.is_none()
                && !wave.read_plans.is_empty()
                && wave_bytes + page_len > wave_max_bytes
            {
                break;
            }
            let probe = if j == start_idx
                && let Some(g) = first_guard.take()
            {
                ProbeResult::Leader(g)
            } else {
                self.claim_or_get((seg.cache_id, idx_j.offset))
            };
            let guard = match probe {
                ProbeResult::Hit(page) => {
                    if hits_in_row >= MAX_SKIP_HITS_IN_WAVE {
                        break;
                    }
                    hits_in_row += 1;
                    wave.items.push(WaveItem::Hit(page));
                    j += 1;
                    continue;
                }
                ProbeResult::Wait(slot) => {
                    if hits_in_row >= MAX_SKIP_HITS_IN_WAVE {
                        break;
                    }
                    hits_in_row += 1;
                    wave.items.push(WaveItem::Wait(slot));
                    j += 1;
                    continue;
                }
                ProbeResult::Leader(g) => g,
            };
            hits_in_row = 0;
            if let Some((read_idx, s, ref mut e)) = active {
                *e = idx_j.offset + page_len;
                wave.items.push(WaveItem::Leader {
                    read_idx,
                    in_span_off: (idx_j.offset - s) as usize,
                    guard,
                });
            } else {
                let read_idx = wave.read_plans.len();
                active = Some((read_idx, idx_j.offset, idx_j.offset + page_len));
                wave.items.push(WaveItem::Leader {
                    read_idx,
                    in_span_off: 0,
                    guard,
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
    fn process_wave<'a, 's>(
        &self,
        seg: &Segment,
        plan: &PagePlanBuf,
        wave: &mut ColdWave<'a>,
        span_bytes: impl Fn(usize) -> &'s [u8] + Sync,
        stats: &Stats,
        allow_parallel: bool,
        has_next_wave: bool,
        on_page: &mut impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize, bool) -> Result<()>,
    ) -> Result<()> {
        debug_assert!(
            !has_next_wave || !wave.has_waits(),
            "Wave K+1 LeaderGuards must never be pre-claimed while Wave K has Wait items"
        );
        let decode_miss =
            |(off_idx, read_idx, in_off): (usize, usize, usize)| -> Result<Arc<CachedPage>> {
                let idx_m = &seg.pages[plan.pages[wave.start_plan_idx + off_idx].page_idx];
                let packed = &span_bytes(read_idx)[in_off..in_off + idx_m.packed as usize];
                Ok(Arc::new(CachedPage::new(
                    seg.decompress_owned(idx_m, packed)?,
                    idx_m.kind,
                )?))
            };
        let jobs: Vec<_> = wave
            .items
            .iter()
            .enumerate()
            .filter_map(|(o, it)| match *it {
                WaveItem::Leader {
                    read_idx,
                    in_span_off,
                    ..
                } => Some((o, read_idx, in_span_off)),
                WaveItem::Hit(_) | WaveItem::Resolved(_) | WaveItem::Wait(_) => None,
            })
            .collect();
        // Step 1 (wait-free w.r.t. InflightSlot and global Rayon): decode all Leader pages
        // sequentially when already on a Rayon worker, or via the isolated leaf-only
        // `decode_pool()` for external callers. Never touch the global Rayon pool while
        // any `LeaderGuard` is live!
        let use_par_decode = allow_parallel
            && rayon::current_thread_index().is_none()
            && wave.miss_count >= if seg.is_zstd() { 4 } else { 8 };
        let decoded: Vec<Arc<CachedPage>> = if use_par_decode && let Some(pool) = decode_pool() {
            pool.install(|| {
                jobs.into_par_iter()
                    .map(decode_miss)
                    .collect::<Result<Vec<_>>>()
            })?
        } else {
            jobs.into_iter()
                .map(decode_miss)
                .collect::<Result<Vec<_>>>()?
        };
        // Publish ALL leader pages and wake peers BEFORE waiting on any Wait item or invoking `on_page`.
        let mut dec_it = decoded.into_iter();
        for item in &mut wave.items {
            if let WaveItem::Leader { guard, .. } = item {
                let p = dec_it.next().expect("decoded miss count");
                let cached = match guard.take() {
                    Some(g) => g.complete(p),
                    None => p,
                };
                stats.query_block_misses.fetch_add(1, Relaxed);
                *item = WaveItem::Resolved(cached);
            }
        }
        // Step 2: every `LeaderGuard` in `wave` has been published and dropped.
        // Permit downstream global-Rayon work (e.g. `flush_decode_batch`) ONLY when
        // no Wave K+1 `LeaderGuard`s are held (`!has_next_wave`) and not on a Rayon worker.
        let cb_allow_parallel =
            allow_parallel && !has_next_wave && rayon::current_thread_index().is_none();
        for (off_idx, item) in wave.items.iter().enumerate() {
            let hit_m = &plan.pages[wave.start_plan_idx + off_idx];
            let idx_m = &seg.pages[hit_m.page_idx];
            let page = match item {
                WaveItem::Hit(hit) => {
                    stats.query_block_hits.fetch_add(1, Relaxed);
                    hit.clone()
                }
                WaveItem::Resolved(page) => page.clone(),
                WaveItem::Wait(slot) => match slot.wait() {
                    Some(p) => {
                        stats.query_block_hits.fetch_add(1, Relaxed);
                        p
                    }
                    None => self.load_single_local_page(seg, idx_m, stats)?,
                },
                WaveItem::Leader { .. } => unreachable!("all leaders published above"),
            };
            on_page(
                &page,
                idx_m,
                plan.iter_ks(hit_m),
                plan.ks_len(hit_m),
                cb_allow_parallel,
            )?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::storage) fn visit_pages(
        &self,
        seg: &Segment,
        ids: &[u32],
        range: (i64, i64),
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        allow_parallel: bool,
        mut on_page: impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize) -> Result<()>,
    ) -> Result<()> {
        self.visit_pages_inner(
            seg,
            ids,
            range,
            buf,
            stats,
            check,
            allow_parallel,
            |page, idx, ks, ks_len, _| on_page(page, idx, ks, ks_len),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_pages_inner(
        &self,
        seg: &Segment,
        ids: &[u32],
        (lo, hi): (i64, i64),
        buf: &mut Buffers,
        stats: &Stats,
        check: &impl Fn() -> Result<()>,
        allow_parallel: bool,
        mut on_page: impl FnMut(&Arc<CachedPage>, &Index, HitKsIter<'_>, usize, bool) -> Result<()>,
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
            let direct_allow_parallel = allow_parallel && rayon::current_thread_index().is_none();
            let (mut prefetched, mut i) = (0usize, 0usize);
            while i < total {
                check()?;
                let hit_i = &plan.pages[i];
                let idx_i = &seg.pages[hit_i.page_idx];
                let key_i = (seg.cache_id, idx_i.offset);
                let guard_i = match self.claim_or_get(key_i) {
                    ProbeResult::Hit(page) => {
                        stats.query_block_hits.fetch_add(1, Relaxed);
                        on_page(
                            &page,
                            idx_i,
                            plan.iter_ks(hit_i),
                            plan.ks_len(hit_i),
                            direct_allow_parallel,
                        )?;
                        i += 1;
                        continue;
                    }
                    ProbeResult::Wait(slot) => {
                        if let Some(page) = slot.wait() {
                            stats.query_block_hits.fetch_add(1, Relaxed);
                            on_page(
                                &page,
                                idx_i,
                                plan.iter_ks(hit_i),
                                plan.ks_len(hit_i),
                                direct_allow_parallel,
                            )?;
                            i += 1;
                        }
                        continue;
                    }
                    ProbeResult::Leader(g) => g,
                };
                let Some(file) = local_file else {
                    seg.read_remote_packed(
                        hit_i.page_idx,
                        idx_i,
                        buf.budget.as_deref(),
                        &mut buf.packed,
                    )?;
                    let raw = seg.decompress_owned(idx_i, &buf.packed[..idx_i.packed as usize])?;
                    let page = Arc::new(CachedPage::new(raw, idx_i.kind)?);
                    let page = match guard_i {
                        Some(g) => g.complete(page),
                        None => page,
                    };
                    stats.query_block_misses.fetch_add(1, Relaxed);
                    on_page(
                        &page,
                        idx_i,
                        plan.iter_ks(hit_i),
                        plan.ks_len(hit_i),
                        direct_allow_parallel,
                    )?;
                    i += 1;
                    continue;
                };
                let limits = if uring_active {
                    (URING_SPAN_MAX, URING_WAVE_MAX_SPANS, URING_SPAN_MAX)
                } else {
                    (COALESCE_MAX, 1, COALESCE_MAX)
                };
                let mut wave = self
                    .plan_cold_wave(seg, &plan, i, Some(guard_i), limits)
                    .expect("miss planned");
                if uring_active
                    && (wave.read_plans.len() >= 2
                        || (wave.end_plan_idx < total && !wave.has_waits()))
                {
                    let last = run_uring_waves(
                        file,
                        (&mut buf.io_buf, &mut buf.io_buf_next),
                        wave,
                        |w| &w.read_plans,
                        |w| {
                            // Never pre-claim Wave K+1 LeaderGuards while Wave K has Wait items:
                            // doing so would hold Wave K+1 guards across `slot.wait()` (AB-BA deadlock).
                            if w.has_waits() {
                                return None;
                            }
                            self.plan_cold_wave(
                                seg,
                                &plan,
                                w.end_plan_idx,
                                None,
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
                        |w, c, has_next| {
                            self.process_wave(
                                seg,
                                &plan,
                                w,
                                |si| c.slice(si),
                                stats,
                                allow_parallel,
                                has_next,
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
                    &mut wave,
                    |_| dst,
                    stats,
                    allow_parallel,
                    false,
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
        allow_parallel: bool,
        visit: &mut impl FnMut(usize, &Arc<Column>) -> Result<()>,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let total_cols: usize = batch.iter().map(|(_, _, t)| t.len()).sum();
        if allow_parallel
            && rayon::current_thread_index().is_none()
            && batch.len() >= 4
            && total_cols >= 512
        {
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
            self.visit_pages_inner(
                seg,
                ids,
                (lo, hi),
                buf,
                stats,
                check,
                true,
                |page, idx, ks, ks_len, cb_allow_parallel| {
                    let mut targets = Vec::new();
                    let arr = batch.is_empty().then(|| page.cols.get()).flatten();
                    for_each_matching_col(PageRef::from_cached(page), ids, ks, ks_len, |k, c| {
                        if let Some(arr) = arr {
                            match arr[c].get() {
                                Some(DecodedCol::Plain(col)) => return visit(k, col),
                                Some(DecodedCol::Detailed(_) | DecodedCol::Unsupported) => {
                                    return Err(Unsupported.into());
                                }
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
                                &mut batch,
                                &mut words,
                                &mut pairs,
                                &mut one,
                                cb_allow_parallel,
                                &mut visit,
                            )?;
                        }
                    }
                    Ok(())
                },
            )?;
            self.flush_decode_batch(
                &mut batch,
                &mut words,
                &mut pairs,
                &mut one,
                rayon::current_thread_index().is_none(),
                &mut visit,
            )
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

#[cfg(test)]
mod tests {
    use super::decode_pool_threads;

    #[test]
    fn decode_pool_threads_scales_and_caps_cleanly() {
        let cases = [
            (0usize, 0usize),
            (1, 0),
            (2, 2),
            (4, 4),
            (8, 8),
            (9, 8),
            (12, 8),
            (16, 8),
            (24, 12),
            (32, 16),
            (64, 32),
            (128, 32),
        ];
        for (rayon_threads, expected) in cases {
            assert_eq!(
                decode_pool_threads(rayon_threads),
                expected,
                "rayon_threads={rayon_threads}"
            );
        }
        let mut prev = 0;
        for n in 0..=256 {
            let t = decode_pool_threads(n);
            assert!(t >= prev, "non-monotonic at n={n}: {t} < {prev}");
            assert!(t <= 32, "exceeded cap at n={n}: {t}");
            prev = t;
        }
    }
}

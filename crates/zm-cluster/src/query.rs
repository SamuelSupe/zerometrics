//! Pure-Rust Prometheus 3.17.0 compatible query engine adapter.
//! Zero CGO, zero Go runtime, zero intermediate matcher JSON roundtrips.
use crate::{
    catalog::Matcher,
    model::Point,
    storage::{Selected, Snapshot},
};
use anyhow::{Result, ensure};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use zm_promql::{
    CompiledSelector, CounterResetHint, EvalParams as Parameters, FPoint, FloatHistogram, HPoint,
    Labels, Matcher as PromMatcher, Queryable, SelectedSeries,
};

mod batch;
pub(crate) use batch::check_window_sample_budget;
pub use batch::{WindowCache, combine_partial, plan_partial_fold_eligible, window_bounds};
mod cache;
pub mod distributed;
mod morsel;
pub mod remote;
#[cfg(test)]
mod rollup_tests;
pub use cache::RangeCache;

#[derive(Default)]
pub struct Profile {
    pub selected_bytes: AtomicUsize,
    pub selected_series: AtomicUsize,
    pub selectors: AtomicUsize,
    pub cache_hit: AtomicBool,
}

#[derive(Clone)]
pub struct Query {
    pub profile: Arc<Profile>,
    pub expr: String,
    pub(crate) params: Parameters,
    stats: String,
    pub timeout: Duration,
}

impl Query {
    pub fn extent(&self) -> (u64, u64) {
        let span = self.params.end_ms.abs_diff(self.params.start_ms);
        let points = if self.params.step_ns > 0 {
            (1u128 + u128::from(span) * 1_000_000 / (self.params.step_ns as u128))
                .min(u128::from(u64::MAX)) as u64
        } else {
            1
        };
        (span, points)
    }

    pub fn instant(expr: &str, time: i64) -> Self {
        Self {
            profile: Default::default(),
            expr: expr.to_owned(),
            params: Parameters {
                start_ms: time,
                end_ms: time,
                use_start: -1,
                ..Default::default()
            },
            timeout: Duration::from_secs(120),
            stats: String::new(),
        }
    }

    pub fn from_http(
        expr: &str,
        options: &std::collections::BTreeMap<&str, &str>,
        range: bool,
        now: i64,
        stats: &str,
    ) -> Result<Self> {
        let params = Parameters::parse_http(options, range, now)?;
        ensure!(params.timeout_ns > 0, "invalid query parameters");
        let timeout = Duration::from_nanos(params.timeout_ns as u64);
        Ok(Self {
            profile: Default::default(),
            expr: expr.to_owned(),
            params,
            timeout,
            stats: stats.into(),
        })
    }
}

enum Source {
    Local(Snapshot),
    Cluster(Box<crate::cluster::select::Reader>),
}

impl Source {
    fn config(&self) -> &crate::config::Config {
        match self {
            Self::Local(s) => s.config(),
            Self::Cluster(r) => &r.gateway.config,
        }
    }
    fn query_stats(&self) -> &crate::storage::Stats {
        match self {
            Self::Local(s) => s.query_stats(),
            Self::Cluster(r) => &r.gateway.stats,
        }
    }
}

struct Context {
    profile: Arc<Profile>,
    snapshot: Source,
    local_catalog: Option<morsel::LocalCatalogView>,
    until: Instant,
    cancelled: Arc<AtomicBool>,
    selections: AtomicUsize,
    bytes: AtomicUsize,
    plain_series: AtomicUsize,
    read_through: AtomicI64,
}

impl Drop for Context {
    fn drop(&mut self) {
        if let Source::Local(s) = &self.snapshot {
            s.query_stats().active_batch.fetch_sub(1, Relaxed);
        }
    }
}

impl Context {
    fn new(
        snapshot: Source,
        until: Instant,
        cancelled: Arc<AtomicBool>,
        profile: Arc<Profile>,
    ) -> Self {
        let local_catalog = match &snapshot {
            Source::Local(s) => {
                s.query_stats().active_batch.fetch_add(1, Relaxed);
                Some(morsel::LocalCatalogView::new(s.clone()))
            }
            Source::Cluster(_) => None,
        };
        Self {
            profile,
            snapshot,
            local_catalog,
            until,
            cancelled,
            selections: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            plain_series: AtomicUsize::new(0),
            read_through: AtomicI64::new(i64::MIN),
        }
    }

    fn check_result(&self) -> Result<()> {
        match &self.snapshot {
            Source::Local(s) => s.cold.result(),
            Source::Cluster(reader) => reader.check(),
        }
    }

    fn check(&self) -> Result<()> {
        ensure!(!self.cancelled.load(Relaxed), "query canceled");
        ensure!(Instant::now() < self.until, "query timed out");
        Ok(())
    }

    fn select_series(
        &self,
        lo: i64,
        hi: i64,
        selector: &CompiledSelector,
    ) -> Result<Vec<SelectedSeries>> {
        self.check()?;
        self.selections.fetch_add(1, Relaxed);
        self.profile.selectors.fetch_add(1, Relaxed);
        #[cfg(feature = "fault-injection")]
        if matches!(self.snapshot, Source::Local(_))
            && let Some(path) = std::env::var_os("ZM_TEST_QUERY_GATE")
        {
            let gate = std::path::Path::new(&path);
            if gate.exists() {
                std::fs::write(gate.with_extension("started"), [])?;
                while gate.exists() {
                    self.check()?;
                    std::thread::sleep(Duration::from_millis(2));
                }
                self.check()?;
            }
        }
        self.read_through.fetch_max(hi, Relaxed);
        let snapshot = match &self.snapshot {
            Source::Local(s) => s,
            Source::Cluster(reader) => {
                let remaining = (reader.gateway.config.query_memory_mib << 20)
                    .saturating_sub(self.bytes.load(Relaxed));
                let req = serde_json::to_vec(&selector.matchers)?;
                let (data, charge) = distributed::select(reader, &req, lo, hi, remaining)?;
                let body = data
                    .get(1..)
                    .ok_or_else(|| anyhow::anyhow!("empty distributed selection"))?;
                let series = decode_bridge_series(body)?;
                self.profile
                    .selected_series
                    .fetch_add(series.len(), Relaxed);
                self.profile.selected_bytes.fetch_add(charge, Relaxed);
                let before = self.bytes.fetch_add(charge, Relaxed);
                ensure!(
                    before + charge <= reader.gateway.config.query_memory_mib << 20,
                    crate::storage::SelectionLimit::Memory
                );
                return Ok(series);
            }
        };

        let matchers: Vec<Matcher> = selector
            .matchers
            .iter()
            .map(|m| Matcher {
                name: m.name.clone(),
                op: m.op,
                value: m.value.clone(),
            })
            .collect();
        let config = snapshot.config();
        let ids = snapshot.try_matching(
            &matchers,
            config.query_max_series,
            |i, v| selector.matches(i, v),
            || self.check(),
        )?;
        let budget =
            (config.query_memory_mib * 1024 * 1024).saturating_sub(self.bytes.load(Relaxed));
        let mut charged = 5usize;
        let mut out = Vec::with_capacity(ids.len().min(1024));
        let mut plain = true;

        for batch in ids.chunks(1024) {
            self.check()?;
            let rows =
                snapshot.query_rows(batch, lo, hi, budget.saturating_sub(charged), || {
                    self.check()
                })?;
            let hist_ids: Vec<_> = batch
                .iter()
                .zip(&rows)
                .filter_map(|(&id, row)| row.histogram().then_some(id))
                .collect();
            let mut previous = snapshot.histogram_previous(&hist_ids, lo)?.into_iter();
            let keys = snapshot.keys(batch);
            for (key, row) in keys.iter().zip(rows) {
                let prior = if row.histogram() {
                    previous.next().flatten()
                } else {
                    None
                };
                match row {
                    Selected::Plain(points) if !points.is_empty() => {
                        charged += 12 + key.len() + points.len() * 16;
                        ensure!(charged <= budget, "query selection exceeds memory limit");
                        let metric = Labels::from_canonical_key(key)?;
                        let floats = points
                            .into_iter()
                            .map(|[ts, bits]| FPoint {
                                ts: ts as i64,
                                val: f64::from_bits(bits),
                                st: 0,
                            })
                            .collect();
                        out.push(SelectedSeries {
                            metric,
                            floats,
                            histograms: Vec::new(),
                        });
                    }
                    Selected::Detailed(points) if !points.is_empty() => {
                        plain = false;
                        charged += 12
                            + key.len()
                            + points.iter().map(|p| 16 + p.detail.len()).sum::<usize>();
                        ensure!(charged <= budget, "query selection exceeds memory limit");
                        let metric = Labels::from_canonical_key(key)?;
                        out.push(detailed_to_series(metric, &points, prior.as_ref())?);
                    }
                    _ => continue,
                }
            }
        }
        let extra = snapshot.derived(
            &matchers,
            lo,
            hi,
            budget.saturating_sub(charged),
            |i, v| selector.matches(i, v),
            || self.check(),
        )?;
        ensure!(
            out.len() + extra.len() <= config.query_max_series,
            "query exceeds series limit"
        );
        if plain && extra.is_empty() {
            self.plain_series.store(out.len(), Relaxed);
        }
        for (key, points) in extra {
            charged += 12 + key.len() + points.iter().map(|p| 16 + p.detail.len()).sum::<usize>();
            let metric = Labels::from_canonical_key(&key)?;
            out.push(detailed_to_series(metric, &points, None)?);
        }
        self.profile.selected_series.fetch_add(out.len(), Relaxed);
        self.profile.selected_bytes.fetch_add(charged, Relaxed);
        ensure!(
            self.bytes.fetch_add(charged, Relaxed) + charged
                <= config.query_memory_mib * 1024 * 1024,
            "query selection exceeds memory limit"
        );
        Ok(out)
    }
}

impl Queryable for Context {
    fn select(
        &self,
        lo_ms: i64,
        hi_ms: i64,
        selector: &CompiledSelector,
    ) -> Result<Vec<SelectedSeries>> {
        self.select_series(lo_ms, hi_ms, selector)
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Relaxed)
    }

    fn open_morsel_source(
        &self,
        selector: &CompiledSelector,
        _lo_ms: i64,
        hi_ms: i64,
    ) -> Option<Result<Box<dyn zm_promql::MorselSource + '_>>> {
        let Source::Local(snapshot) = &self.snapshot else {
            return None;
        };
        let catalog = self.local_catalog.as_ref()?;
        Some(
            morsel::LocalMorselSource::open(self, snapshot, catalog, selector, hi_ms)
                .map(|src| Box::new(src) as Box<dyn zm_promql::MorselSource + '_>),
        )
    }

    fn catalog_view(&self) -> Option<&dyn zm_promql::CatalogView> {
        self.local_catalog
            .as_ref()
            .map(|c| c as &dyn zm_promql::CatalogView)
    }

    fn record_columnar_scan(
        &self,
        series_count: usize,
        read_through_ms: i64,
        used_spans: bool,
        fell_back: bool,
    ) {
        self.selections.fetch_add(1, Relaxed);
        self.profile.selectors.fetch_add(1, Relaxed);
        self.profile
            .selected_series
            .fetch_add(series_count, Relaxed);
        self.read_through.fetch_max(read_through_ms, Relaxed);
        let batch_enabled = self.snapshot.config().batch_queries;
        if used_spans && batch_enabled {
            self.plain_series.fetch_add(series_count, Relaxed);
            self.snapshot
                .query_stats()
                .batch_queries
                .fetch_add(1, Relaxed);
        } else if !fell_back {
            self.plain_series.fetch_add(series_count, Relaxed);
        }
        if fell_back && batch_enabled {
            self.snapshot
                .query_stats()
                .batch_fallbacks
                .fetch_add(1, Relaxed);
        }
    }

    fn active_concurrency(&self) -> usize {
        self.snapshot
            .query_stats()
            .active_batch
            .load(Relaxed)
            .max(1)
    }

    fn try_cluster_window_json(
        &self,
        plan: &zm_promql::BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<Vec<u8>>> {
        self.try_cluster_window_json(plan, selector)
    }

    fn try_cluster_window(
        &self,
        plan: &zm_promql::BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<zm_promql::BatchMatrix>> {
        self.try_cluster_window(plan, selector)
    }
}

fn detailed_to_series(
    metric: Labels,
    points: &[Point],
    prior: Option<&Point>,
) -> Result<SelectedSeries> {
    let mut floats = Vec::new();
    let mut histograms = Vec::new();
    let mut prev_hist: Option<(FloatHistogram, bool)> = prior
        .and_then(|p| p.as_ref().histogram())
        .filter(|b| !b.is_empty())
        .map(FloatHistogram::from_proto_bytes)
        .transpose()?;
    let mut last_hist_idx: isize = -1;

    for (idx, p) in points.iter().enumerate() {
        let s = p.as_ref();
        let st = (s.start_ns() / 1_000_000) as i64;
        if let Some(hbytes) = s.histogram()
            && !hbytes.is_empty()
        {
            let (mut h, is_float) = FloatHistogram::from_proto_bytes(hbytes)?;
            let mut reset_from_prior = false;
            // Preserve Prometheus continuous counter non-reset hint semantics.
            if h.counter_reset_hint != CounterResetHint::GaugeType {
                let continuous = idx as isize == last_hist_idx + 1
                    && prev_hist.as_ref().is_some_and(|(ph, pf)| {
                        ph.counter_reset_hint != CounterResetHint::GaugeType
                            && *pf == is_float
                            && !ph.is_stale()
                            && !h.is_stale()
                    });
                let explicit_reset = h.counter_reset_hint == CounterResetHint::CounterReset;
                h.counter_reset_hint = CounterResetHint::Unknown;
                if continuous && let Some((ph, _)) = &prev_hist {
                    if !explicit_reset && !h.detect_reset(ph) {
                        h.counter_reset_hint = CounterResetHint::NotCounterReset;
                    } else {
                        reset_from_prior = true;
                    }
                }
            }
            prev_hist = Some((h.clone(), is_float));
            last_hist_idx = idx as isize;
            histograms.push(HPoint {
                ts: p.ts,
                hist: h,
                st,
                reset_from_prior,
            });
        } else {
            floats.push(FPoint {
                ts: p.ts,
                val: f64::from_bits(p.bits),
                st,
            });
        }
    }
    Ok(SelectedSeries {
        metric,
        floats,
        histograms,
    })
}

/// Decode the compact internal bridge wire format produced by cluster `distributed::select`.
pub(crate) fn decode_bridge_series(mut data: &[u8]) -> Result<Vec<SelectedSeries>> {
    let take_u32 = |d: &mut &[u8]| -> Result<usize> {
        let head = d
            .first_chunk::<4>()
            .ok_or_else(|| anyhow::anyhow!("truncated bridge u32"))?;
        *d = &d[4..];
        Ok(u32::from_le_bytes(*head) as usize)
    };
    fn take_bytes<'a>(d: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
        ensure!(d.len() >= n, "truncated bridge slice");
        let (head, tail) = d.split_at(n);
        *d = tail;
        Ok(head)
    }
    let count = take_u32(&mut data)?;
    // Each series encodes at least klen(4) + n(4) + extra(4) = 12 bytes.
    ensure!(count <= data.len() / 12, "truncated bridge series count");
    let mut rows = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let klen = take_u32(&mut data)?;
        let key = take_bytes(&mut data, klen)?;
        let metric = Labels::from_canonical_key(key)?;
        let n = take_u32(&mut data)?;
        let pts_bytes = n
            .checked_mul(16)
            .ok_or_else(|| anyhow::anyhow!("bridge points length overflow"))?;
        let raw_pts = take_bytes(&mut data, pts_bytes)?;
        let extra = take_u32(&mut data)?;
        if extra == 0 {
            let mut floats = Vec::with_capacity(n);
            for chunk in raw_pts.as_chunks::<16>().0 {
                let ts = i64::from_le_bytes([
                    chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
                ]);
                let bits = u64::from_le_bytes([
                    chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14],
                    chunk[15],
                ]);
                floats.push(FPoint {
                    ts,
                    val: f64::from_bits(bits),
                    st: 0,
                });
            }
            rows.push(SelectedSeries {
                metric,
                floats,
                histograms: Vec::new(),
            });
            continue;
        }
        let prior_len = take_u32(&mut data)?;
        let prior_bytes = take_bytes(&mut data, prior_len)?;
        // Each extra entry encodes at least idx(4) + start(8) + hlen(4) = 16 bytes.
        ensure!(extra <= data.len() / 16, "truncated bridge extra entries");
        let mut prev_hist: Option<(FloatHistogram, bool)> = (!prior_bytes.is_empty())
            .then(|| FloatHistogram::from_proto_bytes(prior_bytes))
            .transpose()?;
        let mut starts = vec![0i64; n];
        let mut hists: Vec<Option<(FloatHistogram, bool)>> = vec![None; n];
        let mut last_idx: isize = -1;
        for _ in 0..extra {
            let idx = take_u32(&mut data)?;
            let start_bytes = take_bytes(&mut data, 8)?;
            let st = i64::from_le_bytes(start_bytes.try_into()?);
            if idx < n {
                starts[idx] = st;
            }
            let hlen = take_u32(&mut data)?;
            let hbytes = take_bytes(&mut data, hlen)?;
            if !hbytes.is_empty() && idx < n {
                let (mut h, is_float) = FloatHistogram::from_proto_bytes(hbytes)?;
                let mut reset_from_prior = false;
                if h.counter_reset_hint != CounterResetHint::GaugeType {
                    let continuous = idx as isize == last_idx + 1
                        && prev_hist.as_ref().is_some_and(|(ph, pf)| {
                            ph.counter_reset_hint != CounterResetHint::GaugeType
                                && *pf == is_float
                                && !ph.is_stale()
                                && !h.is_stale()
                        });
                    let explicit_reset = h.counter_reset_hint == CounterResetHint::CounterReset;
                    h.counter_reset_hint = CounterResetHint::Unknown;
                    if continuous && let Some((ph, _)) = &prev_hist {
                        if !explicit_reset && !h.detect_reset(ph) {
                            h.counter_reset_hint = CounterResetHint::NotCounterReset;
                        } else {
                            reset_from_prior = true;
                        }
                    }
                }
                prev_hist = Some((h.clone(), is_float));
                last_idx = idx as isize;
                hists[idx] = Some((h, reset_from_prior));
            }
        }
        let mut floats = Vec::new();
        let mut histograms = Vec::new();
        for (i, chunk) in raw_pts.as_chunks::<16>().0.iter().enumerate() {
            let ts = i64::from_le_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let bits = u64::from_le_bytes([
                chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14],
                chunk[15],
            ]);
            if let Some((h, reset_from_prior)) = hists[i].take() {
                histograms.push(HPoint {
                    ts,
                    hist: h,
                    st: starts[i],
                    reset_from_prior,
                });
            } else {
                floats.push(FPoint {
                    ts,
                    val: f64::from_bits(bits),
                    st: starts[i],
                });
            }
        }
        rows.push(SelectedSeries {
            metric,
            floats,
            histograms,
        });
    }
    ensure!(data.is_empty(), "trailing data in query result");
    Ok(rows)
}

fn append_key(data: &mut Vec<u8>, key: &[u8]) {
    data.extend_from_slice(&(key.len() as u32).to_le_bytes());
    data.extend_from_slice(key);
}

fn append_pairs(data: &mut Vec<u8>, key: &[u8], pairs: &[[u64; 2]]) {
    data.reserve(12 + key.len() + pairs.len() * 16);
    append_key(data, key);
    pairs_body(data, pairs)
}

pub(crate) fn pairs_body(data: &mut Vec<u8>, pairs: &[[u64; 2]]) {
    data.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
    pair_values(data, pairs);
    data.extend_from_slice(&0u32.to_le_bytes());
}

#[cfg(target_endian = "little")]
fn pair_bytes(pairs: &[[u64; 2]]) -> &[u8] {
    // SAFETY: two contiguous u64s have no padding and are initialized in LE order.
    unsafe { std::slice::from_raw_parts(pairs.as_ptr().cast(), std::mem::size_of_val(pairs)) }
}

fn pair_values(data: &mut Vec<u8>, pairs: &[[u64; 2]]) {
    #[cfg(target_endian = "little")]
    data.extend_from_slice(pair_bytes(pairs));
    #[cfg(target_endian = "big")]
    for word in pairs.as_flattened() {
        data.extend_from_slice(&word.to_le_bytes());
    }
}

pub(crate) fn row_body(data: &mut Vec<u8>, points: &[Point], prior: Option<&Point>) {
    data.extend_from_slice(&(points.len() as u32).to_le_bytes());
    let mut n = 0u32;
    for p in points {
        data.extend_from_slice(&p.ts.to_le_bytes());
        data.extend_from_slice(&p.bits.to_le_bytes());
        n += u32::from(!p.detail.is_empty());
    }
    data.extend_from_slice(&n.to_le_bytes());
    if n > 0 {
        let before = prior
            .and_then(|p| p.as_ref().histogram())
            .unwrap_or_default();
        data.extend_from_slice(&(before.len() as u32).to_le_bytes());
        data.extend_from_slice(before);
        for (i, p) in points
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.detail.is_empty())
        {
            let sample = p.as_ref();
            let hist = sample.histogram().unwrap_or_default();
            data.extend_from_slice(&(i as u32).to_le_bytes());
            data.extend_from_slice(&(sample.start_ns() / 1_000_000).to_le_bytes());
            data.extend_from_slice(&(hist.len() as u32).to_le_bytes());
            data.extend_from_slice(hist);
        }
    }
}

pub fn validate_expr(expr: &str) -> Result<()> {
    zm_promql::validate_expr(expr)
}

/// Pure-Rust RE2-compatible compiled selector (zero CGO, safe for both `zm-storage` and `zm-select`).
pub struct Selector {
    pub matchers: Vec<Matcher>,
    compiled: CompiledSelector,
}

impl Selector {
    pub(crate) fn remote(matchers: Vec<Matcher>) -> Result<Self> {
        let prom_matchers: Vec<PromMatcher> = matchers
            .iter()
            .map(|m| PromMatcher {
                name: m.name.clone(),
                op: m.op,
                value: m.value.clone(),
            })
            .collect();
        let compiled = CompiledSelector::from_matchers(prom_matchers)?;
        Ok(Self { matchers, compiled })
    }

    pub fn matches(&self, i: usize, v: &str) -> bool {
        self.compiled.matches(i, v)
    }
}

pub fn parse_selector(expr: &str) -> Result<Vec<Matcher>> {
    Ok(compile_selector(expr)?.matchers)
}

pub fn compile_selector(expr: &str) -> Result<Selector> {
    let compiled = zm_promql::parse_metric_selector(expr)?;
    let matchers = compiled
        .matchers
        .iter()
        .map(|m| Matcher {
            name: m.name.clone(),
            op: m.op,
            value: m.value.clone(),
        })
        .collect();
    Ok(Selector { matchers, compiled })
}

pub fn evaluate(
    snapshot: Snapshot,
    q: Query,
    cancelled: Arc<AtomicBool>,
) -> Result<(u16, Vec<u8>)> {
    execute(snapshot, q, cancelled).map(|r| (r.status, r.body))
}

pub struct Evaluation {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
    pub(crate) through: i64,
    pub(crate) scan: Option<cache::Scan>,
}

fn execute(snapshot: Snapshot, q: Query, cancelled: Arc<AtomicBool>) -> Result<Evaluation> {
    run(Source::Local(snapshot), q, cancelled)
}

pub(crate) fn distributed_execute(
    reader: crate::cluster::select::Reader,
    q: Query,
    cancelled: Arc<AtomicBool>,
) -> Result<Evaluation> {
    run(Source::Cluster(Box::new(reader)), q, cancelled)
}

fn run(snapshot: Source, q: Query, cancelled: Arc<AtomicBool>) -> Result<Evaluation> {
    let mut params = q.params;
    ensure!(
        params.start_ms <= params.end_ms && params.step_ns >= 0,
        "invalid query range"
    );
    let timeout = q.timeout.min(Duration::from_secs(120));
    params.timeout_ns = timeout.as_nanos() as i64;
    let ctx = Context::new(
        snapshot,
        Instant::now() + timeout,
        cancelled,
        q.profile.clone(),
    );
    let eval_out = zm_promql::evaluate_http(&ctx, &q.expr, &params, &q.stats);
    ctx.check_result()?;
    let series = ctx.plain_series.load(Relaxed);
    let scan = (eval_out.slide_limit > 0 && series > 0 && ctx.selections.load(Relaxed) == 1)
        .then_some(cache::Scan {
            bytes: ctx.bytes.load(Relaxed),
            series,
            sample_limit: eval_out.slide_limit,
        });
    Ok(Evaluation {
        status: eval_out.status,
        body: eval_out.body,
        through: ctx.read_through.load(Relaxed),
        scan,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        model::{Batch, NAME, SampleRef},
        storage::Database,
    };

    #[tokio::test]
    async fn cached_ranges_observe_late_writes_and_the_selector_time_not_the_http_end() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            data_dir: temp.path().into(),
            expected_series: 8,
            ..Default::default()
        })
        .unwrap();
        let cache = RangeCache::new(8);
        let put = async |t: i64| {
            let mut b = Batch::default();
            let key = b.key(&mut [(NAME, "temp")]).unwrap();
            b.push(key, SampleRef::float(t * 1000, t as f64)).unwrap();
            assert_eq!(db.write_at(b, 60_000).await.unwrap().inserted, 1);
        };
        let read = |s: Snapshot, expr: &str, at: &str| {
            let opts = [("start", at), ("end", at), ("step", "1")].into();
            let q = Query::from_http(expr, &opts, true, 60_000, "").unwrap();
            let signal = Arc::default();
            let (code, bytes) = match cache.try_hit(&s, &q, &signal) {
                Some(body) => (200, body),
                None => cache.evaluate(s, q, signal).unwrap(),
            };
            let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(code, 200, "{doc}");
            doc["data"]["result"][0]["values"][0][1]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap()
        };
        put(1).await;
        put(20).await;
        let older = db.snapshot();
        assert_eq!(read(older.clone(), "temp", "10"), 1);
        put(30).await;
        put(27).await;
        assert_eq!(read(db.snapshot(), "temp", "10"), 1);
        assert_eq!(cache.usage().0, 1);
        assert_eq!(read(db.snapshot(), "temp", "25"), 20);
        assert_eq!(read(db.snapshot(), "temp offset -30s", "10"), 30);
        put(40).await;
        assert_eq!(read(db.snapshot(), "temp offset -30s", "10"), 40);
        // A query waiting for a permit may still hold the old snapshot.
        assert_eq!(read(older.clone(), "temp", "25"), 20);
        assert_eq!(read(db.snapshot(), "temp @ 30", "10"), 30);
        assert_eq!(read(older.clone(), "temp @ 30", "10"), 20);
        put(10).await;
        assert_eq!(read(db.snapshot(), "temp", "10"), 10);
        assert_eq!(read(older, "temp", "10"), 1);
    }

    #[tokio::test]
    async fn upstream_promql_reads_frozen_samples_and_respects_left_boundary() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            data_dir: temp.path().into(),
            ..Default::default()
        })
        .unwrap();
        let mut batch = Batch::default();
        let key = batch
            .key(&mut [(NAME, "requests_total"), ("job", "worker")])
            .unwrap();
        for (ts, v) in [(0, 100.), (15, 101.), (30, 101.), (45, 101.), (60, 101.)] {
            batch.push(key, SampleRef::float(ts * 1000, v)).unwrap();
        }
        db.write_at(batch, 65_000).await.unwrap();
        db.checkpoint().await.unwrap();
        for (expr, expected) in [
            (r#"increase(requests_total{job=~"work.*"}[1m])"#, "0"),
            ("sum(requests_total)", "101"),
            ("count(requests_total)", "1"),
        ] {
            let (status, body) =
                evaluate(db.snapshot(), Query::instant(expr, 65_000), Arc::default()).unwrap();
            let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(status, 200, "{response}");
            assert_eq!(
                response["data"]["result"][0]["value"][1], expected,
                "{response}"
            );
        }
    }

    #[test]
    fn bridge_decoders_reject_oom_counts_overflows_and_truncation() {
        // 4-byte forged payload advertising ~2B series/rows must fail immediately without OOM.
        let oom_count = u32::MAX.to_le_bytes();
        assert!(decode_bridge_series(&oom_count).is_err());
        assert!(batch::decode_bridge_rows(&oom_count).is_err());

        // Single series claiming u32::MAX points must fail without overflowing or OOM.
        let mut key = Vec::new();
        crate::model::encode_key(&mut [(NAME, "m")], &mut key).unwrap();
        let mut huge_pts = Vec::new();
        huge_pts.extend_from_slice(&1u32.to_le_bytes());
        huge_pts.extend_from_slice(&(key.len() as u32).to_le_bytes());
        huge_pts.extend_from_slice(&key);
        huge_pts.extend_from_slice(&u32::MAX.to_le_bytes());
        huge_pts.extend_from_slice(&0u32.to_le_bytes());
        assert!(decode_bridge_series(&huge_pts).is_err());
        assert!(batch::decode_bridge_rows(&huge_pts).is_err());

        // Non-zero extra detail in batch floats must be rejected.
        let mut bad_extra = Vec::new();
        bad_extra.extend_from_slice(&1u32.to_le_bytes());
        bad_extra.extend_from_slice(&(key.len() as u32).to_le_bytes());
        bad_extra.extend_from_slice(&key);
        bad_extra.extend_from_slice(&1u32.to_le_bytes());
        bad_extra.extend_from_slice(&1000i64.to_le_bytes());
        bad_extra.extend_from_slice(&1.0f64.to_bits().to_le_bytes());
        bad_extra.extend_from_slice(&1u32.to_le_bytes());
        assert!(batch::decode_bridge_rows(&bad_extra).is_err());

        // Valid 1-row batch frame decodes cleanly, and trailing bytes are rejected.
        let mut valid = Vec::new();
        valid.extend_from_slice(&1u32.to_le_bytes());
        append_pairs(&mut valid, &key, &[[1000, 42.5f64.to_bits()]]);
        let rows = batch::decode_bridge_rows(&valid).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, vec![[1000, 42.5f64.to_bits()]]);
        let series = decode_bridge_series(&valid).unwrap();
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].floats[0].val, 42.5);
        valid.push(0);
        assert!(batch::decode_bridge_rows(&valid).is_err());
        assert!(decode_bridge_series(&valid).is_err());
    }

    #[tokio::test]
    async fn batch_window_stats_linreg_and_quantile_match_raw_bit_for_bit() {
        let dir_batch = tempfile::tempdir().unwrap();
        let dir_raw = tempfile::tempdir().unwrap();
        let db_batch = Database::open(Config {
            data_dir: dir_batch.path().into(),
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();
        let db_raw = Database::open(Config {
            data_dir: dir_raw.path().into(),
            batch_queries: false,
            ..Default::default()
        })
        .unwrap();

        let seed = |b: &mut Batch| {
            // Exact group 107 / functions.test:1516 integer sequence [0, 8, 8, 2, 3].
            let k1 = b.key(&mut [(NAME, "int_metric")]).unwrap();
            for (i, v) in [0.0, 8.0, 8.0, 2.0, 3.0].into_iter().enumerate() {
                b.push(k1, SampleRef::float((i as i64) * 15_000, v))
                    .unwrap();
            }
            // Irregular non-dyadic ms timestamps with integer values (tests linreg rounding).
            let k2 = b.key(&mut [(NAME, "irreg_int")]).unwrap();
            for (ts, v) in [
                (10_000, 0.0),
                (10_300, 8.0),
                (10_900, 8.0),
                (11_800, 2.0),
                (13_100, 3.0),
                (14_700, 7.0),
                (16_600, 1.0),
            ] {
                b.push(k2, SampleRef::float(ts, v)).unwrap();
            }
            // Identical non-dyadic samples for quantile_over_time(0.3, [0.1, 0.1]).
            let k3 = b.key(&mut [(NAME, "const_tenth")]).unwrap();
            for ts in [15_000, 30_000, 45_000, 60_000] {
                b.push(k3, SampleRef::float(ts, 0.1)).unwrap();
            }
            // Constant +Inf series for deriv/predict_linear fallback parity.
            let k4 = b.key(&mut [(NAME, "const_inf")]).unwrap();
            for ts in [15_000, 30_000, 45_000] {
                b.push(k4, SampleRef::float(ts, f64::INFINITY)).unwrap();
            }
        };
        let mut b1 = Batch::default();
        let mut b2 = Batch::default();
        seed(&mut b1);
        seed(&mut b2);
        db_batch.write_at(b1, 70_000).await.unwrap();
        db_raw.write_at(b2, 70_000).await.unwrap();

        let cases = [
            ("stdvar_over_time(int_metric[2m])", true),
            ("stddev_over_time(int_metric[2m])", true),
            ("deriv(int_metric[2m])", true),
            ("predict_linear(int_metric[2m], 60)", true),
            ("deriv(irreg_int[2m])", true),
            ("predict_linear(irreg_int[2m], 37.5)", true),
            ("quantile_over_time(0.3, const_tenth[2m])", true),
            ("deriv(const_inf[2m])", false),
            ("predict_linear(const_inf[2m], 60)", false),
        ];

        for stage in ["head", "checkpointed"] {
            if stage == "checkpointed" {
                db_batch.checkpoint().await.unwrap();
                db_raw.checkpoint().await.unwrap();
            }
            for (expr, expect_pushed) in cases {
                for eval_ms in [60_000, 65_000] {
                    let before = db_batch
                        .snapshot()
                        .query_stats()
                        .batch_queries
                        .load(std::sync::atomic::Ordering::Relaxed);
                    let (sb, bb) = evaluate(
                        db_batch.snapshot(),
                        Query::instant(expr, eval_ms),
                        Arc::default(),
                    )
                    .unwrap();
                    let (sr, br) = evaluate(
                        db_raw.snapshot(),
                        Query::instant(expr, eval_ms),
                        Arc::default(),
                    )
                    .unwrap();
                    assert_eq!(sb, sr, "{stage} status mismatch on instant `{expr}`");
                    assert_eq!(
                        serde_json::from_slice::<serde_json::Value>(&bb).unwrap(),
                        serde_json::from_slice::<serde_json::Value>(&br).unwrap(),
                        "{stage} instant 0-ULP mismatch on `{expr}` at {eval_ms}"
                    );
                    let after = db_batch
                        .snapshot()
                        .query_stats()
                        .batch_queries
                        .load(std::sync::atomic::Ordering::Relaxed);
                    if expect_pushed {
                        assert!(
                            after > before,
                            "{stage}: expected batch pushdown on instant `{expr}`"
                        );
                    }
                }

                let opts = [("start", "15"), ("end", "65"), ("step", "10")].into();
                let q = Query::from_http(expr, &opts, true, 70_000, "").unwrap();
                let before = db_batch
                    .snapshot()
                    .query_stats()
                    .batch_queries
                    .load(std::sync::atomic::Ordering::Relaxed);
                let (sb, bb) = evaluate(db_batch.snapshot(), q.clone(), Arc::default()).unwrap();
                let (sr, br) = evaluate(db_raw.snapshot(), q, Arc::default()).unwrap();
                assert_eq!(sb, sr, "{stage} status mismatch on range `{expr}`");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&bb).unwrap(),
                    serde_json::from_slice::<serde_json::Value>(&br).unwrap(),
                    "{stage} range 0-ULP mismatch on `{expr}`"
                );
                let after = db_batch
                    .snapshot()
                    .query_stats()
                    .batch_queries
                    .load(std::sync::atomic::Ordering::Relaxed);
                if expect_pushed {
                    assert!(
                        after > before,
                        "{stage}: expected batch pushdown on range `{expr}`"
                    );
                }
            }
        }

        // Exact Prometheus 3.17.0 value for group 107 stdvar_over_time.
        let (_, body) = evaluate(
            db_batch.snapshot(),
            Query::instant("stdvar_over_time(int_metric[2m])", 60_000),
            Arc::default(),
        )
        .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(doc["data"]["result"][0]["value"][1], "10.559999999999999");

        // Exact Prometheus 3.17.0 value for identical-sample quantile_over_time.
        let (_, body) = evaluate(
            db_batch.snapshot(),
            Query::instant("quantile_over_time(0.3, const_tenth[2m])", 60_000),
            Arc::default(),
        )
        .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(doc["data"]["result"][0]["value"][1], "0.1");
    }

    #[tokio::test]
    async fn unified_morsel_streaming_parity_and_no_batch_flag() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let db_batch = Database::open(Config {
            data_dir: dir1.path().into(),
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();
        let db_raw = Database::open(Config {
            data_dir: dir2.path().into(),
            batch_queries: false,
            ..Default::default()
        })
        .unwrap();

        // Seed 2,500 series across 3 morsels (exceeding parallel morsel threshold 2048!)
        // plus duplicate-key regex metrics and wide-label info series.
        let base = 1_704_067_200_000i64;
        let step_ms = 15_000i64;
        let seed = |b: &mut Batch| {
            for i in 0..2_500usize {
                let inst = format!("h-{i:04}");
                let grp = format!("g-{}", i % 16);
                let zone = format!("z-{}", i % 4);
                let k = b
                    .key(&mut [
                        (NAME, "morsel_req_total"),
                        ("group", &grp),
                        ("instance", &inst),
                        ("zone", &zone),
                    ])
                    .unwrap();
                for s in 0..12i64 {
                    let v = (s as f64) * ((i % 13 + 1) as f64) * 0.3 + (i as f64) * 0.01;
                    b.push(k, SampleRef::float(base + s * step_ms, v)).unwrap();
                }
            }
            for g in 0..16usize {
                let grp = format!("g-{g}");
                let owner = format!("team-{}", g % 3);
                let k = b
                    .key(&mut [
                        (NAME, "morsel_group_info"),
                        ("group", &grp),
                        ("owner", &owner),
                    ])
                    .unwrap();
                for s in 0..12i64 {
                    b.push(k, SampleRef::float(base + s * step_ms, 1.0))
                        .unwrap();
                }
            }
            // Two distinct gauge metrics sharing the same non-name labels (must 422 on sum(rate({__name__=~"..."})))
            for name in ["dup_gauge_a", "dup_gauge_b"] {
                let k = b.key(&mut [(NAME, name), ("job", "shared")]).unwrap();
                for s in 0..6i64 {
                    b.push(k, SampleRef::float(base + s * step_ms, (s + 1) as f64))
                        .unwrap();
                }
            }
        };
        let mut b1 = Batch::default();
        let mut b2 = Batch::default();
        seed(&mut b1);
        seed(&mut b2);
        db_batch.write_at(b1, base + 12 * step_ms).await.unwrap();
        db_raw.write_at(b2, base + 12 * step_ms).await.unwrap();
        db_batch.checkpoint().await.unwrap();
        db_raw.checkpoint().await.unwrap();

        let start_s = ((base + 4 * step_ms) / 1000).to_string();
        let end_s = ((base + 11 * step_ms) / 1000).to_string();
        let range_opts = [
            ("start", start_s.as_str()),
            ("end", end_s.as_str()),
            ("step", "15"),
        ]
        .into();

        let queries = [
            // Bare VectorSelector range & fused parallel morsel aggregations (deterministic 0-ULP!)
            "sum by (group) (morsel_req_total)",
            "avg by (zone) (morsel_req_total)",
            "min by (zone) (morsel_req_total)",
            "max by (zone) (morsel_req_total)",
            "count by (zone) (morsel_req_total)",
            "stddev by (zone) (morsel_req_total)",
            "quantile by (zone) (0.9, morsel_req_total)",
            // Fused parallel morsel window + agg across 2,500 series (zero AST specialization)
            "sum by (group) (rate(morsel_req_total[1m]))",
            "avg by (zone) (avg_over_time(morsel_req_total[1m]))",
            // Fused streaming O(N log K) TopK / BottomK over 2,500 series
            "topk(5, rate(morsel_req_total[1m]))",
            "bottomk by (zone) (3, morsel_req_total)",
            // Nested agg + topology-reused wide-label group_left join
            "sum by (owner) (sum by (group) (rate(morsel_req_total[1m])) * on(group) group_left(owner) morsel_group_info)",
            // Single-pass unified-grid Subquery over 2,500-series fused agg
            "max_over_time(sum by (zone) (rate(morsel_req_total[1m]))[1m:15s])",
            // Empty selector must keep batch_queries == 0 when --no-batch-queries is set
            "sum(nonexistent_metric_total)",
            // Regex __name__ duplicate-labelset must return 422 even inside sum(rate(...))!
            r#"sum(rate({__name__=~"dup_gauge_a|dup_gauge_b"}[1m]))"#,
            // Non-counter regex __name__ must annotate ALL distinct non-counter names!
            r#"rate({__name__=~"dup_gauge_a|dup_gauge_b",job="shared"}[1m])"#,
        ];

        for expr in queries {
            let q = Query::from_http(expr, &range_opts, true, base + 12 * step_ms, "").unwrap();
            let (sb, bb) = evaluate(db_batch.snapshot(), q.clone(), Arc::default()).unwrap();
            let (sr, br) = evaluate(db_raw.snapshot(), q, Arc::default()).unwrap();
            assert_eq!(sb, sr, "status mismatch on `{expr}`");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bb).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&br).unwrap(),
                "0-ULP mismatch on `{expr}`"
            );
        }

        // Verify `--no-batch-queries` NEVER increments `batch_queries` or `batch_fallbacks`!
        assert_eq!(
            db_raw
                .snapshot()
                .query_stats()
                .batch_queries
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(
            db_raw
                .snapshot()
                .query_stats()
                .batch_fallbacks
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        // Verify batch-enabled instance hit columnar spans across the Morsel queries!
        assert!(
            db_batch
                .snapshot()
                .query_stats()
                .batch_queries
                .load(std::sync::atomic::Ordering::Relaxed)
                >= 8
        );
        // Verify 422 duplicate-labelset detection on `sum(rate({__name__=~"dup_gauge_a|dup_gauge_b"}[1m]))`
        let q_dup = Query::from_http(
            r#"sum(rate({__name__=~"dup_gauge_a|dup_gauge_b"}[1m]))"#,
            &range_opts,
            true,
            base + 12 * step_ms,
            "",
        )
        .unwrap();
        let (st_dup, body_dup) = evaluate(db_batch.snapshot(), q_dup, Arc::default()).unwrap();
        assert_eq!(st_dup, 422, "{}", String::from_utf8_lossy(&body_dup));
    }

    #[tokio::test]
    async fn v07_value_id_projection_and_trigram_morsel_integration() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            data_dir: dir.path().into(),
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();

        // Seed >4,500 distinct `pod` values (above TRIGRAM_THRESHOLD=4096) so Trigram regex
        // pushdown and NameId/ValueId morsel projection both exercise their hot paths.
        let base = 1_704_067_200_000i64;
        let step_ms = 15_000i64;
        let mut b = Batch::default();
        let mut expected_needle = 0usize;
        for i in 0..4_500usize {
            let pod = if i % 151 == 0 {
                expected_needle += 1;
                format!("svc-alpha-needle-{i:04}")
            } else {
                format!("svc-beta-worker-{i:04}")
            };
            let zone = format!("z-{}", i % 3);
            let team = format!("t-{}", i % 5);
            let k = b
                .key(&mut [
                    (NAME, "v07_req_total"),
                    ("pod", &pod),
                    ("team", &team),
                    ("zone", &zone),
                ])
                .unwrap();
            for s in 0..6i64 {
                b.push(k, SampleRef::float(base + s * step_ms, (s * 10 + 1) as f64))
                    .unwrap();
            }
        }
        db.write_at(b, base + 6 * step_ms).await.unwrap();
        db.checkpoint().await.unwrap();

        // Verify `CatalogView` integer `NameId`/`ValueId` projection directly.
        let snap = db.snapshot();
        let cat_view = morsel::LocalCatalogView::new(snap.clone());
        assert!(zm_promql::CatalogView::name_id(&cat_view, "zone").is_some());
        assert!(zm_promql::CatalogView::name_id(&cat_view, "missing_lbl").is_none());
        let mut ext = zm_promql::ExtractedLabels::default();
        let sample_ids: Vec<u32> = (0..32).collect();
        zm_promql::CatalogView::extract_labels_batch(
            &cat_view,
            &sample_ids,
            &["zone", "team", "missing_lbl"],
            &mut ext,
        );
        assert_eq!(ext.num_rows, 32);
        assert_eq!(ext.num_cols, 3);
        for row in 0..32 {
            assert_eq!(ext.val_str(ext.get(row, 0)), format!("z-{}", row % 3));
            assert_eq!(ext.val_str(ext.get(row, 1)), format!("t-{}", row % 5));
            assert_eq!(ext.get(row, 2), 0);
        }

        // Verify Trigram substring regex + `by (zone, team)` + `without (pod)` over MorselSource.
        let start_s = ((base + 2 * step_ms) / 1000).to_string();
        let end_s = ((base + 5 * step_ms) / 1000).to_string();
        let opts = [
            ("start", start_s.as_str()),
            ("end", end_s.as_str()),
            ("step", "15"),
        ]
        .into();
        let q = Query::from_http(
            r#"count by (zone) (rate(v07_req_total{pod=~".*needle.*"}[1m]))"#,
            &opts,
            true,
            base + 6 * step_ms,
            "",
        )
        .unwrap();
        let (st, body) = evaluate(snap.clone(), q, Arc::default()).unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let results = doc["data"]["result"].as_array().unwrap();
        assert_eq!(results.len(), 3, "{doc}");
        let total: usize = results
            .iter()
            .map(|r| {
                r["values"][0][1]
                    .as_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            })
            .sum();
        assert_eq!(total, expected_needle, "{doc}");

        // Also verify `without (pod)` (`series_pairs_without` + `encode_pairs_into`) parity.
        let q_without = Query::from_http(
            r#"count without (pod) (v07_req_total{pod=~".*needle.*"})"#,
            &opts,
            true,
            base + 6 * step_ms,
            "",
        )
        .unwrap();
        let (st2, body2) = evaluate(snap, q_without, Arc::default()).unwrap();
        assert_eq!(st2, 200, "{}", String::from_utf8_lossy(&body2));
        let doc2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        let total2: usize = doc2["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                r["values"][0][1]
                    .as_str()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            })
            .sum();
        assert_eq!(total2, expected_needle, "{doc2}");
    }

    #[tokio::test]
    async fn welford_var4_and_contiguous_suffix_simd_match_raw_bit_for_bit() {
        let dir_b = tempfile::tempdir().unwrap();
        let dir_r = tempfile::tempdir().unwrap();
        let db_b = Database::open(Config {
            data_dir: dir_b.path().into(),
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();
        let db_r = Database::open(Config {
            data_dir: dir_r.path().into(),
            batch_queries: false,
            ..Default::default()
        })
        .unwrap();

        // 160 series x 80 samples (15s interval) across 3 regions:
        // - `stddev_over_time` / `stdvar_over_time` over 25 range steps (triggers 4-step `welford_var4`
        //   SIMD + parallel heavy-window morsels + SIMD `accumulate` over 3-group parallel fold!).
        // - `rate` starting right at `base` so steps 0..2 are empty -> contiguous suffix `2..25`
        //   in CSR `Sparse` hitting `contiguous_row` + SIMD `accumulate`!
        let base = 1_704_067_200_000i64;
        let step_ms = 15_000i64;
        let seed = |b: &mut Batch| {
            for i in 0..160usize {
                let host = format!("node-{i:03}");
                let reg = format!("r-{}", i % 3);
                let k_mem = b
                    .key(&mut [(NAME, "mem_bytes"), ("host", &host), ("region", &reg)])
                    .unwrap();
                let k_cnt = b
                    .key(&mut [(NAME, "rpc_total"), ("host", &host), ("region", &reg)])
                    .unwrap();
                for s in 0..80i64 {
                    let v = 1e9
                        + ((s * 37 + i as i64 * 13) % 997) as f64 * 1024.375
                        + (s as f64) * 0.125;
                    b.push(k_mem, SampleRef::float(base + s * step_ms, v))
                        .unwrap();
                    let c = (s as f64) * ((i % 7 + 1) as f64) * 1.5;
                    // Start counter at step 2 so query steps 0..2 have < 2 samples (contiguous suffix!).
                    if s >= 2 {
                        b.push(k_cnt, SampleRef::float(base + s * step_ms, c))
                            .unwrap();
                    }
                }
            }
        };
        let mut b1 = Batch::default();
        let mut b2 = Batch::default();
        seed(&mut b1);
        seed(&mut b2);
        db_b.write_at(b1, base + 80 * step_ms).await.unwrap();
        db_r.write_at(b2, base + 80 * step_ms).await.unwrap();
        db_b.checkpoint().await.unwrap();
        db_r.checkpoint().await.unwrap();

        // Range over 25 steps for stddev/stdvar (`[10m]` = 40 samples/window -> 4-step welford_var4)
        let s_var = ((base + 45 * step_ms) / 1000).to_string();
        let e_var = ((base + 69 * step_ms) / 1000).to_string();
        let opts_var = [
            ("start", s_var.as_str()),
            ("end", e_var.as_str()),
            ("step", "15"),
        ]
        .into();

        // Range starting right at `base` so steps 0..3 of `rate(rpc_total[2m])` are empty -> CSR contiguous suffix!
        let s_rate = (base / 1000).to_string();
        let e_rate = ((base + 24 * step_ms) / 1000).to_string();
        let opts_rate = [
            ("start", s_rate.as_str()),
            ("end", e_rate.as_str()),
            ("step", "15"),
        ]
        .into();

        for (expr, opts) in [
            (
                "avg by (region) (stddev_over_time(mem_bytes[10m]))",
                &opts_var,
            ),
            (
                "sum by (region) (stdvar_over_time(mem_bytes[10m]))",
                &opts_var,
            ),
            ("sum by (region) (rate(rpc_total[2m]))", &opts_rate),
            ("avg by (region) (rate(rpc_total[2m]))", &opts_rate),
            ("sum(rate(rpc_total[2m]))", &opts_rate),
        ] {
            let q = Query::from_http(expr, opts, true, base + 80 * step_ms, "").unwrap();
            let (sb, bb) = evaluate(db_b.snapshot(), q.clone(), Arc::default()).unwrap();
            let (sr, br) = evaluate(db_r.snapshot(), q, Arc::default()).unwrap();
            assert_eq!(sb, sr, "status mismatch on `{expr}`");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bb).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&br).unwrap(),
                "0-ULP mismatch on `{expr}`"
            );
        }
    }
}

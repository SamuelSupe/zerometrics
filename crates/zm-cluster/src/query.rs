//! Pure-Rust Prometheus 3.17.0 compatible query engine adapter.
use crate::catalog::Matcher;
use crate::cluster::select::Reader;
use crate::model::Point;
use crate::storage::{Selected, SelectionLimit, Snapshot};
use anyhow::{Context as _, Result, ensure};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use zm_promql::{
    BatchMatrix, BatchPlan, CatalogView, CompiledSelector as Sel, CounterResetHint as Hint,
    EvalParams as Parameters, FPoint, FloatHistogram, HPoint, Labels, Matcher as PromMatcher,
    MorselSource, Queryable, SelectedSeries,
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

type PrevHist = Option<(FloatHistogram, bool)>;
type Points = (Vec<FPoint>, Vec<HPoint>);
#[inline]
pub(super) fn fpoint(ts: i64, bits: u64, st: i64) -> FPoint {
    FPoint {
        ts,
        val: f64::from_bits(bits),
        st,
    }
}
#[inline]
pub(super) fn split_pair(c: &[u8; 16]) -> (u64, u64) {
    let (a, b) = (c[..8].try_into().unwrap(), c[8..].try_into().unwrap());
    (u64::from_le_bytes(a), u64::from_le_bytes(b))
}
pub(super) fn detailed_bytes(pts: &[Point]) -> usize {
    pts.iter().map(|p| 16 + p.detail.len()).sum()
}
pub(super) fn plain_fpoints(pts: &[[u64; 2]]) -> Vec<FPoint> {
    pts.iter().map(|&[t, b]| fpoint(t as i64, b, 0)).collect()
}
fn hpoint(ts: i64, (hist, reset_from_prior): (FloatHistogram, bool), st: i64) -> HPoint {
    HPoint {
        ts,
        hist,
        st,
        reset_from_prior,
    }
}
fn opt_hist(b: Option<&[u8]>) -> Result<PrevHist> {
    b.filter(|b| !b.is_empty())
        .map(FloatHistogram::from_proto_bytes)
        .transpose()
}
fn push_series(out: &mut Vec<SelectedSeries>, k: &[u8], pts: Points) -> Result<()> {
    let (metric, (floats, histograms)) = (Labels::from_canonical_key(k)?, pts);
    out.push(SelectedSeries {
        metric,
        floats,
        histograms,
    });
    Ok(())
}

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
    pub rbac_scope_hash: u64,
    pub(crate) params: Parameters,
    stats: String,
    pub timeout: Duration,
}
impl Query {
    fn new(expr: &str, params: Parameters, timeout: Duration, stats: &str) -> Self {
        Self {
            profile: Default::default(),
            expr: expr.to_owned(),
            rbac_scope_hash: 0,
            params,
            stats: stats.into(),
            timeout,
        }
    }
    pub fn extent(&self) -> (u64, u64) {
        let p = &self.params;
        let span = p.end_ms.abs_diff(p.start_ms);
        let pts = if p.step_ns > 0 {
            (1u128 + u128::from(span) * 1_000_000 / p.step_ns as u128).min(u64::MAX as u128) as u64
        } else {
            1
        };
        (span, pts)
    }
    pub fn instant(expr: &str, time: i64) -> Self {
        let mut p = Parameters::default();
        (p.start_ms, p.end_ms, p.use_start) = (time, time, -1);
        Self::new(expr, p, Duration::from_secs(120), "")
    }
    pub fn from_http(
        expr: &str,
        opts: &BTreeMap<&str, &str>,
        range: bool,
        now: i64,
        stats: &str,
    ) -> Result<Self> {
        let p = Parameters::parse_http(opts, range, now)?;
        ensure!(p.timeout_ns > 0, "invalid query parameters");
        let dur = Duration::from_nanos(p.timeout_ns as u64);
        Ok(Self::new(expr, p, dur, stats))
    }
}
enum Source {
    Local(morsel::LocalCatalogView),
    Cluster(Box<Reader>),
}
impl Source {
    fn meta(&self) -> (&crate::config::Config, &crate::storage::Stats) {
        match self {
            Self::Local(c) => (c.0.config(), c.0.query_stats()),
            Self::Cluster(r) => (&r.gateway.config, &r.gateway.stats),
        }
    }
}
struct Context {
    profile: Arc<Profile>,
    snapshot: Source,
    until: Instant,
    cancelled: Arc<AtomicBool>,
    selections: AtomicUsize,
    bytes: AtomicUsize,
    plain_series: AtomicUsize,
    read_through: AtomicI64,
}
impl Drop for Context {
    fn drop(&mut self) {
        if let Source::Local(c) = &self.snapshot {
            c.0.query_stats().active_batch.fetch_sub(1, Relaxed);
        }
    }
}
impl Context {
    fn new(src: Source, until: Instant, cancel: Arc<AtomicBool>, profile: Arc<Profile>) -> Self {
        if let Source::Local(c) = &src {
            c.0.query_stats().active_batch.fetch_add(1, Relaxed);
        }
        Self {
            profile,
            snapshot: src,
            until,
            cancelled: cancel,
            selections: 0.into(),
            bytes: 0.into(),
            plain_series: 0.into(),
            read_through: AtomicI64::new(i64::MIN),
        }
    }
    fn check_result(&self) -> Result<()> {
        match &self.snapshot {
            Source::Local(c) => c.0.cold.result(),
            Source::Cluster(r) => r.check(),
        }
    }
    fn check(&self) -> Result<()> {
        ensure!(!self.cancelled.load(Relaxed), "query canceled");
        ensure!(Instant::now() < self.until, "query timed out");
        Ok(())
    }
    pub(super) fn wait_test_query_gate(&self) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if let Some(p) = std::env::var_os("ZM_TEST_QUERY_GATE") {
            let gate = std::path::Path::new(&p);
            if gate.exists() {
                std::fs::write(gate.with_extension("started"), [])?;
                while gate.exists() {
                    self.check()?;
                    std::thread::sleep(Duration::from_millis(2));
                }
                self.check()?;
            }
        }
        Ok(())
    }
    pub(super) fn load_rows(
        &self,
        snap: &Snapshot,
        ids: &[u32],
        (lo, hi, rem): (i64, i64, usize),
    ) -> Result<(Vec<Selected>, Vec<Option<Point>>)> {
        let rows = snap.query_rows(ids, lo, hi, rem, || self.check())?;
        let mut hids = vec![];
        ids.iter().zip(&rows).for_each(|(&i, r)| {
            if r.histogram() {
                hids.push(i)
            }
        });
        let mut prev = vec![];
        if !hids.is_empty() {
            prev = snap.histogram_previous(&hids, lo)?;
        }
        Ok((rows, prev))
    }
    pub(super) fn load_derived(
        &self,
        snap: &Snapshot,
        (m, sel): (&[Matcher], &Sel),
        (lo, hi, rem): (i64, i64, usize),
    ) -> Result<(Vec<SelectedSeries>, usize)> {
        let extra = snap.derived(m, lo, hi, rem, |i, v| sel.matches(i, v), || self.check())?;
        let (mut out, mut charged) = (Vec::with_capacity(extra.len()), 0usize);
        for (key, pts) in extra {
            charged += 12 + key.len() + detailed_bytes(&pts);
            push_series(&mut out, &key, decode_detailed_points(&pts, None)?)?;
        }
        Ok((out, charged))
    }
    fn select_series(&self, lo: i64, hi: i64, sel: &Sel) -> Result<Vec<SelectedSeries>> {
        self.check()?;
        self.selections.fetch_add(1, Relaxed);
        self.profile.selectors.fetch_add(1, Relaxed);
        self.read_through.fetch_max(hi, Relaxed);
        let limit = match &self.snapshot {
            Source::Local(cat) => cat.0.runtime_controls().query_memory_mib << 20,
            Source::Cluster(r) => r.gateway.config.query_memory_mib << 20,
        };
        let budget = limit.saturating_sub(self.bytes.load(Relaxed));
        let (out, charged) = match &self.snapshot {
            Source::Cluster(r) => {
                let req = serde_json::to_vec(&sel.matchers)?;
                let (data, charge) = distributed::select(r, &req, lo, hi, budget)?;
                let body = data.get(1..).context("empty distributed selection")?;
                (decode_bridge_series(body)?, charge)
            }
            Source::Local(cat) => {
                self.wait_test_query_gate()?;
                let (snap, m) = (&cat.0, to_catalog_matchers(&sel.matchers));
                let lim = snap.runtime_controls().query_max_series;
                let ids = snap.try_matching(&m, lim, |i, v| sel.matches(i, v), || self.check())?;
                let (mut charged, mut plain) = (5usize, true);
                let mut out = Vec::with_capacity(ids.len().min(1024));
                for batch in ids.chunks(1024) {
                    self.check()?;
                    let rem = budget.saturating_sub(charged);
                    let (rows, pv) = self.load_rows(snap, batch, (lo, hi, rem))?;
                    let mut prev = pv.into_iter();
                    for (key, row) in snap.keys(batch).iter().zip(rows) {
                        let prior = row.histogram().then(|| prev.next().flatten()).flatten();
                        let (cost, pair) = match row {
                            Selected::Plain(p) if !p.is_empty() => {
                                (p.len() * 16, (plain_fpoints(&p), vec![]))
                            }
                            Selected::Detailed(p) if !p.is_empty() => {
                                plain = false;
                                (
                                    detailed_bytes(&p),
                                    decode_detailed_points(&p, prior.as_ref())?,
                                )
                            }
                            _ => continue,
                        };
                        charged += 12 + key.len() + cost;
                        ensure!(charged <= budget, "query selection exceeds memory limit");
                        push_series(&mut out, key, pair)?;
                    }
                }
                let rem = budget.saturating_sub(charged);
                let (extra, eb) = self.load_derived(snap, (&m, sel), (lo, hi, rem))?;
                ensure!(out.len() + extra.len() <= lim, "query exceeds series limit");
                if plain && extra.is_empty() {
                    self.plain_series.store(out.len(), Relaxed);
                }
                out.extend(extra);
                (out, charged + eb)
            }
        };
        self.profile.selected_series.fetch_add(out.len(), Relaxed);
        self.profile.selected_bytes.fetch_add(charged, Relaxed);
        let after = self.bytes.fetch_add(charged, Relaxed) + charged;
        ensure!(after <= limit, SelectionLimit::Memory);
        Ok(out)
    }
}
pub(super) fn to_catalog_matchers(src: &[PromMatcher]) -> Vec<Matcher> {
    src.iter()
        .map(|m| Matcher {
            name: m.name.clone(),
            op: m.op,
            value: m.value.clone(),
        })
        .collect()
}
impl Queryable for Context {
    fn select(&self, lo: i64, hi: i64, sel: &Sel) -> Result<Vec<SelectedSeries>> {
        self.select_series(lo, hi, sel)
    }
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Relaxed)
    }
    fn open_morsel_source(
        &self,
        s: &Sel,
        _: i64,
        hi: i64,
    ) -> Option<Result<Box<dyn MorselSource + '_>>> {
        let Source::Local(c) = &self.snapshot else {
            return None;
        };
        Some(morsel::LocalMorselSource::open(self, c, s, hi).map(|m| Box::new(m) as _))
    }
    fn catalog_view(&self) -> Option<&dyn CatalogView> {
        match &self.snapshot {
            Source::Local(cat) => Some(cat),
            _ => None,
        }
    }
    fn record_columnar_scan(&self, n: usize, hi: i64, spans: bool, fb: bool) {
        let (cfg, st) = self.snapshot.meta();
        let on = cfg.batch_queries;
        self.selections.fetch_add(1, Relaxed);
        self.profile.selectors.fetch_add(1, Relaxed);
        self.profile.selected_series.fetch_add(n, Relaxed);
        self.read_through.fetch_max(hi, Relaxed);
        let add = if (spans && on) || !fb { n } else { 0 };
        self.plain_series.fetch_add(add, Relaxed);
        st.batch_queries.fetch_add(u64::from(spans && on), Relaxed);
        st.batch_fallbacks.fetch_add(u64::from(fb && on), Relaxed);
    }
    fn active_concurrency(&self) -> usize {
        self.snapshot.meta().1.active_batch.load(Relaxed).max(1)
    }
    fn query_memory_bytes(&self) -> usize {
        let limit = match &self.snapshot {
            Source::Local(cat) => cat.0.runtime_controls().query_memory_mib << 20,
            Source::Cluster(r) => r.gateway.config.query_memory_mib << 20,
        };
        limit.saturating_sub(self.bytes.load(Relaxed))
    }
    fn try_cluster_window_json(&self, p: &BatchPlan, _: &Sel) -> Option<Result<Vec<u8>>> {
        self.try_cluster_window_json(p)
    }
    fn try_cluster_window(&self, p: &BatchPlan, _: &Sel) -> Option<Result<BatchMatrix>> {
        self.try_cluster_window(p)
    }
}
fn decode_hist_step(
    hb: &[u8],
    idx: isize,
    last: &mut isize,
    prev: &mut PrevHist,
) -> Result<(FloatHistogram, bool)> {
    let (mut h, is_f) = FloatHistogram::from_proto_bytes(hb)?;
    let (mut reset, g) = (false, Hint::GaugeType);
    if h.counter_reset_hint != g {
        let explicit = h.counter_reset_hint == Hint::CounterReset;
        h.counter_reset_hint = Hint::Unknown;
        if idx == *last + 1
            && let Some((ph, pf)) = prev.as_ref()
        {
            let cont = ph.counter_reset_hint != g && *pf == is_f && !ph.is_stale() && !h.is_stale();
            if cont && !explicit && !h.detect_reset(ph) {
                h.counter_reset_hint = Hint::NotCounterReset;
            } else if cont {
                reset = true;
            }
        }
    }
    (*prev, *last) = (Some((h.clone(), is_f)), idx);
    Ok((h, reset))
}
pub(super) fn decode_detailed_points(pts: &[Point], prior: Option<&Point>) -> Result<Points> {
    let (mut floats, mut hists, mut last) = (vec![], vec![], -1isize);
    let mut prev = opt_hist(prior.and_then(|p| p.as_ref().histogram()))?;
    for (idx, p) in pts.iter().enumerate() {
        let s = p.as_ref();
        let st = (s.start_ns() / 1_000_000) as i64;
        if let Some(hb) = s.histogram().filter(|b| !b.is_empty()) {
            let h = decode_hist_step(hb, idx as isize, &mut last, &mut prev)?;
            hists.push(hpoint(p.ts, h, st));
        } else {
            floats.push(fpoint(p.ts, p.bits, st));
        }
    }
    Ok((floats, hists))
}
fn take<'a>(d: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = d.split_at_checked(n).context("truncated bridge slice")?;
    *d = tail;
    Ok(head)
}
fn take_u32(d: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_le_bytes(take(d, 4)?.try_into()?) as usize)
}
fn take_slice<'a>(d: &mut &'a [u8]) -> Result<&'a [u8]> {
    let n = take_u32(d)?;
    take(d, n)
}
fn for_bridge_rows(
    mut d: &[u8],
    mut f: impl FnMut(&[u8], &[[u8; 16]], usize, &mut &[u8]) -> Result<bool>,
) -> Result<bool> {
    let count = take_u32(&mut d)?;
    ensure!(count <= d.len() / 12, "truncated bridge row count");
    for _ in 0..count {
        let key = take_slice(&mut d)?;
        let n = take_u32(&mut d)?.checked_mul(16).context("overflow")?;
        let pts = take(&mut d, n)?.as_chunks::<16>().0;
        if !f(key, pts, take_u32(&mut d)?, &mut d)? {
            return Ok(false);
        }
    }
    ensure!(d.is_empty(), "trailing bytes in bridge result");
    Ok(true)
}
pub(crate) fn visit_plain_bridge_rows(
    data: &[u8],
    mut on_row: impl FnMut(&[u8], &[[u8; 16]]) -> Result<bool>,
) -> Result<bool> {
    for_bridge_rows(data, |key, pts, extra, _| {
        ensure!(extra == 0, "unexpected detail in plain bridge floats");
        on_row(key, pts)
    })
}
pub(crate) fn decode_bridge_series(data: &[u8]) -> Result<Vec<SelectedSeries>> {
    let mut rows = Vec::new();
    for_bridge_rows(data, |key, pts, extra, d| {
        let (mut fl, mut hs) = (vec![], vec![]);
        if extra == 0 {
            let fp = |c: &[u8; 16]| fpoint(split_pair(c).0 as i64, split_pair(c).1, 0);
            fl.extend(pts.iter().map(fp));
            return push_series(&mut rows, key, (fl, hs)).map(|()| true);
        }
        let pb = take_slice(d)?;
        ensure!(extra <= d.len() / 16, "truncated bridge extra entries");
        let (mut prev, mut last) = (opt_hist(Some(pb))?, -1isize);
        let (mut starts, mut hists) = (vec![0i64; pts.len()], vec![None; pts.len()]);
        for _ in 0..extra {
            let idx = take_u32(d)?;
            let st = i64::from_le_bytes(take(d, 8)?.try_into()?);
            let hb = take_slice(d)?;
            if idx < pts.len() {
                starts[idx] = st;
                if !hb.is_empty() {
                    hists[idx] = Some(decode_hist_step(hb, idx as isize, &mut last, &mut prev)?);
                }
            }
        }
        for (i, c) in pts.iter().enumerate() {
            let (ts, bits) = split_pair(c);
            match hists[i].take() {
                Some(h) => hs.push(hpoint(ts as i64, h, starts[i])),
                None => fl.push(fpoint(ts as i64, bits, starts[i])),
            }
        }
        push_series(&mut rows, key, (fl, hs)).map(|()| true)
    })?;
    Ok(rows)
}
fn put_u32(d: &mut Vec<u8>, v: usize) {
    d.extend_from_slice(&(v as u32).to_le_bytes());
}
fn put_u64(d: &mut Vec<u8>, v: u64) {
    d.extend_from_slice(&v.to_le_bytes());
}
fn append_key(d: &mut Vec<u8>, key: &[u8]) {
    put_u32(d, key.len());
    d.extend_from_slice(key);
}
fn append_pairs(d: &mut Vec<u8>, key: &[u8], pairs: &[[u64; 2]]) {
    d.reserve(12 + key.len() + pairs.len() * 16);
    append_key(d, key);
    pairs_body(d, pairs);
}
pub(crate) fn pairs_body(d: &mut Vec<u8>, pairs: &[[u64; 2]]) {
    put_u32(d, pairs.len());
    pair_values(d, pairs);
    put_u32(d, 0);
}
#[cfg(target_endian = "little")]
fn pair_bytes(pairs: &[[u64; 2]]) -> &[u8] {
    // SAFETY: two contiguous u64s have no padding and are initialized in LE order.
    unsafe { std::slice::from_raw_parts(pairs.as_ptr().cast(), std::mem::size_of_val(pairs)) }
}
fn pair_values(d: &mut Vec<u8>, pairs: &[[u64; 2]]) {
    #[cfg(target_endian = "little")]
    d.extend_from_slice(pair_bytes(pairs));
    #[cfg(target_endian = "big")]
    for &w in pairs.as_flattened() {
        put_u64(d, w);
    }
}
pub(crate) fn row_body(d: &mut Vec<u8>, points: &[Point], prior: Option<&Point>) {
    put_u32(d, points.len());
    let mut n = 0;
    for p in points {
        put_u64(d, p.ts as u64);
        put_u64(d, p.bits);
        n += usize::from(!p.detail.is_empty());
    }
    put_u32(d, n);
    if n == 0 {
        return;
    }
    let ph = prior.and_then(|p| p.as_ref().histogram());
    append_key(d, ph.unwrap_or_default());
    for (i, p) in points.iter().enumerate() {
        if !p.detail.is_empty() {
            let s = p.as_ref();
            put_u32(d, i);
            put_u64(d, s.start_ns() / 1_000_000);
            append_key(d, s.histogram().unwrap_or_default());
        }
    }
}
pub fn validate_expr(expr: &str) -> Result<()> {
    zm_promql::validate_expr(expr)
}
pub struct Selector {
    pub matchers: Vec<Matcher>,
    compiled: Sel,
}
impl Selector {
    pub(crate) fn remote(matchers: Vec<Matcher>) -> Result<Self> {
        let pm = matchers
            .iter()
            .map(|m| PromMatcher {
                name: m.name.clone(),
                op: m.op,
                value: m.value.clone(),
            })
            .collect();
        let compiled = Sel::from_matchers(pm)?;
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
    let matchers = to_catalog_matchers(&compiled.matchers);
    Ok(Selector { matchers, compiled })
}
pub fn evaluate(s: Snapshot, q: Query, c: Arc<AtomicBool>) -> Result<(u16, Vec<u8>)> {
    execute(s, q, c).map(|r| (r.status, r.body))
}
pub struct Evaluation {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
    pub(crate) through: i64,
    pub(crate) scan: Option<cache::Scan>,
}
fn execute(s: Snapshot, q: Query, c: Arc<AtomicBool>) -> Result<Evaluation> {
    run(Source::Local(morsel::LocalCatalogView(s)), q, c)
}
pub(crate) fn distributed_execute(r: Reader, q: Query, c: Arc<AtomicBool>) -> Result<Evaluation> {
    run(Source::Cluster(Box::new(r)), q, c)
}
fn run(src: Source, q: Query, cancel: Arc<AtomicBool>) -> Result<Evaluation> {
    let mut p = q.params;
    let ok = p.start_ms <= p.end_ms && p.step_ns >= 0;
    ensure!(ok, "invalid query range");
    let timeout = q.timeout.min(Duration::from_secs(120));
    p.timeout_ns = timeout.as_nanos() as i64;
    let ctx = Context::new(src, Instant::now() + timeout, cancel, q.profile.clone());
    let out = zm_promql::evaluate_http(&ctx, &q.expr, &p, &q.stats);
    ctx.check_result()?;
    let (series, sample_limit) = (ctx.plain_series.load(Relaxed), out.slide_limit);
    let ok = sample_limit > 0 && series > 0 && ctx.selections.load(Relaxed) == 1;
    let scan_bytes = ctx
        .profile
        .selected_bytes
        .load(Relaxed)
        .max(ctx.bytes.load(Relaxed));
    let scan = ok.then_some(cache::Scan(scan_bytes, series, sample_limit));
    let (status, body, through) = (out.status, out.body, ctx.read_through.load(Relaxed));
    Ok(Evaluation {
        status,
        body,
        through,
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

    #[test]
    fn prop_b1_p1_predict_linear_offset_spans_matches_detailed() {
        use zm_core::prop::{check, shrink_f64, shrink_i64, shrink_u64, shrink_vec};
        #[derive(Clone, Debug)]
        struct Case {
            samples: Vec<(i64, f64)>,
            window_s: i64,
            offset_s: i64,
            horizon: f64,
            adj_start_s: i64,
            step_s: i64,
            steps: usize,
        }
        const BASE_S: i64 = 1_704_067_200;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let make = |r: &mut zm_core::prop::Rng| {
            let n = r.range_u64(10, 28) as usize;
            let regular = r.bool();
            let stride = *r.choose(&[10i64, 15, 20]);
            let slope = (r.range_i64(-200, 200) as f64) * 0.125 + if r.bool() { 1.5 } else { -1.5 };
            let intercept = r.range_i64(-500, 500) as f64;
            let noisy = r.bool();
            let mut t = BASE_S;
            let mut samples = Vec::with_capacity(n);
            for i in 0..n {
                if i > 0 {
                    t += if regular { stride } else { r.range_i64(5, 20) };
                }
                let noise = if noisy {
                    (r.range_i64(-40, 40) as f64) * 0.125
                } else {
                    0.0
                };
                samples.push((t, intercept + slope * (t - BASE_S) as f64 + noise));
            }
            let offset_s = match r.next_usize(6) {
                0 => 30,
                1 => 120,
                2 => -15,
                3 => 60,
                4 => -30,
                _ => r.range_i64(-60, 180),
            };
            let window_s = *r.choose(&[60i64, 120, 180, 300]);
            let horizon = match r.next_usize(5) {
                0 => 60.0,
                1 => 300.0,
                2 => -30.0,
                3 => 0.0,
                _ => (r.range_i64(-120, 480) as f64) * 0.5,
            };
            let t0 = samples[0].0;
            let t1 = samples.last().unwrap().0;
            let adj_start_s = r.range_i64(t0 + 25, (t1 - 10).max(t0 + 25));
            let step_s = *r.choose(&[10i64, 15, 30]);
            let steps = r.range_u64(2, 6) as usize;
            Case {
                samples,
                window_s,
                offset_s,
                horizon,
                adj_start_s,
                step_s,
                steps,
            }
        };
        let shrink = |c: &Case| {
            let mut out = Vec::new();
            for s in shrink_u64(c.steps.saturating_sub(1) as u64) {
                let mut n = c.clone();
                n.steps = 1 + s as usize;
                out.push(n);
            }
            for h in shrink_f64(c.horizon) {
                let mut n = c.clone();
                n.horizon = h;
                out.push(n);
            }
            for o in shrink_i64(c.offset_s) {
                let mut n = c.clone();
                n.offset_s = o;
                out.push(n);
            }
            for ss in shrink_vec(&c.samples, |&(t, v)| {
                shrink_f64(v).into_iter().map(|nv| (t, nv)).collect()
            }) {
                if ss.len() >= 2 && ss.windows(2).all(|w| w[0].0 < w[1].0) {
                    let mut n = c.clone();
                    n.samples = ss;
                    out.push(n);
                }
            }
            out
        };
        check(
            "b1_p1_predict_linear_offset",
            12,
            make,
            shrink,
            |c| -> Result<(), String> {
                let dir_b = tempfile::tempdir().map_err(|e| e.to_string())?;
                let dir_r = tempfile::tempdir().map_err(|e| e.to_string())?;
                let db_b = Database::open(Config {
                    data_dir: dir_b.path().into(),
                    expected_series: 8,
                    batch_queries: true,
                    ..Default::default()
                })
                .map_err(|e| e.to_string())?;
                let db_r = Database::open(Config {
                    data_dir: dir_r.path().into(),
                    expected_series: 8,
                    batch_queries: false,
                    ..Default::default()
                })
                .map_err(|e| e.to_string())?;
                let max_s = c.samples.last().map_or(BASE_S, |s| s.0);
                let now_ms = (max_s + 600) * 1000;
                let make_batch = || {
                    let mut b = Batch::default();
                    let k = b.key(&mut [(NAME, "m"), ("job", "p1")]).unwrap();
                    for &(ts_s, v) in &c.samples {
                        b.push(k, SampleRef::float(ts_s * 1000, v)).unwrap();
                    }
                    b
                };
                rt.block_on(async {
                    db_b.write_at(make_batch(), now_ms)
                        .await
                        .map_err(|e| e.to_string())?;
                    db_r.write_at(make_batch(), now_ms)
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok::<(), String>(())
                })?;
                let expr = if c.offset_s == 0 {
                    format!("predict_linear(m[{}s], {})", c.window_s, c.horizon)
                } else {
                    format!(
                        "predict_linear(m[{}s] offset {}s, {})",
                        c.window_s, c.offset_s, c.horizon
                    )
                };
                let start_s = c.adj_start_s + c.offset_s;
                let end_s = start_s + (c.steps.saturating_sub(1) as i64) * c.step_s;
                let (s_str, e_str, st_str) =
                    (start_s.to_string(), end_s.to_string(), c.step_s.to_string());
                let opts = [
                    ("start", s_str.as_str()),
                    ("end", e_str.as_str()),
                    ("step", st_str.as_str()),
                ]
                .into();
                let q_inst = Query::instant(&expr, start_s * 1000);
                let q_rng =
                    Query::from_http(&expr, &opts, true, now_ms, "").map_err(|e| e.to_string())?;
                let has_pts = |adj_t: i64| {
                    let lo = adj_t - c.window_s;
                    c.samples
                        .iter()
                        .filter(|&&(t, _)| t > lo && t <= adj_t)
                        .count()
                        >= 2
                };
                for stage in ["head", "checkpointed"] {
                    if stage == "checkpointed" {
                        rt.block_on(async {
                            db_b.checkpoint().await.map_err(|e| e.to_string())?;
                            db_r.checkpoint().await.map_err(|e| e.to_string())?;
                            Ok::<(), String>(())
                        })?;
                    }
                    for (kind, q) in [("instant", q_inst.clone()), ("range", q_rng.clone())] {
                        let sb_snap = db_b.snapshot();
                        let before = sb_snap.query_stats().batch_queries.load(Relaxed);
                        let (sb, bb) = evaluate(sb_snap, q.clone(), Arc::default())
                            .map_err(|e| e.to_string())?;
                        let after = db_b.snapshot().query_stats().batch_queries.load(Relaxed);
                        let (sr, br) = evaluate(db_r.snapshot(), q, Arc::default())
                            .map_err(|e| e.to_string())?;
                        if after <= before {
                            return Err(format!(
                                "{stage}/{kind}: batch_queries did not increment ({before}->{after}) for `{expr}`"
                            ));
                        }
                        if sb != 200 || sr != 200 {
                            return Err(format!(
                                "{stage}/{kind}: status batch={sb} raw={sr} for `{expr}`"
                            ));
                        }
                        let vb: serde_json::Value =
                            serde_json::from_slice(&bb).map_err(|e| e.to_string())?;
                        let vr: serde_json::Value =
                            serde_json::from_slice(&br).map_err(|e| e.to_string())?;
                        if vb != vr {
                            return Err(format!(
                                "{stage}/{kind}: 0-ULP mismatch for `{expr}`:\n batch={vb}\n raw={vr}"
                            ));
                        }
                        if kind == "instant"
                            && has_pts(c.adj_start_s)
                            && vb["data"]["result"].as_array().is_none_or(Vec::is_empty)
                        {
                            return Err(format!(
                                "{stage}/instant: empty result despite >=2 points for `{expr}`"
                            ));
                        }
                    }
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_b3_p7_morsel_strict_query_memory_mib_under_parallel_load() {
        use zm_core::prop::{check, shrink_u64};
        #[derive(Clone, Debug)]
        struct MemCase {
            n_series: usize,
            steps: usize,
            n_samples: usize,
            expr_idx: usize,
            checkpoint: bool,
        }
        const EXPRS: [&str; 5] = [
            "m",
            "last_over_time(m[5m])",
            "avg_over_time(m[5m])",
            "rate(m[5m])",
            "sum by (s) (m)",
        ];
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let make = |r: &mut zm_core::prop::Rng| MemCase {
            n_series: r.range_u64(2_200, 2_500) as usize,
            steps: r.range_u64(110, 150) as usize,
            n_samples: r.range_u64(3, 5) as usize,
            expr_idx: r.next_usize(EXPRS.len()),
            checkpoint: r.bool(),
        };
        let shrink = |c: &MemCase| {
            let mut out = Vec::new();
            for d in shrink_u64((c.n_series - 2_200) as u64) {
                let mut n = c.clone();
                n.n_series = 2_200 + d as usize;
                out.push(n);
            }
            for d in shrink_u64((c.steps - 110) as u64) {
                let mut n = c.clone();
                n.steps = 110 + d as usize;
                out.push(n);
            }
            for d in shrink_u64((c.n_samples - 3) as u64) {
                let mut n = c.clone();
                n.n_samples = 3 + d as usize;
                out.push(n);
            }
            for e in shrink_u64(c.expr_idx as u64) {
                let mut n = c.clone();
                n.expr_idx = e as usize;
                out.push(n);
            }
            if c.checkpoint {
                let mut n = c.clone();
                n.checkpoint = false;
                out.push(n);
            }
            out
        };
        check(
            "b3_p7_morsel_memory_limit",
            6,
            make,
            shrink,
            |c| -> Result<(), String> {
                let base_s = 1_704_067_200i64;
                let now_ms = (base_s + 600) * 1000;
                let open_and_seed =
                    |batch_queries: bool| -> Result<(tempfile::TempDir, Database), String> {
                        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
                        let db = Database::open(Config {
                            data_dir: dir.path().into(),
                            expected_series: c.n_series,
                            query_memory_mib: 1,
                            batch_queries,
                            ..Default::default()
                        })
                        .map_err(|e| e.to_string())?;
                        let mut b = Batch::default();
                        for i in 0..c.n_series {
                            let s = format!("s{i:04}");
                            let g = format!("g{}", i % 8);
                            let k = b.key(&mut [(NAME, "m"), ("s", &s), ("g", &g)]).unwrap();
                            for j in 0..c.n_samples {
                                let ts = (base_s + (j as i64) * 15) * 1000;
                                b.push(k, SampleRef::float(ts, (j + 1) as f64 * 10.0))
                                    .unwrap();
                            }
                        }
                        rt.block_on(async {
                            db.write_at(b, now_ms).await.map_err(|e| e.to_string())?;
                            if c.checkpoint {
                                db.checkpoint().await.map_err(|e| e.to_string())?;
                            }
                            Ok::<(), String>(())
                        })?;
                        Ok((dir, db))
                    };
                let (_dir_b, db_b) = open_and_seed(true)?;
                let (_dir_r, db_r) = open_and_seed(false)?;
                let expr = EXPRS[c.expr_idx];
                let start_s = base_s + (c.n_samples as i64) * 15;
                let end_s = start_s + (c.steps as i64 - 1);
                let (s_str, e_str) = (start_s.to_string(), end_s.to_string());
                let opts = [
                    ("start", s_str.as_str()),
                    ("end", e_str.as_str()),
                    ("step", "1"),
                ]
                .into();
                for (mode, db) in [("batch_spans", &db_b), ("detailed_rows", &db_r)] {
                    let q = Query::from_http(expr, &opts, true, now_ms, "")
                        .map_err(|e| e.to_string())?;
                    let profile = q.profile.clone();
                    let res = evaluate(db.snapshot(), q, Arc::default());
                    let used = profile.selected_bytes.load(Relaxed);
                    if used > (1 << 20) {
                        return Err(format!(
                            "{mode} `{expr}` exceeded 1 MiB cap: selected_bytes={used}"
                        ));
                    }
                    match res {
                        Ok((200, _)) => {
                            return Err(format!(
                                "{mode} `{expr}` succeeded (200) on oversized query ({} series x {} steps, selected_bytes={used})",
                                c.n_series, c.steps
                            ));
                        }
                        Ok((422, body)) => {
                            let txt = String::from_utf8_lossy(&body).to_ascii_lowercase();
                            if !txt.contains("memory") {
                                return Err(format!(
                                    "{mode} `{expr}` 422 without memory error: {txt}"
                                ));
                            }
                        }
                        Ok((code, body)) => {
                            return Err(format!(
                                "{mode} `{expr}` unexpected status {code}: {}",
                                String::from_utf8_lossy(&body)
                            ));
                        }
                        Err(e) => {
                            let msg = e.to_string().to_ascii_lowercase();
                            if !msg.contains("memory") {
                                return Err(format!(
                                    "{mode} `{expr}` Err without memory error: {msg}"
                                ));
                            }
                        }
                    }
                }
                // P0-2 invariant: low-cardinality streaming aggregation (`sum by (g) (m)`, 8 groups)
                // fits cleanly inside 1 MiB once transient wave bytes are refunded, and matches
                // bit-for-bit across `batch_spans` and `detailed_rows` with peak `selected_bytes <= 1 MiB`.
                let q_ok_b = Query::from_http("sum by (g) (m)", &opts, true, now_ms, "")
                    .map_err(|e| e.to_string())?;
                let prof_b = q_ok_b.profile.clone();
                let (sb, bb) =
                    evaluate(db_b.snapshot(), q_ok_b, Arc::default()).map_err(|e| e.to_string())?;
                let q_ok_r = Query::from_http("sum by (g) (m)", &opts, true, now_ms, "")
                    .map_err(|e| e.to_string())?;
                let prof_r = q_ok_r.profile.clone();
                let (sr, br) =
                    evaluate(db_r.snapshot(), q_ok_r, Arc::default()).map_err(|e| e.to_string())?;
                if sb != 200 || sr != 200 {
                    return Err(format!(
                        "streaming low-card `sum by (g) (m)` failed: batch={sb} raw={sr}"
                    ));
                }
                if prof_b.selected_bytes.load(Relaxed) > (1 << 20)
                    || prof_r.selected_bytes.load(Relaxed) > (1 << 20)
                {
                    return Err(format!(
                        "streaming `sum by (g) (m)` exceeded 1 MiB cap: batch={} raw={}",
                        prof_b.selected_bytes.load(Relaxed),
                        prof_r.selected_bytes.load(Relaxed)
                    ));
                }
                let vb: serde_json::Value =
                    serde_json::from_slice(&bb).map_err(|e| e.to_string())?;
                let vr: serde_json::Value =
                    serde_json::from_slice(&br).map_err(|e| e.to_string())?;
                if vb != vr {
                    return Err(format!(
                        "streaming `sum by (g) (m)` 0-ULP mismatch:\n batch={vb}\n raw={vr}"
                    ));
                }
                Ok(())
            },
        );
    }

    #[tokio::test]
    async fn p0_2_streaming_fused_agg_long_horizon_and_native_hist_tight_budget() {
        use prost::Message;
        #[derive(Clone, PartialEq, Message)]
        struct PbSpan {
            #[prost(sint32, tag = "1")]
            offset: i32,
            #[prost(uint32, tag = "2")]
            length: u32,
        }
        #[derive(Clone, PartialEq, Message)]
        struct PbHist {
            #[prost(double, tag = "2")]
            count_float: f64,
            #[prost(double, tag = "3")]
            sum: f64,
            #[prost(sint32, tag = "4")]
            schema: i32,
            #[prost(double, tag = "5")]
            zero_threshold: f64,
            #[prost(double, tag = "7")]
            zero_count_float: f64,
            #[prost(message, repeated, tag = "11")]
            positive_spans: Vec<PbSpan>,
            #[prost(double, repeated, tag = "13")]
            positive_counts: Vec<f64>,
            #[prost(int32, tag = "14")]
            reset_hint: i32,
        }

        let dir_tight = tempfile::tempdir().unwrap();
        let dir_ref = tempfile::tempdir().unwrap();
        // 4 MiB tight budget vs 256 MiB reference: cumulative unrefunded bytes > 16 MiB!
        let db_tight = Database::open(Config {
            data_dir: dir_tight.path().into(),
            expected_series: 2_500,
            query_memory_mib: 4,
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();
        let db_ref = Database::open(Config {
            data_dir: dir_ref.path().into(),
            expected_series: 2_500,
            query_memory_mib: 256,
            batch_queries: false,
            ..Default::default()
        })
        .unwrap();

        let base = 1_704_067_200_000i64;
        let step_ms = 60_000i64;
        let seed_float = |db: &Database| {
            let mut b = Batch::default();
            for i in 0..1_200usize {
                let pod = format!("pod-{i:04}");
                let svc = format!("svc-{:02}", i % 10);
                let k = b
                    .key(&mut [(NAME, "long_req_total"), ("pod", &pod), ("service", &svc)])
                    .unwrap();
                for s in 0..220i64 {
                    let v = (s as f64) * ((i % 7 + 1) as f64) * 3.0 + (i as f64) * 0.5;
                    b.push(k, SampleRef::float(base + s * step_ms, v)).unwrap();
                }
            }
            let _ = db;
            b
        };
        let seed_hist = || {
            let mut b = Batch::default();
            for i in 0..400usize {
                let pod = format!("hpod-{i:04}");
                let svc = format!("svc-{:02}", i % 8);
                let k = b
                    .key(&mut [(NAME, "nh_dur_seconds"), ("pod", &pod), ("service", &svc)])
                    .unwrap();
                for s in 0..24i64 {
                    let mult = (s + 1) as f64;
                    let buckets: Vec<f64> = (0..32)
                        .map(|bi| mult * ((bi + (i % 5) + 1) as f64))
                        .collect();
                    let count: f64 = buckets.iter().sum::<f64>() + mult;
                    let h = PbHist {
                        count_float: count,
                        sum: count * 0.25,
                        schema: 3,
                        zero_threshold: 1e-6,
                        zero_count_float: mult,
                        positive_spans: vec![PbSpan {
                            offset: -4,
                            length: 32,
                        }],
                        positive_counts: buckets,
                        reset_hint: 0,
                    };
                    let hb = h.encode_to_vec();
                    b.push_timed(
                        k,
                        base + s * step_ms,
                        h.sum,
                        0,
                        0,
                        crate::model::HISTOGRAM,
                        &hb,
                    )
                    .unwrap();
                }
            }
            b
        };
        let now_ms = base + 230 * step_ms;
        db_tight
            .write_at(seed_float(&db_tight), now_ms)
            .await
            .unwrap();
        db_ref.write_at(seed_float(&db_ref), now_ms).await.unwrap();
        db_tight.write_at(seed_hist(), now_ms).await.unwrap();
        db_ref.write_at(seed_hist(), now_ms).await.unwrap();
        db_tight.checkpoint().await.unwrap();
        db_ref.checkpoint().await.unwrap();

        // 1. Long-horizon 200-step float streaming agg (1,200 series x 200 steps -> 10 services)
        //    succeeds cleanly under 4 MiB tight budget and matches reference 0-ULP!
        let s_f = ((base + 10 * step_ms) / 1000).to_string();
        let e_f = ((base + 209 * step_ms) / 1000).to_string();
        let opts_f = [
            ("start", s_f.as_str()),
            ("end", e_f.as_str()),
            ("step", "60"),
        ]
        .into();
        let q_f = Query::from_http(
            "sum by (service) (rate(long_req_total[5m]))",
            &opts_f,
            true,
            now_ms,
            "",
        )
        .unwrap();
        let pf = q_f.profile.clone();
        let (st_t, body_t) = evaluate(db_tight.snapshot(), q_f.clone(), Arc::default()).unwrap();
        let (st_r, body_r) = evaluate(db_ref.snapshot(), q_f, Arc::default()).unwrap();
        assert_eq!(st_t, 200, "{}", String::from_utf8_lossy(&body_t));
        assert_eq!(st_r, 200);
        assert!(
            pf.selected_bytes.load(Relaxed) <= (4 << 20),
            "exceeded 4 MiB: {}",
            pf.selected_bytes.load(Relaxed)
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body_t).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&body_r).unwrap()
        );

        // 2. High-cardinality retained output (`sum by (pod)` -> 1,200 groups x 200 steps ~4.8 MiB)
        //    MUST STILL strictly fail with 422 Memory under 4 MiB budget!
        let q_oom = Query::from_http(
            "sum by (pod) (rate(long_req_total[5m]))",
            &opts_f,
            true,
            now_ms,
            "",
        )
        .unwrap();
        let p_oom = q_oom.profile.clone();
        let (st_oom, body_oom) = evaluate(db_tight.snapshot(), q_oom, Arc::default()).unwrap();
        assert_eq!(st_oom, 422, "{}", String::from_utf8_lossy(&body_oom));
        assert!(
            String::from_utf8_lossy(&body_oom)
                .to_ascii_lowercase()
                .contains("memory")
        );
        assert!(p_oom.selected_bytes.load(Relaxed) <= (4 << 20));

        // 3. Multi-step native histogram streaming agg (`histogram_quantile`, `histogram_avg`,
        //    `histogram_fraction`) succeeds under tight 4 MiB budget and matches reference 0-ULP!
        let s_h = ((base + 5 * step_ms) / 1000).to_string();
        let e_h = ((base + 23 * step_ms) / 1000).to_string();
        let opts_h = [
            ("start", s_h.as_str()),
            ("end", e_h.as_str()),
            ("step", "60"),
        ]
        .into();
        for expr in [
            "histogram_quantile(0.99, sum by (service) (rate(nh_dur_seconds[5m])))",
            "histogram_avg(sum by (service) (rate(nh_dur_seconds[5m])))",
            "histogram_fraction(0.0, 0.5, sum by (service) (rate(nh_dur_seconds[5m])))",
            "histogram_quantile(0.95, sum(rate(nh_dur_seconds[5m])))",
        ] {
            let q = Query::from_http(expr, &opts_h, true, now_ms, "").unwrap();
            let ph = q.profile.clone();
            let (st1, b1) = evaluate(db_tight.snapshot(), q.clone(), Arc::default()).unwrap();
            let (st2, b2) = evaluate(db_ref.snapshot(), q, Arc::default()).unwrap();
            assert_eq!(st1, 200, "{expr}: {}", String::from_utf8_lossy(&b1));
            assert_eq!(st2, 200);
            assert!(
                ph.selected_bytes.load(Relaxed) <= (4 << 20),
                "{expr} exceeded 4 MiB: {}",
                ph.selected_bytes.load(Relaxed)
            );
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&b1).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&b2).unwrap(),
                "native histogram 0-ULP mismatch on `{expr}`"
            );
        }
    }

    #[tokio::test]
    async fn p1_7_stats_all_uses_float_spans_and_matches_exact_sample_stats() {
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

        let base = 1_704_067_200_000i64;
        let step_ms = 15_000i64;
        let seed = || {
            let mut b = Batch::default();
            // 100 live series + 50 dead (older) series to verify exact `seriesTouched` parity!
            for i in 0..150usize {
                let pod = format!("p-{i:03}");
                let svc = format!("s-{}", i % 5);
                let k = b
                    .key(&mut [(NAME, "st_req_total"), ("pod", &pod), ("service", &svc)])
                    .unwrap();
                if i < 100 {
                    for s in 0..20i64 {
                        b.push(
                            k,
                            SampleRef::float(base + s * step_ms, ((s + 1) * (i as i64 + 1)) as f64),
                        )
                        .unwrap();
                    }
                } else {
                    // Dead series strictly before the query window
                    b.push(k, SampleRef::float(base - 3_600_000, 1.0)).unwrap();
                }
            }
            b
        };
        let now_ms = base + 25 * step_ms;
        db_b.write_at(seed(), now_ms).await.unwrap();
        db_r.write_at(seed(), now_ms).await.unwrap();
        db_b.checkpoint().await.unwrap();
        db_r.checkpoint().await.unwrap();

        let start_s = ((base + 5 * step_ms) / 1000).to_string();
        let end_s = ((base + 19 * step_ms) / 1000).to_string();
        let opts = [
            ("start", start_s.as_str()),
            ("end", end_s.as_str()),
            ("step", "15"),
        ]
        .into();

        let strip_timings = |v: &mut serde_json::Value| {
            if let Some(t) = v
                .get_mut("data")
                .and_then(|d| d.get_mut("stats"))
                .and_then(|s| s.get_mut("timings"))
                .and_then(|t| t.as_object_mut())
            {
                for val in t.values_mut() {
                    *val = serde_json::json!(0);
                }
            }
        };

        for (expr, range, exact_peak) in [
            ("st_req_total", false, true),
            ("st_req_total", true, true),
            ("rate(st_req_total[1m])", false, true),
            ("rate(st_req_total[1m])", true, true),
            ("avg_over_time(st_req_total[2m])", true, true),
            ("sum by (service) (rate(st_req_total[1m]))", false, false),
            ("sum by (service) (rate(st_req_total[1m]))", true, false),
            ("topk(5, rate(st_req_total[1m]))", true, false),
        ] {
            let before = db_b.snapshot().query_stats().batch_queries.load(Relaxed);
            let q = if range {
                Query::from_http(expr, &opts, true, now_ms, "all").unwrap()
            } else {
                let ts_s = ((base + 19 * step_ms) / 1000).to_string();
                let iopts = [("time", ts_s.as_str())].into();
                Query::from_http(expr, &iopts, false, now_ms, "all").unwrap()
            };
            let (sb, bb) = evaluate(db_b.snapshot(), q.clone(), Arc::default()).unwrap();
            let after = db_b.snapshot().query_stats().batch_queries.load(Relaxed);
            let (sr, br) = evaluate(db_r.snapshot(), q, Arc::default()).unwrap();
            assert_eq!(sb, 200);
            assert_eq!(sr, 200);
            assert!(
                after > before,
                "stats=all MUST hit float_spans on `{expr}` (range={range}): {before}->{after}"
            );
            let mut vb: serde_json::Value = serde_json::from_slice(&bb).unwrap();
            let mut vr: serde_json::Value = serde_json::from_slice(&br).unwrap();
            strip_timings(&mut vb);
            strip_timings(&mut vr);
            assert_eq!(
                vb["data"]["result"], vr["data"]["result"],
                "result mismatch under stats=all on `{expr}`"
            );
            let sb_samples = &vb["data"]["stats"]["samples"];
            let sr_samples = &vr["data"]["stats"]["samples"];
            assert_eq!(
                sb_samples["totalQueryableSamples"], sr_samples["totalQueryableSamples"],
                "totalQueryableSamples mismatch on `{expr}` (range={range})"
            );
            assert_eq!(
                sb_samples["samplesRead"], sr_samples["samplesRead"],
                "samplesRead mismatch on `{expr}` (range={range})"
            );
            assert_eq!(
                sb_samples["seriesTouched"], sr_samples["seriesTouched"],
                "seriesTouched mismatch on `{expr}` (range={range})"
            );
            assert_eq!(sb_samples["seriesTouched"], 100);
            if exact_peak {
                assert_eq!(
                    sb_samples["peakSamples"], sr_samples["peakSamples"],
                    "peakSamples mismatch on `{expr}` (range={range})"
                );
            }
        }
    }

    #[tokio::test]
    async fn p1_8_parallel_operators_fused_topk_and_large_json_sort_parity() {
        let dir_b = tempfile::tempdir().unwrap();
        let dir_r = tempfile::tempdir().unwrap();
        let db_b = Database::open(Config {
            data_dir: dir_b.path().into(),
            expected_series: 6_000,
            batch_queries: true,
            ..Default::default()
        })
        .unwrap();
        let db_r = Database::open(Config {
            data_dir: dir_r.path().into(),
            expected_series: 6_000,
            batch_queries: false,
            ..Default::default()
        })
        .unwrap();

        let base = 1_704_067_200_000i64;
        let step_ms = 15_000i64;
        // 2,500 series (>= 2,048 parallel thresholds across label_replace, join, par_sort, topk, quantile)
        let seed = || {
            let mut b = Batch::default();
            for i in 0..2_500usize {
                let pod = format!("pod-app-{i:04}");
                let grp = format!("g-{:02}", i % 10);
                let zone = format!("z-{}", i % 3);
                let k = b
                    .key(&mut [
                        (NAME, "p18_cpu_total"),
                        ("grp", &grp),
                        ("pod", &pod),
                        ("zone", &zone),
                    ])
                    .unwrap();
                let team = format!("team-{}", i % 7);
                let owner = format!("owner-{}", i % 11);
                let ki = b
                    .key(&mut [
                        (NAME, "p18_pod_info"),
                        ("owner", &owner),
                        ("pod", &pod),
                        ("team", &team),
                    ])
                    .unwrap();
                for s in 0..16i64 {
                    // Intentional value ties (`i % 50`) to exercise canonical-key tie-breaking in topk/bottomk!
                    let v = (s as f64) * (((i % 50) + 1) as f64) * 2.5 + (i % 13) as f64;
                    b.push(k, SampleRef::float(base + s * step_ms, v)).unwrap();
                    b.push(ki, SampleRef::float(base + s * step_ms, 1.0))
                        .unwrap();
                }
            }
            b
        };
        let now_ms = base + 20 * step_ms;
        db_b.write_at(seed(), now_ms).await.unwrap();
        db_r.write_at(seed(), now_ms).await.unwrap();
        db_b.checkpoint().await.unwrap();
        db_r.checkpoint().await.unwrap();

        let start_s = ((base + 4 * step_ms) / 1000).to_string();
        let end_s = ((base + 15 * step_ms) / 1000).to_string();
        let opts = [
            ("start", start_s.as_str()),
            ("end", end_s.as_str()),
            ("step", "15"),
        ]
        .into();

        let queries = [
            // Fused streaming topk/bottomk (instant + 12-step range, with ties & grouped)
            ("topk(10, rate(p18_cpu_total[1m]))", false),
            ("topk(10, rate(p18_cpu_total[1m]))", true),
            ("bottomk(10, p18_cpu_total)", false),
            ("bottomk(10, p18_cpu_total)", true),
            ("topk by (zone) (5, rate(p18_cpu_total[1m]))", false),
            ("topk by (zone) (5, rate(p18_cpu_total[1m]))", true),
            // B6 invariant: topk(0, ...) still evaluates cleanly
            ("topk(0, rate(p18_cpu_total[1m]))", true),
            // Ungrouped global quantile/stddev/sum (ng == 1, 12 steps >= 8)
            ("quantile(0.95, rate(p18_cpu_total[1m]))", true),
            ("stddev(rate(p18_cpu_total[1m]))", true),
            ("sum(rate(p18_cpu_total[1m]))", true),
            // Parallel label_replace (unique pod -> adaptive cache skip; low-card grp -> cache hit) + label_join
            (
                r#"sum by (short) (label_replace(p18_cpu_total, "short", "$1", "pod", "pod-app-(.*)"))"#,
                false,
            ),
            (
                r#"sum by (g2) (label_replace(p18_cpu_total, "g2", "grp_$1", "grp", "g-(.*)"))"#,
                true,
            ),
            (
                r#"sum by (gz) (label_join(p18_cpu_total, "gz", ":", "grp", "zone"))"#,
                true,
            ),
            // Parallel join group_left with multiple included labels + large-output parallel JSON sort
            (
                "rate(p18_cpu_total[1m]) * on(pod) group_left(team, owner) p18_pod_info",
                true,
            ),
            // Large 2,500-series range output exercising par_sort_unstable_by in format.rs
            ("rate(p18_cpu_total[1m])", true),
        ];

        for (expr, is_range) in queries {
            let q = if is_range {
                Query::from_http(expr, &opts, true, now_ms, "").unwrap()
            } else {
                Query::instant(expr, base + 15 * step_ms)
            };
            let (sb, bb) = evaluate(db_b.snapshot(), q.clone(), Arc::default()).unwrap();
            let (sr, br) = evaluate(db_r.snapshot(), q, Arc::default()).unwrap();
            assert_eq!(sb, sr, "status mismatch on `{expr}` (range={is_range})");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bb).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&br).unwrap(),
                "0-ULP mismatch on `{expr}` (range={is_range})"
            );
        }
    }
}

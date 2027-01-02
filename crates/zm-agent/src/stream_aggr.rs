//! Edge stream aggregation, deduplication, and per-metric/per-label cardinality isolation.

use crate::config::{AgentCardinalityConfig, StreamAggrConfig, StreamAggrOutput};
use crate::model::{
    AgentBatch, Label, SeriesSample, fingerprint, get_label, metric_name, normalize_labels,
    set_label,
};
use crate::relabel::compile_anchored_regex;
use anyhow::{Context, Result, bail, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::Mutex;
use regex::Regex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use xxhash_rust::xxh3::xxh3_64;

/// Hard upper bound on active aggregation groups per rule to prevent OOM on unbounded cardinality.
pub const DEFAULT_MAX_AGGR_GROUPS: usize = 250_000;
/// Hard upper bound on stored raw samples per quantile group before deterministic reservoir sampling.
const MAX_QUANTILE_SAMPLES_PER_GROUP: usize = 65_536;
/// Default cap on tracked series entries in [`Deduplicator`].
pub const DEFAULT_MAX_DEDUP_ENTRIES: usize = 500_000;

/// Statistics returned from [`StreamAggregator::ingest`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamAggrIngestStats {
    pub matched_samples: u64,
    pub dropped_input_samples: u64,
    pub overflow_dropped_samples: u64,
}

#[derive(Debug, Clone)]
enum LabelMatcherOp {
    Eq(String),
    Neq(String),
    Regex(Regex),
    NotRegex(Regex),
}

#[derive(Debug, Clone)]
struct LabelMatcher {
    name: String,
    op: LabelMatcherOp,
}

#[derive(Debug, Clone)]
enum RuleMatcher {
    All,
    MetricRegex(Regex),
    Selector(Vec<LabelMatcher>),
}

impl RuleMatcher {
    fn compile(expr: &str) -> Result<Self> {
        let s = expr.trim();
        if s.is_empty() {
            return Ok(Self::All);
        }
        if s.starts_with('{') || s.contains('{') {
            return Ok(Self::Selector(parse_selector(s)?));
        }
        let re = compile_anchored_regex(s)?;
        Ok(Self::MetricRegex(re))
    }

    fn matches(&self, labels: &[Label]) -> bool {
        match self {
            Self::All => true,
            Self::MetricRegex(re) => metric_name(labels).is_some_and(|n| re.is_match(n)),
            Self::Selector(ms) => ms.iter().all(|m| {
                let v = get_label(labels, &m.name).unwrap_or("");
                match &m.op {
                    LabelMatcherOp::Eq(exp) => v == exp,
                    LabelMatcherOp::Neq(exp) => v != exp,
                    LabelMatcherOp::Regex(re) => re.is_match(v),
                    LabelMatcherOp::NotRegex(re) => !re.is_match(v),
                }
            }),
        }
    }
}

/// Validate a `stream_aggr` match expression (empty, metric regex, or PromQL selector).
pub fn validate_match_expr(expr: &str) -> Result<()> {
    RuleMatcher::compile(expr).map(|_| ())
}

fn parse_selector(raw: &str) -> Result<Vec<LabelMatcher>> {
    let s = raw.trim();
    let brace_pos = s
        .find('{')
        .context("expected '{' in stream_aggr selector")?;
    ensure!(s.ends_with('}'), "unclosed '{{' in stream_aggr selector");
    let metric_prefix = s[..brace_pos].trim();
    let inner = &s[brace_pos + 1..s.len() - 1];

    let mut matchers = Vec::new();
    if !metric_prefix.is_empty() {
        matchers.push(LabelMatcher {
            name: "__name__".to_owned(),
            op: LabelMatcherOp::Eq(metric_prefix.to_owned()),
        });
    }

    let bytes = inner.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let name_start = i;
        while i < bytes.len() && !matches!(bytes[i], b'=' | b'!' | b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
        }
        let name = inner[name_start..i].trim();
        ensure!(!name.is_empty(), "empty label name in selector {raw:?}");
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let op_str = if inner[i..].starts_with("=~") {
            i += 2;
            "=~"
        } else if inner[i..].starts_with("!~") {
            i += 2;
            "!~"
        } else if inner[i..].starts_with("!=") {
            i += 2;
            "!="
        } else if inner[i..].starts_with('=') {
            i += 1;
            "="
        } else {
            bail!("invalid matcher operator near {:?} in {raw:?}", &inner[i..]);
        };
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        ensure!(
            i < bytes.len() && (bytes[i] == b'"' || bytes[i] == b'`'),
            "expected quoted value for label {name:?} in {raw:?}"
        );
        let quote = bytes[i];
        i += 1;
        let mut val = String::new();
        let mut closed = false;
        while i < bytes.len() {
            let b = bytes[i];
            if quote == b'"' && b == b'\\' {
                ensure!(i + 1 < bytes.len(), "dangling escape in {raw:?}");
                let esc = bytes[i + 1];
                match esc {
                    b'n' => val.push('\n'),
                    b't' => val.push('\t'),
                    b'r' => val.push('\r'),
                    b'\\' => val.push('\\'),
                    b'"' => val.push('"'),
                    other => {
                        val.push('\\');
                        val.push(other as char);
                    }
                }
                i += 2;
                continue;
            }
            if b == quote {
                i += 1;
                closed = true;
                break;
            }
            let ch = inner[i..].chars().next().context("invalid UTF-8")?;
            val.push(ch);
            i += ch.len_utf8();
        }
        ensure!(closed, "unterminated string literal in {raw:?}");

        let op = match op_str {
            "=" => LabelMatcherOp::Eq(val),
            "!=" => LabelMatcherOp::Neq(val),
            "=~" => LabelMatcherOp::Regex(compile_anchored_regex(&val)?),
            "!~" => LabelMatcherOp::NotRegex(compile_anchored_regex(&val)?),
            _ => unreachable!(),
        };
        matchers.push(LabelMatcher {
            name: name.to_owned(),
            op,
        });
    }
    Ok(matchers)
}

#[derive(Debug, Default)]
struct CounterTrack {
    last_val: f64,
    last_ts_ms: i64,
}

#[derive(Debug)]
struct AggrGroupState {
    base_labels: Vec<Label>,
    sum: f64,
    count_samples: u64,
    min: f64,
    max: f64,
    series_seen: HashSet<u64>,
    quantile_samples: Vec<f64>,
    quantile_seen: u64,
    rng_state: u64,
    window_increase: f64,
    cumulative_total: f64,
    has_window_data: bool,
    last_update_ms: i64,
}

impl AggrGroupState {
    fn new(base_labels: Vec<Label>, seed: u64, now_ms: i64) -> Self {
        Self {
            base_labels,
            sum: 0.0,
            count_samples: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            series_seen: HashSet::new(),
            quantile_samples: Vec::new(),
            quantile_seen: 0,
            rng_state: seed ^ 0x9E37_79B9_7F4A_7C15,
            window_increase: 0.0,
            cumulative_total: 0.0,
            has_window_data: false,
            last_update_ms: now_ms,
        }
    }

    fn push_quantile_sample(&mut self, value: f64) {
        self.quantile_seen = self.quantile_seen.saturating_add(1);
        if self.quantile_samples.len() < MAX_QUANTILE_SAMPLES_PER_GROUP {
            self.quantile_samples.push(value);
        } else {
            // Deterministic Algorithm R reservoir sampling for bounded memory.
            self.rng_state = self
                .rng_state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let idx = (self.rng_state % self.quantile_seen) as usize;
            if idx < self.quantile_samples.len() {
                self.quantile_samples[idx] = value;
            }
        }
    }

    fn reset_window(&mut self) {
        self.sum = 0.0;
        self.count_samples = 0;
        self.min = f64::INFINITY;
        self.max = f64::NEG_INFINITY;
        self.series_seen.clear();
        self.quantile_samples.clear();
        self.quantile_seen = 0;
        self.window_increase = 0.0;
        self.has_window_data = false;
    }
}

struct RuleState {
    groups: HashMap<u64, AggrGroupState>,
    counters: HashMap<u64, CounterTrack>,
    next_flush_ms: Option<i64>,
}

struct CompiledStreamAggrRule {
    matcher: RuleMatcher,
    interval_ms: i64,
    by: HashSet<String>,
    without: HashSet<String>,
    has_by: bool,
    outputs: Vec<StreamAggrOutput>,
    drop_input: bool,
    keep_metric_names: bool,
    needs_series_set: bool,
    needs_quantiles: bool,
    needs_counters: bool,
    max_groups: usize,
    state: Mutex<RuleState>,
}

impl CompiledStreamAggrRule {
    fn compile(cfg: &StreamAggrConfig, max_groups: usize) -> Result<Self> {
        let matcher = RuleMatcher::compile(&cfg.match_expr)?;
        let interval_ms = i64::try_from(cfg.interval.as_millis())
            .context("stream_aggr interval exceeds i64 ms")?;
        ensure!(interval_ms > 0, "stream_aggr interval must be >= 1ms");
        ensure!(
            !cfg.outputs.is_empty(),
            "stream_aggr outputs must not be empty"
        );
        ensure!(
            cfg.by.is_empty() || cfg.without.is_empty(),
            "stream_aggr cannot specify both `by` and `without`"
        );

        let needs_series_set = cfg
            .outputs
            .iter()
            .any(|o| matches!(o, StreamAggrOutput::CountSeries));
        let needs_quantiles = cfg
            .outputs
            .iter()
            .any(|o| matches!(o, StreamAggrOutput::Quantiles(_)));
        let needs_counters = cfg
            .outputs
            .iter()
            .any(|o| matches!(o, StreamAggrOutput::Increase | StreamAggrOutput::Total));

        Ok(Self {
            matcher,
            interval_ms,
            by: cfg.by.iter().cloned().collect(),
            without: cfg.without.iter().cloned().collect(),
            has_by: !cfg.by.is_empty(),
            outputs: cfg.outputs.clone(),
            drop_input: cfg.drop_input,
            keep_metric_names: cfg.keep_metric_names,
            needs_series_set,
            needs_quantiles,
            needs_counters,
            max_groups: max_groups.max(1),
            state: Mutex::new(RuleState {
                groups: HashMap::new(),
                counters: HashMap::new(),
                next_flush_ms: None,
            }),
        })
    }

    fn group_labels(&self, input_labels: &[Label]) -> Vec<Label> {
        let mut out = Vec::with_capacity(input_labels.len());
        for l in input_labels {
            if l.name == "__name__" {
                out.push(l.clone());
                continue;
            }
            let keep = if self.has_by {
                self.by.contains(&l.name)
            } else if !self.without.is_empty() {
                !self.without.contains(&l.name)
            } else {
                // Neither `by` nor `without`: aggregate across all labels except `__name__`.
                false
            };
            if keep {
                out.push(l.clone());
            }
        }
        normalize_labels(&mut out);
        out
    }

    fn ingest_sample(&self, sample: &SeriesSample, series_fp: u64) -> bool {
        if sample.value.is_nan() {
            return true;
        }
        let group_labels = self.group_labels(&sample.labels);
        let group_fp = fingerprint(&group_labels);

        let mut st = self.state.lock();
        if st.next_flush_ms.is_none() {
            let aligned =
                (sample.ts_ms.div_euclid(self.interval_ms) + 1).saturating_mul(self.interval_ms);
            st.next_flush_ms = Some(aligned);
        }

        // Compute counter delta before borrowing `groups` mutably.
        let counter_delta = if self.needs_counters {
            match st.counters.get_mut(&series_fp) {
                Some(prev) => {
                    if sample.ts_ms >= prev.last_ts_ms {
                        let d = if sample.value >= prev.last_val {
                            sample.value - prev.last_val
                        } else {
                            // Counter reset detected.
                            sample.value.max(0.0)
                        };
                        prev.last_val = sample.value;
                        prev.last_ts_ms = sample.ts_ms;
                        d
                    } else {
                        0.0
                    }
                }
                None => {
                    if st.counters.len() < self.max_groups.saturating_mul(4) {
                        st.counters.insert(
                            series_fp,
                            CounterTrack {
                                last_val: sample.value,
                                last_ts_ms: sample.ts_ms,
                            },
                        );
                    }
                    0.0
                }
            }
        } else {
            0.0
        };

        let group = if let Some(g) = st.groups.get_mut(&group_fp) {
            g
        } else {
            if st.groups.len() >= self.max_groups {
                return false;
            }
            st.groups.insert(
                group_fp,
                AggrGroupState::new(group_labels, group_fp, sample.ts_ms),
            );
            // Inserted immediately above.
            match st.groups.get_mut(&group_fp) {
                Some(g) => g,
                None => return false,
            }
        };

        group.sum += sample.value;
        group.count_samples = group.count_samples.saturating_add(1);
        if sample.value < group.min {
            group.min = sample.value;
        }
        if sample.value > group.max {
            group.max = sample.value;
        }
        if self.needs_series_set {
            group.series_seen.insert(series_fp);
        }
        if self.needs_quantiles {
            group.push_quantile_sample(sample.value);
        }
        if self.needs_counters {
            group.window_increase += counter_delta;
            group.cumulative_total += counter_delta;
        }
        group.has_window_data = true;
        group.last_update_ms = group.last_update_ms.max(sample.ts_ms);
        true
    }

    fn flush(&self, now_ms: i64, force: bool, out: &mut AgentBatch) {
        let mut st = self.state.lock();
        if !force {
            match st.next_flush_ms {
                Some(due) if now_ms >= due => {
                    let next =
                        (now_ms.div_euclid(self.interval_ms) + 1).saturating_mul(self.interval_ms);
                    st.next_flush_ms = Some(next);
                }
                _ => return,
            }
        } else {
            let next = (now_ms.div_euclid(self.interval_ms) + 1).saturating_mul(self.interval_ms);
            st.next_flush_ms = Some(next);
        }

        let keep_name_exact = self.keep_metric_names && self.outputs.len() == 1;
        let stale_cutoff = now_ms.saturating_sub(self.interval_ms.saturating_mul(3));

        for group in st.groups.values_mut() {
            if !group.has_window_data {
                continue;
            }
            let base_metric = metric_name(&group.base_labels)
                .unwrap_or("unnamed")
                .to_owned();
            for output in &self.outputs {
                match output {
                    StreamAggrOutput::Quantiles(phis) => {
                        let mut sorted = group.quantile_samples.clone();
                        sorted.sort_by(f64::total_cmp);
                        let mname = if keep_name_exact {
                            base_metric.clone()
                        } else {
                            format!("{base_metric}:{}", output.suffix())
                        };
                        for &phi in phis {
                            let qval = compute_quantile(&sorted, phi);
                            let mut labels = group.base_labels.clone();
                            set_label(&mut labels, "__name__", mname.clone());
                            set_label(&mut labels, "quantile", format!("{phi}"));
                            normalize_labels(&mut labels);
                            out.samples.push(SeriesSample {
                                labels,
                                value: qval,
                                ts_ms: now_ms,
                                start_ts_ms: 0,
                            });
                        }
                    }
                    other => {
                        let val = match other {
                            StreamAggrOutput::SumSamples => group.sum,
                            StreamAggrOutput::Avg => {
                                if group.count_samples > 0 {
                                    group.sum / (group.count_samples as f64)
                                } else {
                                    0.0
                                }
                            }
                            StreamAggrOutput::Min => group.min,
                            StreamAggrOutput::Max => group.max,
                            StreamAggrOutput::CountSamples => group.count_samples as f64,
                            StreamAggrOutput::CountSeries => group.series_seen.len() as f64,
                            StreamAggrOutput::Increase => group.window_increase,
                            StreamAggrOutput::Total => group.cumulative_total,
                            StreamAggrOutput::Quantiles(_) => unreachable!(),
                        };
                        let mname = if keep_name_exact {
                            base_metric.clone()
                        } else {
                            format!("{base_metric}:{}", other.suffix())
                        };
                        let mut labels = group.base_labels.clone();
                        set_label(&mut labels, "__name__", mname);
                        normalize_labels(&mut labels);
                        out.samples.push(SeriesSample {
                            labels,
                            value: val,
                            ts_ms: now_ms,
                            start_ts_ms: 0,
                        });
                    }
                }
            }
            group.reset_window();
        }

        // Sweep idle groups and stale counter trackers to keep memory bounded.
        let keep_totals = self
            .outputs
            .iter()
            .any(|o| matches!(o, StreamAggrOutput::Total));
        st.groups
            .retain(|_, g| g.has_window_data || (keep_totals && g.last_update_ms >= stale_cutoff));
        st.counters.retain(|_, c| c.last_ts_ms >= stale_cutoff);
    }
}

fn compute_quantile(sorted: &[f64], phi: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    if sorted.len() == 1 || phi <= 0.0 {
        return sorted[0];
    }
    if phi >= 1.0 {
        return sorted[sorted.len() - 1];
    }
    let rank = phi * ((sorted.len() - 1) as f64);
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        let frac = rank - (lo as f64);
        sorted[lo] + (sorted[hi] - sorted[lo]) * frac
    }
}

/// Multi-rule edge stream aggregator reducing cardinality before Remote Write.
pub struct StreamAggregator {
    rules: Vec<CompiledStreamAggrRule>,
}

impl StreamAggregator {
    pub fn new(configs: &[StreamAggrConfig]) -> Result<Self> {
        Self::with_max_groups(configs, DEFAULT_MAX_AGGR_GROUPS)
    }

    pub fn with_max_groups(configs: &[StreamAggrConfig], max_groups: usize) -> Result<Self> {
        let mut rules = Vec::with_capacity(configs.len());
        for (idx, cfg) in configs.iter().enumerate() {
            rules.push(
                CompiledStreamAggrRule::compile(cfg, max_groups)
                    .with_context(|| format!("stream_aggr[{idx}]"))?,
            );
        }
        Ok(Self { rules })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Ingest a batch through all rules. Samples matched by a rule with `drop_input: true`
    /// are suppressed from the returned passthrough batch; histograms, exemplars, and metadata pass through.
    pub fn ingest(&self, batch: AgentBatch) -> (AgentBatch, StreamAggrIngestStats) {
        if self.rules.is_empty() {
            return (batch, StreamAggrIngestStats::default());
        }
        let mut stats = StreamAggrIngestStats::default();
        let mut passthrough = AgentBatch {
            samples: Vec::with_capacity(batch.samples.len()),
            histograms: batch.histograms,
            exemplars: batch.exemplars,
            metadata: batch.metadata,
        };

        for sample in batch.samples {
            let mut matched_any = false;
            let mut drop_this = false;
            let mut fp_cache: Option<u64> = None;
            for rule in &self.rules {
                if rule.matcher.matches(&sample.labels) {
                    matched_any = true;
                    let fp = *fp_cache.get_or_insert_with(|| fingerprint(&sample.labels));
                    if !rule.ingest_sample(&sample, fp) {
                        stats.overflow_dropped_samples =
                            stats.overflow_dropped_samples.saturating_add(1);
                    }
                    if rule.drop_input {
                        drop_this = true;
                    }
                }
            }
            if matched_any {
                stats.matched_samples = stats.matched_samples.saturating_add(1);
            }
            if drop_this {
                stats.dropped_input_samples = stats.dropped_input_samples.saturating_add(1);
            } else {
                passthrough.samples.push(sample);
            }
        }
        (passthrough, stats)
    }

    /// Flush all rules whose aggregation window is due at `now_ms`.
    pub fn flush_due(&self, now_ms: i64) -> AgentBatch {
        let mut out = AgentBatch::new();
        for rule in &self.rules {
            rule.flush(now_ms, false, &mut out);
        }
        out
    }

    /// Force flush all rules immediately at `now_ms` (e.g. on shutdown or deterministic testing).
    pub fn flush_all(&self, now_ms: i64) -> AgentBatch {
        let mut out = AgentBatch::new();
        for rule in &self.rules {
            rule.flush(now_ms, true, &mut out);
        }
        out
    }
}

/// Statistics returned by [`Deduplicator`] operations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DedupStats {
    pub dropped_samples: u64,
    pub active_entries: usize,
}

#[derive(Debug)]
struct PendingDedupSample {
    bucket: i64,
    sample: SeriesSample,
}

#[derive(Debug, Default)]
struct DedupInner {
    pending: HashMap<u64, PendingDedupSample>,
    last_emitted_bucket: HashMap<u64, i64>,
    dropped_samples: u64,
}

/// Edge sample deduplicator (`dedup_min_scrape_interval`) keeping the latest sample
/// per `(series_hash, bucket)` with bounded map capacity and periodic stale-entry sweeps.
pub struct Deduplicator {
    interval_ms: i64,
    max_entries: usize,
    inner: Mutex<DedupInner>,
}

impl Deduplicator {
    pub fn new(min_scrape_interval: Duration) -> Result<Self> {
        Self::with_max_entries(min_scrape_interval, DEFAULT_MAX_DEDUP_ENTRIES)
    }

    pub fn with_max_entries(min_scrape_interval: Duration, max_entries: usize) -> Result<Self> {
        let interval_ms = i64::try_from(min_scrape_interval.as_millis())
            .context("dedup_min_scrape_interval exceeds i64 ms")?;
        ensure!(interval_ms > 0, "dedup_min_scrape_interval must be >= 1ms");
        Ok(Self {
            interval_ms,
            max_entries: max_entries.max(1),
            inner: Mutex::new(DedupInner::default()),
        })
    }

    /// Ingest a batch into the deduplicator. Returns samples from completed buckets immediately
    /// (along with non-scalar histograms, exemplars, and metadata) plus count of deduplicated drops.
    pub fn ingest(&self, batch: AgentBatch) -> (AgentBatch, u64) {
        let mut st = self.inner.lock();
        let mut emitted = AgentBatch {
            samples: Vec::new(),
            histograms: batch.histograms,
            exemplars: batch.exemplars,
            metadata: batch.metadata,
        };
        let mut dropped = 0u64;

        for sample in batch.samples {
            let fp = fingerprint(&sample.labels);
            let bucket = sample.ts_ms.div_euclid(self.interval_ms);

            if let Some(entry) = st.pending.get_mut(&fp) {
                if bucket == entry.bucket {
                    if sample.ts_ms >= entry.sample.ts_ms {
                        entry.sample = sample;
                    }
                    dropped = dropped.saturating_add(1);
                } else if bucket > entry.bucket {
                    let prev = std::mem::replace(entry, PendingDedupSample { bucket, sample });
                    st.last_emitted_bucket.insert(fp, prev.bucket);
                    emitted.samples.push(prev.sample);
                } else {
                    // Older out-of-order bucket than active pending bucket: drop duplicate.
                    dropped = dropped.saturating_add(1);
                }
                continue;
            }

            if let Some(&last_b) = st.last_emitted_bucket.get(&fp)
                && bucket <= last_b
            {
                dropped = dropped.saturating_add(1);
                continue;
            }

            if st.pending.len() >= self.max_entries {
                // Evict oldest bucket entries cleanly to stay strictly bounded in memory.
                evict_oldest_dedup_entries(&mut st, &mut emitted.samples, self.max_entries / 10);
            }
            st.pending.insert(fp, PendingDedupSample { bucket, sample });
        }

        st.dropped_samples = st.dropped_samples.saturating_add(dropped);
        (emitted, dropped)
    }

    /// Emit all buffered buckets whose window has closed by `now_ms`, and sweep stale trackers.
    pub fn flush_due(&self, now_ms: i64) -> AgentBatch {
        let mut st = self.inner.lock();
        let mut out = AgentBatch::new();
        let current_bucket = now_ms.div_euclid(self.interval_ms);
        let stale_bucket = current_bucket.saturating_sub(4);

        let due_keys: Vec<u64> = st
            .pending
            .iter()
            .filter_map(|(&fp, entry)| {
                if entry.bucket < current_bucket {
                    Some(fp)
                } else {
                    None
                }
            })
            .collect();

        for fp in due_keys {
            if let Some(entry) = st.pending.remove(&fp) {
                st.last_emitted_bucket.insert(fp, entry.bucket);
                out.samples.push(entry.sample);
            }
        }
        st.last_emitted_bucket.retain(|_, &mut b| b >= stale_bucket);
        out
    }

    /// Flush every buffered sample regardless of bucket deadline (graceful shutdown / tests).
    pub fn flush_all(&self) -> AgentBatch {
        let mut guard = self.inner.lock();
        let st = &mut *guard;
        let mut out = AgentBatch::new();
        for (fp, entry) in st.pending.drain() {
            st.last_emitted_bucket.insert(fp, entry.bucket);
            out.samples.push(entry.sample);
        }
        out
    }

    pub fn stats(&self) -> DedupStats {
        let st = self.inner.lock();
        DedupStats {
            dropped_samples: st.dropped_samples,
            active_entries: st.pending.len(),
        }
    }
}

fn evict_oldest_dedup_entries(st: &mut DedupInner, emitted: &mut Vec<SeriesSample>, count: usize) {
    let target = count.max(1).min(st.pending.len());
    let mut keys: Vec<(i64, u64)> = st
        .pending
        .iter()
        .map(|(&fp, e)| (e.sample.ts_ms, fp))
        .collect();
    keys.select_nth_unstable(target - 1);
    for &(_, fp) in &keys[..target] {
        if let Some(entry) = st.pending.remove(&fp) {
            st.last_emitted_bucket.insert(fp, entry.bucket);
            emitted.push(entry.sample);
        }
    }
}

/// Statistics snapshot for [`CardinalityGuard`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CardinalityGuardStats {
    pub tracked_metrics: usize,
    pub tracked_series: usize,
    pub rejected_series_limit: u64,
    pub rejected_label_value_limit: u64,
}

#[derive(Debug, Default)]
struct CardinalityInner {
    series_by_metric: HashMap<String, HashSet<u64>>,
    values_by_label: HashMap<String, HashSet<u64>>,
    known_series: HashSet<u64>,
    rejected_series_limit: u64,
    rejected_label_value_limit: u64,
}

/// Decision returned when checking a series against [`CardinalityGuard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardinalityDecision {
    Allowed,
    RejectedSeriesPerMetric,
    RejectedValuesPerLabel,
}

/// Per-metric and per-label cardinality guard isolating runaway metrics without ever rejecting
/// already-registered series or healthy sibling metrics.
pub struct CardinalityGuard {
    enabled: AtomicBool,
    max_series_per_metric: usize,
    max_values_per_label: usize,
    inner: Mutex<CardinalityInner>,
}

impl CardinalityGuard {
    pub fn new(cfg: &AgentCardinalityConfig) -> Self {
        let enabled = cfg.max_series_per_metric > 0 || cfg.max_values_per_label > 0;
        Self {
            enabled: AtomicBool::new(enabled),
            max_series_per_metric: cfg.max_series_per_metric,
            max_values_per_label: cfg.max_values_per_label,
            inner: Mutex::new(CardinalityInner::default()),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[inline]
    fn check_and_record_locked(
        &self,
        st: &mut CardinalityInner,
        labels: &[Label],
    ) -> CardinalityDecision {
        let fp = fingerprint(labels);

        // Already registered series are ALWAYS admitted (multi-tenant isolation mandate).
        if st.known_series.contains(&fp) {
            return CardinalityDecision::Allowed;
        }

        let metric = metric_name(labels).unwrap_or("");

        // Phase 1: Pure validation before any mutation.
        if self.max_series_per_metric > 0 {
            let current = st.series_by_metric.get(metric).map_or(0, HashSet::len);
            if current >= self.max_series_per_metric {
                st.rejected_series_limit = st.rejected_series_limit.saturating_add(1);
                return CardinalityDecision::RejectedSeriesPerMetric;
            }
        }
        if self.max_values_per_label > 0 {
            for l in labels {
                if l.name == "__name__" || l.value.is_empty() {
                    continue;
                }
                let vh = xxh3_64(l.value.as_bytes());
                if let Some(vals) = st.values_by_label.get(&l.name)
                    && !vals.contains(&vh)
                    && vals.len() >= self.max_values_per_label
                {
                    st.rejected_label_value_limit = st.rejected_label_value_limit.saturating_add(1);
                    return CardinalityDecision::RejectedValuesPerLabel;
                }
            }
        }

        // Phase 2: Commit registration atomically.
        st.known_series.insert(fp);
        if self.max_series_per_metric > 0 {
            if let Some(set) = st.series_by_metric.get_mut(metric) {
                set.insert(fp);
            } else {
                let mut set = HashSet::new();
                set.insert(fp);
                st.series_by_metric.insert(metric.to_owned(), set);
            }
        }
        if self.max_values_per_label > 0 {
            for l in labels {
                if l.name == "__name__" || l.value.is_empty() {
                    continue;
                }
                let vh = xxh3_64(l.value.as_bytes());
                if let Some(set) = st.values_by_label.get_mut(&l.name) {
                    set.insert(vh);
                } else {
                    let mut set = HashSet::new();
                    set.insert(vh);
                    st.values_by_label.insert(l.name.clone(), set);
                }
            }
        }
        CardinalityDecision::Allowed
    }

    /// Check and register a single label set atomically (no state pollution on rejection).
    pub fn check_and_record(&self, labels: &[Label]) -> CardinalityDecision {
        if !self.is_enabled() {
            return CardinalityDecision::Allowed;
        }
        let mut st = self.inner.lock();
        self.check_and_record_locked(&mut st, labels)
    }

    /// Filter an entire [`AgentBatch`] in-place under a single mutex acquisition,
    /// returning `(rejected_series, rejected_label_values)`.
    pub fn filter_batch(&self, batch: &mut AgentBatch) -> (u64, u64) {
        if !self.is_enabled() || batch.is_empty() {
            return (0, 0);
        }
        let mut rej_series = 0u64;
        let mut rej_labels = 0u64;
        let mut st = self.inner.lock();

        batch
            .samples
            .retain(|s| match self.check_and_record_locked(&mut st, &s.labels) {
                CardinalityDecision::Allowed => true,
                CardinalityDecision::RejectedSeriesPerMetric => {
                    rej_series += 1;
                    false
                }
                CardinalityDecision::RejectedValuesPerLabel => {
                    rej_labels += 1;
                    false
                }
            });
        batch
            .histograms
            .retain(|h| match self.check_and_record_locked(&mut st, &h.labels) {
                CardinalityDecision::Allowed => true,
                CardinalityDecision::RejectedSeriesPerMetric => {
                    rej_series += 1;
                    false
                }
                CardinalityDecision::RejectedValuesPerLabel => {
                    rej_labels += 1;
                    false
                }
            });
        batch.exemplars.retain(
            |e| match self.check_and_record_locked(&mut st, &e.series_labels) {
                CardinalityDecision::Allowed => true,
                CardinalityDecision::RejectedSeriesPerMetric => {
                    rej_series += 1;
                    false
                }
                CardinalityDecision::RejectedValuesPerLabel => {
                    rej_labels += 1;
                    false
                }
            },
        );

        (rej_series, rej_labels)
    }

    pub fn stats(&self) -> CardinalityGuardStats {
        let st = self.inner.lock();
        CardinalityGuardStats {
            tracked_metrics: st.series_by_metric.len(),
            tracked_series: st.known_series.len(),
            rejected_series_limit: st.rejected_series_limit,
            rejected_label_value_limit: st.rejected_label_value_limit,
        }
    }

    pub fn reset(&self) {
        let mut st = self.inner.lock();
        st.series_by_metric.clear();
        st.values_by_label.clear();
        st.known_series.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_sample(metric: &str, extra: &[(&str, &str)], value: f64, ts_ms: i64) -> SeriesSample {
        let mut labels = vec![Label::new("__name__", metric)];
        for &(k, v) in extra {
            labels.push(Label::new(k, v));
        }
        normalize_labels(&mut labels);
        SeriesSample {
            labels,
            value,
            ts_ms,
            start_ts_ms: 0,
        }
    }

    #[test]
    fn stream_aggr_all_outputs_and_drop_input() {
        let cfg = StreamAggrConfig {
            match_expr: r#"{__name__=~"http_req_.*", env!="test"}"#.into(),
            interval: Duration::from_secs(10),
            by: vec!["job".into()],
            without: vec![],
            outputs: vec![
                StreamAggrOutput::SumSamples,
                StreamAggrOutput::Avg,
                StreamAggrOutput::Min,
                StreamAggrOutput::Max,
                StreamAggrOutput::CountSamples,
                StreamAggrOutput::CountSeries,
                StreamAggrOutput::Increase,
                StreamAggrOutput::Total,
                StreamAggrOutput::Quantiles(vec![0.5, 1.0]),
            ],
            drop_input: true,
            keep_metric_names: false,
        };
        let aggr = StreamAggregator::new(&[cfg]).unwrap();

        let mut batch = AgentBatch::new();
        // Series A: 10 -> 15 (delta +5)
        batch.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("pod", "a")],
            10.0,
            1_000,
        ));
        batch.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("pod", "a")],
            15.0,
            5_000,
        ));
        // Series B: 20 -> 5 (counter reset -> delta +5)
        batch.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("pod", "b")],
            20.0,
            2_000,
        ));
        batch.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("pod", "b")],
            5.0,
            6_000,
        ));
        // Unmatched metric passes through untouched.
        batch
            .samples
            .push(mk_sample("cpu_usage", &[("job", "api")], 0.5, 2_000));
        // Excluded env="test" passes through untouched.
        batch.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("env", "test")],
            99.0,
            3_000,
        ));

        let (pass, stats) = aggr.ingest(batch);
        assert_eq!(stats.matched_samples, 4);
        assert_eq!(stats.dropped_input_samples, 4);
        assert_eq!(pass.samples.len(), 2);

        // Before 10_000ms, flush_due emits nothing.
        assert!(aggr.flush_due(9_999).is_empty());

        let flushed = aggr.flush_due(10_000);
        let find = |name: &str| {
            flushed
                .samples
                .iter()
                .find(|s| metric_name(&s.labels) == Some(name))
                .map(|s| s.value)
        };
        assert_eq!(find("http_req_total:sum_samples"), Some(50.0));
        assert_eq!(find("http_req_total:avg"), Some(12.5));
        assert_eq!(find("http_req_total:min"), Some(5.0));
        assert_eq!(find("http_req_total:max"), Some(20.0));
        assert_eq!(find("http_req_total:count_samples"), Some(4.0));
        assert_eq!(find("http_req_total:count_series"), Some(2.0));
        assert_eq!(find("http_req_total:increase"), Some(10.0));
        assert_eq!(find("http_req_total:total"), Some(10.0));

        let q50 = flushed
            .samples
            .iter()
            .find(|s| {
                metric_name(&s.labels) == Some("http_req_total:quantiles")
                    && get_label(&s.labels, "quantile") == Some("0.5")
            })
            .unwrap();
        // Sorted samples: [5, 10, 15, 20] -> p50 = 12.5
        assert!((q50.value - 12.5).abs() < 1e-9);

        // Second window verifies `increase` resets while `total` accumulates!
        let mut batch2 = AgentBatch::new();
        batch2.samples.push(mk_sample(
            "http_req_total",
            &[("job", "api"), ("pod", "a")],
            22.0,
            12_000,
        ));
        aggr.ingest(batch2);
        let flushed2 = aggr.flush_all(20_000);
        let find2 = |name: &str| {
            flushed2
                .samples
                .iter()
                .find(|s| metric_name(&s.labels) == Some(name))
                .map(|s| s.value)
        };
        assert_eq!(find2("http_req_total:increase"), Some(7.0));
        assert_eq!(find2("http_req_total:total"), Some(17.0));
    }

    #[test]
    fn deduplicator_keeps_latest_per_bucket_and_sweeps() {
        let dedup = Deduplicator::new(Duration::from_secs(10)).unwrap();

        let mut b1 = AgentBatch::new();
        b1.samples
            .push(mk_sample("up", &[("job", "a")], 1.0, 1_000));
        b1.samples
            .push(mk_sample("up", &[("job", "a")], 2.0, 5_000));
        b1.samples
            .push(mk_sample("up", &[("job", "a")], 0.5, 3_000)); // older than 5_000

        let (out1, dropped1) = dedup.ingest(b1);
        assert!(out1.samples.is_empty()); // bucket 0 still open
        assert_eq!(dropped1, 2);

        // New bucket arrives -> flushes bucket 0's latest sample (ts=5_000, val=2.0).
        let mut b2 = AgentBatch::new();
        b2.samples
            .push(mk_sample("up", &[("job", "a")], 3.0, 12_000));
        let (out2, dropped2) = dedup.ingest(b2);
        assert_eq!(dropped2, 0);
        assert_eq!(out2.samples.len(), 1);
        assert_eq!(out2.samples[0].ts_ms, 5_000);
        assert_eq!(out2.samples[0].value, 2.0);

        // flush_due at 20_000 closes bucket 1 (10_000..20_000).
        let out3 = dedup.flush_due(20_000);
        assert_eq!(out3.samples.len(), 1);
        assert_eq!(out3.samples[0].ts_ms, 12_000);
        assert_eq!(out3.samples[0].value, 3.0);
        assert_eq!(dedup.stats().active_entries, 0);
    }

    #[test]
    fn cardinality_guard_isolates_runaway_metrics_and_preserves_existing_series() {
        let guard = CardinalityGuard::new(&AgentCardinalityConfig {
            max_series_per_metric: 2,
            max_values_per_label: 2,
        });

        let mut b = AgentBatch::new();
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p1")], 1.0, 100));
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p2")], 2.0, 100));
        // Exceeds max_series_per_metric for `bad_metric` (and would also introduce unseen `pod=p3`).
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p3")], 3.0, 100));
        // Healthy metric reusing existing `pod=p1` MUST succeed!
        b.samples
            .push(mk_sample("good_metric", &[("pod", "p1")], 4.0, 100));
        // Existing series on `bad_metric` (`pod=p1`) MUST continue to be admitted!
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p1")], 5.0, 200));
        // Healthy metric introducing 3rd `pod` value (`p3`) rejected by `max_values_per_label`.
        b.samples
            .push(mk_sample("good_metric", &[("pod", "p3")], 6.0, 200));

        let (rej_s, rej_l) = guard.filter_batch(&mut b);
        assert_eq!(rej_s, 1);
        assert_eq!(rej_l, 1);
        assert_eq!(b.samples.len(), 4);
        assert_eq!(guard.stats().tracked_series, 3);
    }
}

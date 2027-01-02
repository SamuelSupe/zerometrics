//! Sharded edge stream aggregation, deduplication, and per-metric/per-label cardinality isolation.

use crate::config::{AgentCardinalityConfig, StreamAggrConfig, StreamAggrOutput};
use crate::model::{
    AgentBatch, FingerprintBuildHasher, FlatBatch, FlatLabel, Label, SeriesSample, fingerprint,
    fingerprint_canonical, get_label, hash_pair_into, is_canonical, metric_name, normalize_labels,
    set_label, slice_in,
};
use crate::relabel::compile_anchored_regex;
use anyhow::{Context, Result, bail, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::Mutex;
use regex::Regex;
use smallvec::SmallVec;
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// Number of fingerprint shards eliminating single-mutex negative scaling under multi-thread load.
const NUM_SHARDS: usize = 32;
/// Sentinel indicating `next_flush_ms` has not been initialized yet.
const UNSET_FLUSH_MS: i64 = i64::MIN;

/// Hard upper bound on active aggregation groups per rule to prevent OOM on unbounded cardinality.
pub const DEFAULT_MAX_AGGR_GROUPS: usize = 250_000;
/// Compact bounded reservoir size per quantile group (`<= 2048` samples = 16 KiB/group instead of 512 KiB).
const MAX_QUANTILE_SAMPLES_PER_GROUP: usize = 2_048;
/// Default cap on tracked series entries in [`Deduplicator`].
pub const DEFAULT_MAX_DEDUP_ENTRIES: usize = 500_000;

#[inline]
fn shard_for_fp(fp: u64) -> usize {
    ((fp ^ (fp >> 32)) as usize) & (NUM_SHARDS - 1)
}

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
    MetricExact(String),
    MetricRegex(Regex),
    Selector(Vec<LabelMatcher>),
}

fn is_plain_metric_literal(s: &str) -> bool {
    !s.bytes().any(|b| {
        matches!(
            b,
            b'.' | b'*'
                | b'+'
                | b'?'
                | b'('
                | b')'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'\\'
                | b'^'
                | b'$'
                | b'|'
        )
    })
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
        if is_plain_metric_literal(s) {
            return Ok(Self::MetricExact(s.to_owned()));
        }
        let re = compile_anchored_regex(s)?;
        Ok(Self::MetricRegex(re))
    }

    #[inline]
    fn matches(&self, labels: &[Label]) -> bool {
        match self {
            Self::All => true,
            Self::MetricExact(lit) => metric_name(labels) == Some(lit.as_str()),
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

    #[inline]
    fn matches_flat(&self, flat: &FlatBatch, idx: usize) -> bool {
        match self {
            Self::All => true,
            Self::MetricExact(lit) => flat.metric_name_bytes(idx) == Some(lit.as_bytes()),
            Self::MetricRegex(re) => flat.metric_name(idx).is_some_and(|n| re.is_match(n)),
            Self::Selector(ms) => ms.iter().all(|m| {
                let v = flat.get_label(idx, &m.name).unwrap_or("");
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
    base_labels: Arc<Vec<Label>>,
    sum: f64,
    count_samples: u64,
    min: f64,
    max: f64,
    series_seen: HashSet<u64, FingerprintBuildHasher>,
    quantile_samples: Vec<f64>,
    quantile_seen: u64,
    rng_state: u64,
    window_increase: f64,
    cumulative_total: f64,
    has_window_data: bool,
    last_update_ms: i64,
}

#[derive(Clone, Copy)]
struct OutputFlags {
    series_set: bool,
    quantiles: bool,
    counters: bool,
}

impl AggrGroupState {
    fn new(base_labels: Vec<Label>, seed: u64, now_ms: i64) -> Self {
        Self {
            base_labels: Arc::new(base_labels),
            sum: 0.0,
            count_samples: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            series_seen: HashSet::with_hasher(FingerprintBuildHasher::default()),
            quantile_samples: Vec::new(),
            quantile_seen: 0,
            rng_state: seed ^ 0x9E37_79B9_7F4A_7C15,
            window_increase: 0.0,
            cumulative_total: 0.0,
            has_window_data: false,
            last_update_ms: now_ms,
        }
    }

    #[inline]
    fn push_quantile_sample(&mut self, value: f64) {
        self.quantile_seen = self.quantile_seen.saturating_add(1);
        if self.quantile_samples.len() < MAX_QUANTILE_SAMPLES_PER_GROUP {
            self.quantile_samples.push(value);
        } else {
            // Deterministic Algorithm R bounded reservoir sampling (<= 2048 f64s = 16 KiB/group)
            // using SplitMix64 mixing so low bits remain unbiased modulo powers of two.
            self.rng_state = self.rng_state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.rng_state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let idx = (z % self.quantile_seen) as usize;
            if idx < self.quantile_samples.len() {
                self.quantile_samples[idx] = value;
            }
        }
    }

    #[inline]
    fn update_stats(
        &mut self,
        value: f64,
        ts_ms: i64,
        series_fp: u64,
        counter_delta: f64,
        flags: OutputFlags,
    ) {
        self.sum += value;
        self.count_samples = self.count_samples.saturating_add(1);
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        if flags.series_set {
            self.series_seen.insert(series_fp);
        }
        if flags.quantiles {
            self.push_quantile_sample(value);
        }
        if flags.counters {
            self.window_increase += counter_delta;
            self.cumulative_total += counter_delta;
        }
        self.has_window_data = true;
        if ts_ms > self.last_update_ms {
            self.last_update_ms = ts_ms;
        }
    }

    /// Extract the closed window values via O(1) moves/copies and reset window accumulators
    /// while preserving `cumulative_total` for `Total` outputs.
    fn take_window_snapshot(&mut self) -> FlushedGroupSnapshot {
        let snap = FlushedGroupSnapshot {
            base_labels: Arc::clone(&self.base_labels),
            sum: self.sum,
            count_samples: self.count_samples,
            min: self.min,
            max: self.max,
            series_count: self.series_seen.len(),
            quantile_samples: std::mem::take(&mut self.quantile_samples),
            window_increase: self.window_increase,
            cumulative_total: self.cumulative_total,
        };
        self.sum = 0.0;
        self.count_samples = 0;
        self.min = f64::INFINITY;
        self.max = f64::NEG_INFINITY;
        self.series_seen.clear();
        self.quantile_seen = 0;
        self.window_increase = 0.0;
        self.has_window_data = false;
        snap
    }
}

struct FlushedGroupSnapshot {
    base_labels: Arc<Vec<Label>>,
    sum: f64,
    count_samples: u64,
    min: f64,
    max: f64,
    series_count: usize,
    quantile_samples: Vec<f64>,
    window_increase: f64,
    cumulative_total: f64,
}

type GroupMap = HashMap<u64, AggrGroupState, FingerprintBuildHasher>;
type CounterMap = HashMap<u64, CounterTrack, FingerprintBuildHasher>;

#[derive(Clone, Copy)]
struct ShardedSampleRef {
    sample_idx: u32,
    series_fp: u64,
    group_fp: u64,
    value: f64,
    ts_ms: i64,
    counter_delta: f64,
}

#[derive(Clone, Copy)]
struct ShardedCounterRef {
    item_idx: u32,
    series_fp: u64,
    value: f64,
    ts_ms: i64,
}

struct AggrIngestScratch {
    items: Vec<ShardedSampleRef>,
    counter_buckets: [Vec<ShardedCounterRef>; NUM_SHARDS],
    group_buckets: [Vec<u32>; NUM_SHARDS],
}

impl Default for AggrIngestScratch {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            counter_buckets: std::array::from_fn(|_| Vec::new()),
            group_buckets: std::array::from_fn(|_| Vec::new()),
        }
    }
}

thread_local! {
    static AGGR_SCRATCH: RefCell<AggrIngestScratch> = RefCell::new(AggrIngestScratch::default());
}

struct CompiledStreamAggrRule {
    matcher: RuleMatcher,
    interval_ms: i64,
    by_bytes: HashSet<Box<[u8]>>,
    without_bytes: HashSet<Box<[u8]>>,
    has_by: bool,
    outputs: Vec<StreamAggrOutput>,
    drop_input: bool,
    keep_metric_names: bool,
    flags: OutputFlags,
    keep_totals: bool,
    max_groups: usize,
    next_flush_ms: AtomicI64,
    active_groups: AtomicUsize,
    group_shards: [Mutex<GroupMap>; NUM_SHARDS],
    counter_shards: [Mutex<CounterMap>; NUM_SHARDS],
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
        let keep_totals = cfg
            .outputs
            .iter()
            .any(|o| matches!(o, StreamAggrOutput::Total));

        Ok(Self {
            matcher,
            interval_ms,
            by_bytes: cfg
                .by
                .iter()
                .map(|s| s.as_bytes().to_vec().into_boxed_slice())
                .collect(),
            without_bytes: cfg
                .without
                .iter()
                .map(|s| s.as_bytes().to_vec().into_boxed_slice())
                .collect(),
            has_by: !cfg.by.is_empty(),
            outputs: cfg.outputs.clone(),
            drop_input: cfg.drop_input,
            keep_metric_names: cfg.keep_metric_names,
            flags: OutputFlags {
                series_set: needs_series_set,
                quantiles: needs_quantiles,
                counters: needs_counters,
            },
            keep_totals,
            max_groups: max_groups.max(1),
            next_flush_ms: AtomicI64::new(UNSET_FLUSH_MS),
            active_groups: AtomicUsize::new(0),
            group_shards: std::array::from_fn(|_| {
                Mutex::new(HashMap::with_hasher(FingerprintBuildHasher::default()))
            }),
            counter_shards: std::array::from_fn(|_| {
                Mutex::new(HashMap::with_hasher(FingerprintBuildHasher::default()))
            }),
        })
    }

    #[inline]
    fn keep_label_name(&self, name: &[u8]) -> bool {
        if name == b"__name__" {
            return true;
        }
        if self.has_by {
            self.by_bytes.contains(name)
        } else if !self.without_bytes.is_empty() {
            !self.without_bytes.contains(name)
        } else {
            false
        }
    }

    #[inline]
    fn ensure_next_flush_initialized(&self, sample_ts_ms: i64) {
        if self.next_flush_ms.load(Ordering::Relaxed) == UNSET_FLUSH_MS {
            let aligned =
                (sample_ts_ms.div_euclid(self.interval_ms) + 1).saturating_mul(self.interval_ms);
            let _ = self.next_flush_ms.compare_exchange(
                UNSET_FLUSH_MS,
                aligned,
                Ordering::AcqRel,
                Ordering::Relaxed,
            );
        }
    }

    /// Zero-alloc streaming `Xxh3` group fingerprint over a canonical [`FlatBatch`] sample.
    #[inline]
    fn group_fp_flat(&self, flat: &FlatBatch, idx: usize) -> u64 {
        let ls = flat.sample_labels(idx);
        let bytes = &flat.bytes;
        let mut stack = [0u8; 512];
        let mut pos = 0usize;
        for (i, l) in ls.iter().enumerate() {
            let name = slice_in(bytes, l.name_off, l.name_len);
            if !self.keep_label_name(name) {
                continue;
            }
            let val = slice_in(bytes, l.val_off, l.val_len);
            let need = 8usize.saturating_add(name.len()).saturating_add(val.len());
            if pos.saturating_add(need) > stack.len() {
                let mut hasher = Xxh3::new();
                hasher.update(&stack[..pos]);
                for rem in &ls[i..] {
                    let rn = slice_in(bytes, rem.name_off, rem.name_len);
                    if self.keep_label_name(rn) {
                        hash_pair_into(&mut hasher, rn, slice_in(bytes, rem.val_off, rem.val_len));
                    }
                }
                return hasher.digest();
            }
            stack[pos..pos + 4].copy_from_slice(&(name.len() as u32).to_le_bytes());
            pos += 4;
            stack[pos..pos + name.len()].copy_from_slice(name);
            pos += name.len();
            stack[pos..pos + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
            pos += 4;
            stack[pos..pos + val.len()].copy_from_slice(val);
            pos += val.len();
        }
        xxh3_64(&stack[..pos])
    }

    /// Zero-alloc streaming `Xxh3` group fingerprint over a legacy `Label` slice.
    #[inline]
    fn group_fp_legacy(&self, labels: &[Label]) -> u64 {
        if is_canonical(labels) {
            let mut stack = [0u8; 512];
            let mut pos = 0usize;
            for (i, l) in labels.iter().enumerate() {
                let name = l.name.as_bytes();
                if !self.keep_label_name(name) {
                    continue;
                }
                let val = l.value.as_bytes();
                let need = 8usize.saturating_add(name.len()).saturating_add(val.len());
                if pos.saturating_add(need) > stack.len() {
                    let mut hasher = Xxh3::new();
                    hasher.update(&stack[..pos]);
                    for rem in &labels[i..] {
                        let rn = rem.name.as_bytes();
                        if self.keep_label_name(rn) {
                            hash_pair_into(&mut hasher, rn, rem.value.as_bytes());
                        }
                    }
                    return hasher.digest();
                }
                stack[pos..pos + 4].copy_from_slice(&(name.len() as u32).to_le_bytes());
                pos += 4;
                stack[pos..pos + name.len()].copy_from_slice(name);
                pos += name.len();
                stack[pos..pos + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
                pos += 4;
                stack[pos..pos + val.len()].copy_from_slice(val);
                pos += val.len();
            }
            return xxh3_64(&stack[..pos]);
        }

        // Unnormalized fallback without String cloning.
        let mut order: SmallVec<[usize; 16]> = (0..labels.len()).collect();
        order.sort_by(|&a, &b| labels[a].name.cmp(&labels[b].name).then_with(|| a.cmp(&b)));
        let mut hasher = Xxh3::new();
        let len = order.len();
        for pos in 0..len {
            let idx = order[pos];
            let is_last = pos + 1 == len || labels[idx].name != labels[order[pos + 1]].name;
            if is_last
                && !labels[idx].name.is_empty()
                && !labels[idx].value.is_empty()
                && self.keep_label_name(labels[idx].name.as_bytes())
            {
                hash_pair_into(
                    &mut hasher,
                    labels[idx].name.as_bytes(),
                    labels[idx].value.as_bytes(),
                );
            }
        }
        hasher.digest()
    }

    /// Cold-path group label materialization (only called once when a brand-new group is inserted!).
    fn materialize_group_labels_flat(&self, flat: &FlatBatch, idx: usize) -> Vec<Label> {
        let ls = flat.sample_labels(idx);
        let mut out = Vec::with_capacity(ls.len());
        for l in ls {
            let name = flat.slice_at(l.name_off, l.name_len);
            if self.keep_label_name(name) {
                out.push(Label {
                    name: flat.str_at(l.name_off, l.name_len).to_owned(),
                    value: flat.str_at(l.val_off, l.val_len).to_owned(),
                });
            }
        }
        out
    }

    fn materialize_group_labels_legacy(&self, input_labels: &[Label]) -> Vec<Label> {
        let mut out = Vec::with_capacity(input_labels.len());
        for l in input_labels {
            if self.keep_label_name(l.name.as_bytes()) {
                out.push(l.clone());
            }
        }
        normalize_labels(&mut out);
        out
    }

    fn try_reserve_group_slot(&self) -> bool {
        let mut cur = self.active_groups.load(Ordering::Relaxed);
        loop {
            if cur >= self.max_groups {
                return false;
            }
            match self.active_groups.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
    }

    /// Batch-sharded ingestion locking each touched shard ONCE per batch (linear multi-thread scaling!).
    fn ingest_sharded_items<F>(&self, scratch: &mut AggrIngestScratch, materialize_labels: F) -> u64
    where
        F: Fn(usize) -> Vec<Label>,
    {
        if scratch.items.is_empty() {
            return 0;
        }
        self.ensure_next_flush_initialized(scratch.items[0].ts_ms);

        // Phase 1: If rule needs counter deltas, bucket by `series_fp` shard and lock each once.
        if self.flags.counters {
            let mut cmask = 0u32;
            for (item_idx, item) in scratch.items.iter().enumerate() {
                let s = shard_for_fp(item.series_fp);
                scratch.counter_buckets[s].push(ShardedCounterRef {
                    item_idx: item_idx as u32,
                    series_fp: item.series_fp,
                    value: item.value,
                    ts_ms: item.ts_ms,
                });
                cmask |= 1u32 << s;
            }
            let max_per_shard = (self.max_groups.saturating_mul(4) / NUM_SHARDS).max(64);
            while cmask != 0 {
                let s = cmask.trailing_zeros() as usize;
                cmask &= cmask - 1;
                let bucket = &mut scratch.counter_buckets[s];
                let mut cmap = self.counter_shards[s].lock();
                for c in bucket.iter() {
                    let delta = match cmap.get_mut(&c.series_fp) {
                        Some(prev) => {
                            if c.ts_ms >= prev.last_ts_ms {
                                let d = if c.value >= prev.last_val {
                                    c.value - prev.last_val
                                } else {
                                    c.value.max(0.0)
                                };
                                prev.last_val = c.value;
                                prev.last_ts_ms = c.ts_ms;
                                d
                            } else {
                                0.0
                            }
                        }
                        None => {
                            if cmap.len() < max_per_shard {
                                cmap.insert(
                                    c.series_fp,
                                    CounterTrack {
                                        last_val: c.value,
                                        last_ts_ms: c.ts_ms,
                                    },
                                );
                            }
                            0.0
                        }
                    };
                    scratch.items[c.item_idx as usize].counter_delta = delta;
                }
                bucket.clear();
            }
        }

        // Phase 2: Bucket by `group_fp` shard and lock each touched group shard ONCE per batch!
        let mut gmask = 0u32;
        for (item_idx, item) in scratch.items.iter().enumerate() {
            let s = shard_for_fp(item.group_fp);
            scratch.group_buckets[s].push(item_idx as u32);
            gmask |= 1u32 << s;
        }

        let mut overflow = 0u64;
        while gmask != 0 {
            let s = gmask.trailing_zeros() as usize;
            gmask &= gmask - 1;
            let bucket = &mut scratch.group_buckets[s];
            let mut gmap = self.group_shards[s].lock();
            for &item_idx in bucket.iter() {
                let item = scratch.items[item_idx as usize];
                if let Some(group) = gmap.get_mut(&item.group_fp) {
                    group.update_stats(
                        item.value,
                        item.ts_ms,
                        item.series_fp,
                        item.counter_delta,
                        self.flags,
                    );
                } else {
                    if !self.try_reserve_group_slot() {
                        overflow = overflow.saturating_add(1);
                        continue;
                    }
                    let base_labels = materialize_labels(item.sample_idx as usize);
                    let mut group = AggrGroupState::new(base_labels, item.group_fp, item.ts_ms);
                    group.update_stats(
                        item.value,
                        item.ts_ms,
                        item.series_fp,
                        item.counter_delta,
                        self.flags,
                    );
                    gmap.insert(item.group_fp, group);
                }
            }
            bucket.clear();
        }
        scratch.items.clear();
        overflow
    }

    fn flush(&self, now_ms: i64, force: bool, out: &mut AgentBatch) {
        let next_aligned =
            (now_ms.div_euclid(self.interval_ms) + 1).saturating_mul(self.interval_ms);
        if !force {
            let cur = self.next_flush_ms.load(Ordering::Acquire);
            if cur == UNSET_FLUSH_MS || now_ms < cur {
                return;
            }
            if self
                .next_flush_ms
                .compare_exchange(cur, next_aligned, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                return;
            }
        } else {
            self.next_flush_ms.store(next_aligned, Ordering::Release);
        }

        let keep_name_exact = self.keep_metric_names && self.outputs.len() == 1;
        let stale_cutoff = now_ms.saturating_sub(self.interval_ms.saturating_mul(3));

        // O(1)-swap / quick-extract window state OUT of each shard lock BEFORE sorting quantiles
        // and materializing output samples (eliminates 68ms flush-boundary lock pauses!).
        let mut flushed_groups: Vec<FlushedGroupSnapshot> = Vec::new();
        let mut removed_groups = 0usize;

        for shard in &self.group_shards {
            if !self.keep_totals {
                // O(1) map swap under lock: zero sorting, zero allocation, zero drops inside lock!
                let taken = {
                    let mut gmap = shard.lock();
                    if gmap.is_empty() {
                        continue;
                    }
                    std::mem::take(&mut *gmap)
                };
                removed_groups += taken.len();
                flushed_groups.reserve(taken.len());
                for (_, mut group) in taken {
                    if group.has_window_data {
                        flushed_groups.push(group.take_window_snapshot());
                    }
                }
            } else {
                // Carry `cumulative_total` across windows while moving quantile/series buffers out.
                let mut gmap = shard.lock();
                if gmap.is_empty() {
                    continue;
                }
                let before = gmap.len();
                for group in gmap.values_mut() {
                    if group.has_window_data {
                        flushed_groups.push(group.take_window_snapshot());
                    }
                }
                gmap.retain(|_, g| g.last_update_ms >= stale_cutoff);
                removed_groups += before - gmap.len();
            }
        }

        if removed_groups > 0 {
            self.active_groups
                .fetch_sub(removed_groups, Ordering::Relaxed);
        }

        if self.flags.counters {
            for shard in &self.counter_shards {
                let mut cmap = shard.lock();
                if !cmap.is_empty() {
                    cmap.retain(|_, c| c.last_ts_ms >= stale_cutoff);
                }
            }
        }

        // Compute quantiles & emit output samples COMPLETELY OUTSIDE all shard locks!
        for mut group in flushed_groups {
            let base_metric = metric_name(&group.base_labels)
                .unwrap_or("unnamed")
                .to_owned();
            for output in &self.outputs {
                match output {
                    StreamAggrOutput::Quantiles(phis) => {
                        group.quantile_samples.sort_by(f64::total_cmp);
                        let mname = if keep_name_exact {
                            base_metric.clone()
                        } else {
                            format!("{base_metric}:{}", output.suffix())
                        };
                        for &phi in phis {
                            let qval = compute_quantile(&group.quantile_samples, phi);
                            let mut labels = (*group.base_labels).clone();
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
                            StreamAggrOutput::CountSeries => group.series_count as f64,
                            StreamAggrOutput::Increase => group.window_increase,
                            StreamAggrOutput::Total => group.cumulative_total,
                            StreamAggrOutput::Quantiles(_) => unreachable!(),
                        };
                        let mname = if keep_name_exact {
                            base_metric.clone()
                        } else {
                            format!("{base_metric}:{}", other.suffix())
                        };
                        let mut labels = (*group.base_labels).clone();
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
        }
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

/// Multi-rule sharded edge stream aggregator reducing cardinality before Remote Write.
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

    /// Ingest a batch through all sharded rules. Samples matched by a rule with `drop_input: true`
    /// are suppressed from the returned passthrough batch; histograms, exemplars, and metadata pass through.
    pub fn ingest(&self, mut batch: AgentBatch) -> (AgentBatch, StreamAggrIngestStats) {
        if self.rules.is_empty() {
            return (batch, StreamAggrIngestStats::default());
        }
        let mut stats = StreamAggrIngestStats::default();
        let mut passthrough = AgentBatch {
            samples: Vec::with_capacity(batch.samples.len()),
            flat: FlatBatch::new(),
            histograms: batch.histograms,
            exemplars: batch.exemplars,
            metadata: batch.metadata,
        };

        // 1. Hot flat SoA path (0 per-sample allocations, sharded batch locks!).
        if !batch.flat.is_empty() {
            let n = batch.flat.len();
            let mut matched_flags = vec![false; n];
            let mut drop_flags = vec![false; n];
            let mut series_fps = vec![0u64; n];

            AGGR_SCRATCH.with(|cell| {
                let mut scratch = cell.borrow_mut();
                for rule in &self.rules {
                    scratch.items.clear();
                    for i in 0..n {
                        if rule.matcher.matches_flat(&batch.flat, i) {
                            matched_flags[i] = true;
                            if rule.drop_input {
                                drop_flags[i] = true;
                            }
                            let s = batch.flat.samples[i];
                            if s.value.is_nan() {
                                continue;
                            }
                            let fp = if series_fps[i] != 0 {
                                series_fps[i]
                            } else {
                                let computed = batch.flat.sample_fingerprint_and_cache(i);
                                series_fps[i] = computed;
                                computed
                            };
                            let gfp = rule.group_fp_flat(&batch.flat, i);
                            scratch.items.push(ShardedSampleRef {
                                sample_idx: i as u32,
                                series_fp: fp,
                                group_fp: gfp,
                                value: s.value,
                                ts_ms: s.ts_ms,
                                counter_delta: 0.0,
                            });
                        }
                    }
                    let ovf = rule.ingest_sharded_items(&mut scratch, |idx| {
                        rule.materialize_group_labels_flat(&batch.flat, idx)
                    });
                    stats.overflow_dropped_samples =
                        stats.overflow_dropped_samples.saturating_add(ovf);
                }
            });

            let mut any_dropped = false;
            for i in 0..n {
                if matched_flags[i] {
                    stats.matched_samples = stats.matched_samples.saturating_add(1);
                }
                if drop_flags[i] {
                    stats.dropped_input_samples = stats.dropped_input_samples.saturating_add(1);
                    any_dropped = true;
                }
            }

            if !any_dropped {
                passthrough.flat = batch.flat;
            } else if stats.dropped_input_samples < n as u64 {
                // Keep non-dropped flat samples in-place without cloning bytes!
                let mut write = 0usize;
                for read in 0..n {
                    if !drop_flags[read] {
                        if write != read {
                            batch.flat.samples[write] = batch.flat.samples[read];
                        }
                        write += 1;
                    }
                }
                batch.flat.samples.truncate(write);
                passthrough.flat = batch.flat;
            }
        }

        // 2. Legacy `batch.samples` compatibility path (also sharded & zero-alloc steady-state!).
        if !batch.samples.is_empty() {
            let n = batch.samples.len();
            let mut matched_flags = vec![false; n];
            let mut drop_flags = vec![false; n];
            let mut series_fps = vec![0u64; n];

            AGGR_SCRATCH.with(|cell| {
                let mut scratch = cell.borrow_mut();
                for rule in &self.rules {
                    scratch.items.clear();
                    for (i, sample) in batch.samples.iter().enumerate() {
                        if rule.matcher.matches(&sample.labels) {
                            matched_flags[i] = true;
                            if rule.drop_input {
                                drop_flags[i] = true;
                            }
                            if sample.value.is_nan() {
                                continue;
                            }
                            let fp = if series_fps[i] != 0 {
                                series_fps[i]
                            } else {
                                let computed = fingerprint(&sample.labels);
                                series_fps[i] = computed;
                                computed
                            };
                            let gfp = rule.group_fp_legacy(&sample.labels);
                            scratch.items.push(ShardedSampleRef {
                                sample_idx: i as u32,
                                series_fp: fp,
                                group_fp: gfp,
                                value: sample.value,
                                ts_ms: sample.ts_ms,
                                counter_delta: 0.0,
                            });
                        }
                    }
                    let ovf = rule.ingest_sharded_items(&mut scratch, |idx| {
                        rule.materialize_group_labels_legacy(&batch.samples[idx].labels)
                    });
                    stats.overflow_dropped_samples =
                        stats.overflow_dropped_samples.saturating_add(ovf);
                }
            });

            for (i, sample) in batch.samples.into_iter().enumerate() {
                if matched_flags[i] {
                    stats.matched_samples = stats.matched_samples.saturating_add(1);
                }
                if drop_flags[i] {
                    stats.dropped_input_samples = stats.dropped_input_samples.saturating_add(1);
                } else {
                    passthrough.samples.push(sample);
                }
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

/// Compact packed sample stored inside a [`Deduplicator`] shard.
/// Flat samples pack all label bytes into a single contiguous `Box<[u8]>` (1 heap block
/// instead of 13+) and are dropped OUTSIDE the shard lock!
#[derive(Debug)]
enum StoredDedupSample {
    Flat {
        bytes: Box<[u8]>,
        labels: SmallVec<[FlatLabel; 8]>,
        cached_fp: u64,
        value: f64,
        ts_ms: i64,
        start_ts_ms: i64,
    },
    Legacy(SeriesSample),
}

impl StoredDedupSample {
    #[inline]
    fn ts_ms(&self) -> i64 {
        match self {
            Self::Flat { ts_ms, .. } => *ts_ms,
            Self::Legacy(s) => s.ts_ms,
        }
    }

    fn from_flat(flat: &FlatBatch, idx: usize, fp: u64) -> Self {
        let s = flat.samples[idx];
        let ls = flat.sample_labels(idx);
        let total_bytes: usize = ls
            .iter()
            .map(|l| (l.name_len as usize).saturating_add(l.val_len as usize))
            .sum();
        let mut buf = Vec::with_capacity(total_bytes);
        let mut packed = SmallVec::with_capacity(ls.len());
        for l in ls {
            let no = buf.len() as u32;
            buf.extend_from_slice(flat.slice_at(l.name_off, l.name_len));
            let vo = buf.len() as u32;
            buf.extend_from_slice(flat.slice_at(l.val_off, l.val_len));
            packed.push(FlatLabel {
                name_off: no,
                name_len: l.name_len,
                val_off: vo,
                val_len: l.val_len,
            });
        }
        Self::Flat {
            bytes: buf.into_boxed_slice(),
            labels: packed,
            cached_fp: fp,
            value: s.value,
            ts_ms: s.ts_ms,
            start_ts_ms: s.start_ts_ms,
        }
    }

    fn emit_into(self, out: &mut AgentBatch) {
        match self {
            Self::Flat {
                bytes,
                labels,
                cached_fp,
                value,
                ts_ms,
                start_ts_ms,
            } => {
                let Ok(byte_base) = u32::try_from(out.flat.bytes.len()) else {
                    return;
                };
                if byte_base.checked_add(bytes.len() as u32).is_none() {
                    return;
                }
                let label_start = out.flat.labels.len();
                out.flat.bytes.extend_from_slice(&bytes);
                out.flat.labels.reserve(labels.len());
                for l in &labels {
                    out.flat.labels.push(FlatLabel {
                        name_off: l.name_off + byte_base,
                        name_len: l.name_len,
                        val_off: l.val_off + byte_base,
                        val_len: l.val_len,
                    });
                }
                if let (Ok(ls), Ok(ll)) = (u32::try_from(label_start), u32::try_from(labels.len()))
                {
                    out.flat
                        .push_canonical_sample(ls, ll, cached_fp, value, ts_ms, start_ts_ms);
                }
            }
            Self::Legacy(sample) => {
                out.samples.push(sample);
            }
        }
    }
}

#[derive(Debug)]
struct PendingDedupSample {
    bucket: i64,
    sample: StoredDedupSample,
}

struct DedupShard {
    pending: HashMap<u64, PendingDedupSample, FingerprintBuildHasher>,
    last_emitted_bucket: HashMap<u64, i64, FingerprintBuildHasher>,
}

impl Default for DedupShard {
    fn default() -> Self {
        Self {
            pending: HashMap::with_hasher(FingerprintBuildHasher::default()),
            last_emitted_bucket: HashMap::with_hasher(FingerprintBuildHasher::default()),
        }
    }
}

/// Sharded edge sample deduplicator (`dedup_min_scrape_interval`) keeping the latest sample
/// per `(series_hash, bucket)` with 32 fingerprint shards, deferred drops outside locks,
/// bounded capacity, and periodic stale-entry sweeps.
pub struct Deduplicator {
    interval_ms: i64,
    max_entries_per_shard: usize,
    shards: [Mutex<DedupShard>; NUM_SHARDS],
    dropped_samples: AtomicU64,
}

impl Deduplicator {
    pub fn new(min_scrape_interval: Duration) -> Result<Self> {
        Self::with_max_entries(min_scrape_interval, DEFAULT_MAX_DEDUP_ENTRIES)
    }

    pub fn with_max_entries(min_scrape_interval: Duration, max_entries: usize) -> Result<Self> {
        let interval_ms = i64::try_from(min_scrape_interval.as_millis())
            .context("dedup_min_scrape_interval exceeds i64 ms")?;
        ensure!(interval_ms > 0, "dedup_min_scrape_interval must be >= 1ms");
        let max_entries_per_shard = max_entries.div_ceil(NUM_SHARDS).max(1);
        Ok(Self {
            interval_ms,
            max_entries_per_shard,
            shards: std::array::from_fn(|_| Mutex::new(DedupShard::default())),
            dropped_samples: AtomicU64::new(0),
        })
    }

    /// Ingest a batch into the 32-shard deduplicator, locking each touched shard ONCE per batch
    /// and deferring all replaced sample drops outside every shard lock.
    pub fn ingest(&self, mut batch: AgentBatch) -> (AgentBatch, u64) {
        let mut emitted = AgentBatch {
            samples: Vec::new(),
            flat: FlatBatch::new(),
            histograms: batch.histograms,
            exemplars: batch.exemplars,
            metadata: batch.metadata,
        };
        let mut dropped = 0u64;
        let mut deferred_drops: Vec<StoredDedupSample> = Vec::new();
        let mut to_emit: Vec<StoredDedupSample> = Vec::new();

        // 1. Hot flat SoA path.
        if !batch.flat.is_empty() {
            let n = batch.flat.len();
            let mut buckets: [Vec<(usize, u64, i64)>; NUM_SHARDS] =
                std::array::from_fn(|_| Vec::new());
            let mut mask = 0u32;
            for i in 0..n {
                let fp = batch.flat.sample_fingerprint_and_cache(i);
                let bucket = batch.flat.samples[i].ts_ms.div_euclid(self.interval_ms);
                let s = shard_for_fp(fp);
                buckets[s].push((i, fp, bucket));
                mask |= 1u32 << s;
            }

            while mask != 0 {
                let s = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let mut st = self.shards[s].lock();
                for &(idx, fp, bucket) in &buckets[s] {
                    let ts_ms = batch.flat.samples[idx].ts_ms;
                    if let Some(entry) = st.pending.get_mut(&fp) {
                        if bucket == entry.bucket {
                            if ts_ms >= entry.sample.ts_ms() {
                                // Fast in-place value/ts update when flat series already exists:
                                // ZERO allocation & ZERO drop!
                                match &mut entry.sample {
                                    StoredDedupSample::Flat {
                                        value,
                                        ts_ms: e_ts,
                                        start_ts_ms: e_st,
                                        ..
                                    } => {
                                        let cur = batch.flat.samples[idx];
                                        *value = cur.value;
                                        *e_ts = cur.ts_ms;
                                        *e_st = cur.start_ts_ms;
                                    }
                                    StoredDedupSample::Legacy(_) => {
                                        let old = std::mem::replace(
                                            &mut entry.sample,
                                            StoredDedupSample::from_flat(&batch.flat, idx, fp),
                                        );
                                        deferred_drops.push(old);
                                    }
                                }
                            }
                            dropped = dropped.saturating_add(1);
                        } else if bucket > entry.bucket {
                            let next = StoredDedupSample::from_flat(&batch.flat, idx, fp);
                            let prev = std::mem::replace(
                                entry,
                                PendingDedupSample {
                                    bucket,
                                    sample: next,
                                },
                            );
                            st.last_emitted_bucket.insert(fp, prev.bucket);
                            to_emit.push(prev.sample);
                        } else {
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

                    if st.pending.len() >= self.max_entries_per_shard {
                        evict_oldest_dedup_entries(
                            &mut st,
                            &mut to_emit,
                            self.max_entries_per_shard / 10,
                        );
                    }
                    st.pending.insert(
                        fp,
                        PendingDedupSample {
                            bucket,
                            sample: StoredDedupSample::from_flat(&batch.flat, idx, fp),
                        },
                    );
                }
            }
        }

        // 2. Legacy `batch.samples` path.
        if !batch.samples.is_empty() {
            let mut buckets: [Vec<(u64, i64, SeriesSample)>; NUM_SHARDS] =
                std::array::from_fn(|_| Vec::new());
            let mut mask = 0u32;
            for sample in batch.samples {
                let fp = fingerprint(&sample.labels);
                let bucket = sample.ts_ms.div_euclid(self.interval_ms);
                let s = shard_for_fp(fp);
                buckets[s].push((fp, bucket, sample));
                mask |= 1u32 << s;
            }

            while mask != 0 {
                let s = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let mut st = self.shards[s].lock();
                for (fp, bucket, sample) in std::mem::take(&mut buckets[s]) {
                    if let Some(entry) = st.pending.get_mut(&fp) {
                        if bucket == entry.bucket {
                            if sample.ts_ms >= entry.sample.ts_ms() {
                                let old = std::mem::replace(
                                    &mut entry.sample,
                                    StoredDedupSample::Legacy(sample),
                                );
                                deferred_drops.push(old);
                            } else {
                                deferred_drops.push(StoredDedupSample::Legacy(sample));
                            }
                            dropped = dropped.saturating_add(1);
                        } else if bucket > entry.bucket {
                            let prev = std::mem::replace(
                                entry,
                                PendingDedupSample {
                                    bucket,
                                    sample: StoredDedupSample::Legacy(sample),
                                },
                            );
                            st.last_emitted_bucket.insert(fp, prev.bucket);
                            to_emit.push(prev.sample);
                        } else {
                            deferred_drops.push(StoredDedupSample::Legacy(sample));
                            dropped = dropped.saturating_add(1);
                        }
                        continue;
                    }

                    if let Some(&last_b) = st.last_emitted_bucket.get(&fp)
                        && bucket <= last_b
                    {
                        deferred_drops.push(StoredDedupSample::Legacy(sample));
                        dropped = dropped.saturating_add(1);
                        continue;
                    }

                    if st.pending.len() >= self.max_entries_per_shard {
                        evict_oldest_dedup_entries(
                            &mut st,
                            &mut to_emit,
                            self.max_entries_per_shard / 10,
                        );
                    }
                    st.pending.insert(
                        fp,
                        PendingDedupSample {
                            bucket,
                            sample: StoredDedupSample::Legacy(sample),
                        },
                    );
                }
            }
        }

        // All shard locks are released before dropping replaced entries and packing emitted batch!
        drop(deferred_drops);
        for item in to_emit {
            item.emit_into(&mut emitted);
        }

        if dropped > 0 {
            self.dropped_samples.fetch_add(dropped, Ordering::Relaxed);
        }
        (emitted, dropped)
    }

    /// Emit all buffered buckets whose window has closed by `now_ms`, and sweep stale trackers
    /// shard-by-shard so no global lock pause occurs.
    pub fn flush_due(&self, now_ms: i64) -> AgentBatch {
        let mut out = AgentBatch::new();
        let current_bucket = now_ms.div_euclid(self.interval_ms);
        let stale_bucket = current_bucket.saturating_sub(4);
        let mut extracted: Vec<StoredDedupSample> = Vec::new();

        for shard in &self.shards {
            let mut guard = shard.lock();
            let st = &mut *guard;
            if !st.pending.is_empty() {
                let pending = &mut st.pending;
                let last_emitted = &mut st.last_emitted_bucket;
                for (fp, entry) in pending.extract_if(|_, e| e.bucket < current_bucket) {
                    last_emitted.insert(fp, entry.bucket);
                    extracted.push(entry.sample);
                }
            }
            if !st.last_emitted_bucket.is_empty() {
                st.last_emitted_bucket.retain(|_, &mut b| b >= stale_bucket);
            }
        }

        for item in extracted {
            item.emit_into(&mut out);
        }
        out
    }

    /// Flush every buffered sample regardless of bucket deadline (graceful shutdown / tests).
    pub fn flush_all(&self) -> AgentBatch {
        let mut out = AgentBatch::new();
        let mut extracted: Vec<StoredDedupSample> = Vec::new();
        for shard in &self.shards {
            let mut guard = shard.lock();
            let st = &mut *guard;
            for (fp, entry) in st.pending.drain() {
                st.last_emitted_bucket.insert(fp, entry.bucket);
                extracted.push(entry.sample);
            }
        }
        for item in extracted {
            item.emit_into(&mut out);
        }
        out
    }

    pub fn stats(&self) -> DedupStats {
        let mut active_entries = 0usize;
        for shard in &self.shards {
            active_entries += shard.lock().pending.len();
        }
        DedupStats {
            dropped_samples: self.dropped_samples.load(Ordering::Relaxed),
            active_entries,
        }
    }
}

fn evict_oldest_dedup_entries(
    st: &mut DedupShard,
    emitted: &mut Vec<StoredDedupSample>,
    count: usize,
) {
    let target = count.max(1).min(st.pending.len());
    let mut keys: Vec<(i64, u64)> = st
        .pending
        .iter()
        .map(|(&fp, e)| (e.sample.ts_ms(), fp))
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

#[derive(Debug)]
struct CardinalityInner {
    series_by_metric: HashMap<String, HashSet<u64, FingerprintBuildHasher>>,
    values_by_label: HashMap<String, HashSet<u64, FingerprintBuildHasher>>,
    known_series: HashSet<u64, FingerprintBuildHasher>,
    rejected_series_limit: u64,
    rejected_label_value_limit: u64,
}

impl Default for CardinalityInner {
    fn default() -> Self {
        Self {
            series_by_metric: HashMap::new(),
            values_by_label: HashMap::new(),
            known_series: HashSet::with_hasher(FingerprintBuildHasher::default()),
            rejected_series_limit: 0,
            rejected_label_value_limit: 0,
        }
    }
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
        let fp = if is_canonical(labels) {
            fingerprint_canonical(labels)
        } else {
            fingerprint(labels)
        };

        if st.known_series.contains(&fp) {
            return CardinalityDecision::Allowed;
        }

        let metric = metric_name(labels).unwrap_or("");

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

        st.known_series.insert(fp);
        if self.max_series_per_metric > 0 {
            if let Some(set) = st.series_by_metric.get_mut(metric) {
                set.insert(fp);
            } else {
                let mut set = HashSet::with_hasher(FingerprintBuildHasher::default());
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
                    let mut set = HashSet::with_hasher(FingerprintBuildHasher::default());
                    set.insert(vh);
                    st.values_by_label.insert(l.name.clone(), set);
                }
            }
        }
        CardinalityDecision::Allowed
    }

    #[inline]
    fn check_and_record_flat_locked(
        &self,
        st: &mut CardinalityInner,
        flat: &FlatBatch,
        idx: usize,
        fp: u64,
    ) -> CardinalityDecision {
        if st.known_series.contains(&fp) {
            return CardinalityDecision::Allowed;
        }

        let metric = flat.metric_name(idx).unwrap_or("");
        if self.max_series_per_metric > 0 {
            let current = st.series_by_metric.get(metric).map_or(0, HashSet::len);
            if current >= self.max_series_per_metric {
                st.rejected_series_limit = st.rejected_series_limit.saturating_add(1);
                return CardinalityDecision::RejectedSeriesPerMetric;
            }
        }

        let ls = flat.sample_labels(idx);
        if self.max_values_per_label > 0 {
            for l in ls {
                let name = flat.str_at(l.name_off, l.name_len);
                let val = flat.slice_at(l.val_off, l.val_len);
                if name == "__name__" || val.is_empty() {
                    continue;
                }
                let vh = xxh3_64(val);
                if let Some(vals) = st.values_by_label.get(name)
                    && !vals.contains(&vh)
                    && vals.len() >= self.max_values_per_label
                {
                    st.rejected_label_value_limit = st.rejected_label_value_limit.saturating_add(1);
                    return CardinalityDecision::RejectedValuesPerLabel;
                }
            }
        }

        st.known_series.insert(fp);
        if self.max_series_per_metric > 0 {
            if let Some(set) = st.series_by_metric.get_mut(metric) {
                set.insert(fp);
            } else {
                let mut set = HashSet::with_hasher(FingerprintBuildHasher::default());
                set.insert(fp);
                st.series_by_metric.insert(metric.to_owned(), set);
            }
        }
        if self.max_values_per_label > 0 {
            for l in ls {
                let name = flat.str_at(l.name_off, l.name_len);
                let val = flat.slice_at(l.val_off, l.val_len);
                if name == "__name__" || val.is_empty() {
                    continue;
                }
                let vh = xxh3_64(val);
                if let Some(set) = st.values_by_label.get_mut(name) {
                    set.insert(vh);
                } else {
                    let mut set = HashSet::with_hasher(FingerprintBuildHasher::default());
                    set.insert(vh);
                    st.values_by_label.insert(name.to_owned(), set);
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

        if !batch.flat.is_empty() {
            let n = batch.flat.len();
            let mut write = 0usize;
            for read in 0..n {
                let fp = batch.flat.sample_fingerprint_and_cache(read);
                match self.check_and_record_flat_locked(&mut st, &batch.flat, read, fp) {
                    CardinalityDecision::Allowed => {
                        if write != read {
                            batch.flat.samples[write] = batch.flat.samples[read];
                        }
                        write += 1;
                    }
                    CardinalityDecision::RejectedSeriesPerMetric => {
                        rej_series += 1;
                    }
                    CardinalityDecision::RejectedValuesPerLabel => {
                        rej_labels += 1;
                    }
                }
            }
            batch.flat.samples.truncate(write);
        }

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
    fn sharded_stream_aggr_and_dedup_exact_under_4_threads() {
        let cfg = StreamAggrConfig {
            match_expr: "rpc_requests".into(),
            interval: Duration::from_secs(10),
            by: vec!["svc".into()],
            without: vec![],
            outputs: vec![
                StreamAggrOutput::SumSamples,
                StreamAggrOutput::CountSamples,
                StreamAggrOutput::CountSeries,
            ],
            drop_input: true,
            keep_metric_names: false,
        };
        let aggr = Arc::new(StreamAggregator::new(&[cfg]).unwrap());
        let dedup = Arc::new(Deduplicator::new(Duration::from_secs(10)).unwrap());

        let threads = 4usize;
        let groups_per_thread = 16usize;
        let samples_per_group = 50usize;

        std::thread::scope(|scope| {
            for t in 0..threads {
                let aggr = Arc::clone(&aggr);
                let dedup = Arc::clone(&dedup);
                scope.spawn(move || {
                    let mut batch = AgentBatch::new();
                    for g in 0..groups_per_thread {
                        let svc = format!("svc-{t}-{g}");
                        for k in 0..samples_per_group {
                            let s = mk_sample(
                                "rpc_requests",
                                &[("svc", &svc), ("pod", &format!("p-{k}"))],
                                2.0,
                                1_000 + (k as i64),
                            );
                            batch.flat.push_legacy_sample(&s);
                            // Also send a duplicate with an earlier timestamp for dedup verification.
                            let dup = mk_sample(
                                "rpc_requests",
                                &[("svc", &svc), ("pod", &format!("p-{k}"))],
                                99.0,
                                500,
                            );
                            batch.flat.push_legacy_sample(&dup);
                        }
                    }
                    let (emitted, dropped) = dedup.ingest(batch);
                    assert_eq!(dropped, (groups_per_thread * samples_per_group) as u64);
                    assert!(emitted.is_empty());
                    let _ = aggr;
                });
            }
        });

        let flushed_dedup = dedup.flush_due(10_000);
        assert_eq!(
            flushed_dedup.sample_count(),
            threads * groups_per_thread * samples_per_group
        );

        // Feed the deduplicated flat samples concurrently across 4 threads into StreamAggregator.
        let all_legacy = flushed_dedup.all_samples_cloned();
        let chunk_size = all_legacy.len() / threads;
        std::thread::scope(|scope| {
            for chunk in all_legacy.chunks(chunk_size) {
                let aggr = Arc::clone(&aggr);
                scope.spawn(move || {
                    let mut b = AgentBatch::new();
                    for s in chunk {
                        b.flat.push_legacy_sample(s);
                    }
                    let (pass, st) = aggr.ingest(b);
                    assert!(pass.is_empty());
                    assert_eq!(st.matched_samples, chunk.len() as u64);
                });
            }
        });

        let out = aggr.flush_due(10_000);
        let total_groups = threads * groups_per_thread;
        assert_eq!(out.samples.len(), total_groups * 3);
        let sum_total: f64 = out
            .samples
            .iter()
            .filter(|s| metric_name(&s.labels) == Some("rpc_requests:sum_samples"))
            .map(|s| s.value)
            .sum();
        assert_eq!(sum_total, (total_groups * samples_per_group) as f64 * 2.0);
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
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p3")], 3.0, 100));
        b.samples
            .push(mk_sample("good_metric", &[("pod", "p1")], 4.0, 100));
        b.samples
            .push(mk_sample("bad_metric", &[("pod", "p1")], 5.0, 200));
        b.samples
            .push(mk_sample("good_metric", &[("pod", "p3")], 6.0, 200));

        let (rej_s, rej_l) = guard.filter_batch(&mut b);
        assert_eq!(rej_s, 1);
        assert_eq!(rej_l, 1);
        assert_eq!(b.samples.len(), 4);
        assert_eq!(guard.stats().tracked_series, 3);
    }

    #[test]
    fn quantile_reservoir_splitmix64_unbiased_on_power_of_two_stream() {
        const N: usize = 16_384; // 2^14 linearly spaced samples 0..16384

        // 1. Direct reservoir check across multiple seeds verifying unbiased even/odd parity
        //    and tight p50/p90/p99 accuracy (raw LCG low-bit modulo exhibits strong parity bias).
        for seed in [0u64, 1, 42, 0xDEAD_BEEF_CAFE_BABE] {
            let mut state = AggrGroupState::new(vec![Label::new("__name__", "lat")], seed, 1_000);
            for v in 0..N {
                state.push_quantile_sample(v as f64);
            }
            assert_eq!(state.quantile_samples.len(), MAX_QUANTILE_SAMPLES_PER_GROUP);

            let even_count = state
                .quantile_samples
                .iter()
                .filter(|&&v| (v as u64).is_multiple_of(2))
                .count();
            let odd_count = state.quantile_samples.len() - even_count;
            let parity_diff = even_count.abs_diff(odd_count);
            assert!(
                parity_diff <= 140,
                "seed={seed:#x}: reservoir parity biased (even={even_count}, odd={odd_count})"
            );

            let mut sorted = state.quantile_samples;
            sorted.sort_by(f64::total_cmp);
            let p50 = compute_quantile(&sorted, 0.50);
            let p90 = compute_quantile(&sorted, 0.90);
            let p99 = compute_quantile(&sorted, 0.99);

            let exp_p50 = 0.50 * ((N - 1) as f64);
            let exp_p90 = 0.90 * ((N - 1) as f64);
            let exp_p99 = 0.99 * ((N - 1) as f64);
            assert!(
                (p50 - exp_p50).abs() <= 450.0,
                "seed={seed:#x}: p50={p50} drifted from expected {exp_p50}"
            );
            assert!(
                (p90 - exp_p90).abs() <= 400.0,
                "seed={seed:#x}: p90={p90} drifted from expected {exp_p90}"
            );
            assert!(
                (p99 - exp_p99).abs() <= 250.0,
                "seed={seed:#x}: p99={p99} drifted from expected {exp_p99}"
            );
        }

        // 2. End-to-end StreamAggregator check over the 2^14 linearly spaced stream.
        let cfg = StreamAggrConfig {
            match_expr: "req_lat_ms".into(),
            interval: Duration::from_secs(10),
            by: vec!["svc".into()],
            without: vec![],
            outputs: vec![StreamAggrOutput::Quantiles(vec![0.5, 0.9, 0.99])],
            drop_input: true,
            keep_metric_names: false,
        };
        let aggr = StreamAggregator::new(&[cfg]).unwrap();
        let mut batch = AgentBatch::new();
        for i in 0..N {
            let s = mk_sample(
                "req_lat_ms",
                &[("svc", "edge")],
                i as f64,
                1_000 + (i as i64) % 5_000,
            );
            batch.flat.push_legacy_sample(&s);
        }
        let (pass, stats) = aggr.ingest(batch);
        assert!(pass.is_empty());
        assert_eq!(stats.matched_samples, N as u64);

        let flushed = aggr.flush_due(10_000);
        let find_q = |q: &str| {
            flushed
                .samples
                .iter()
                .find(|s| {
                    metric_name(&s.labels) == Some("req_lat_ms:quantiles")
                        && get_label(&s.labels, "quantile") == Some(q)
                })
                .map(|s| s.value)
                .unwrap()
        };
        let p50 = find_q("0.5");
        let p90 = find_q("0.9");
        let p99 = find_q("0.99");
        assert!(
            (p50 - 0.50 * ((N - 1) as f64)).abs() <= 450.0,
            "stream_aggr p50={p50}"
        );
        assert!(
            (p90 - 0.90 * ((N - 1) as f64)).abs() <= 400.0,
            "stream_aggr p90={p90}"
        );
        assert!(
            (p99 - 0.99 * ((N - 1) as f64)).abs() <= 250.0,
            "stream_aggr p99={p99}"
        );
    }
}

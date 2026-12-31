//! Complete Prometheus 3.17.0 Native Histogram (`FloatHistogram`) implementation:
//! exponential schemas (-4..=8), custom bucket schema (-53), downscaling, arithmetic,
//! reset detection, bucket trimming (`</`, `>/`), quantile, fraction, avg, stddev, stdvar,
//! and protobuf conversion.
use crate::value::is_stale_nan;
use anyhow::{Result, ensure};
use prost::Message;

pub const CUSTOM_BUCKETS_SCHEMA: i32 = -53;
pub const MIN_EXP_SCHEMA: i32 = -4;
pub const MAX_EXP_SCHEMA: i32 = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CounterResetHint {
    Unknown = 0,
    CounterReset = 1,
    NotCounterReset = 2,
    GaugeType = 3,
}

impl CounterResetHint {
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::CounterReset,
            2 => Self::NotCounterReset,
            3 => Self::GaugeType,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketSpan {
    pub offset: i32,
    pub length: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub lower: f64,
    pub upper: f64,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
    pub count: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FloatHistogram {
    pub counter_reset_hint: CounterResetHint,
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<BucketSpan>,
    pub positive_buckets: Vec<f64>,
    pub negative_spans: Vec<BucketSpan>,
    pub negative_buckets: Vec<f64>,
    pub custom_values: Vec<f64>,
}

impl Default for FloatHistogram {
    fn default() -> Self {
        Self {
            counter_reset_hint: CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 0.0,
            sum: 0.0,
            positive_spans: Vec::new(),
            positive_buckets: Vec::new(),
            negative_spans: Vec::new(),
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        }
    }
}

// Mirror of Prometheus write/v2 Histogram protobuf for direct decoding without cross-crate cycles.
#[derive(Clone, Copy, PartialEq, prost::Oneof)]
enum PbCount {
    #[prost(uint64, tag = "1")]
    Int(u64),
    #[prost(double, tag = "2")]
    Float(f64),
}
#[derive(Clone, Copy, PartialEq, prost::Oneof)]
enum PbZeroCount {
    #[prost(uint64, tag = "6")]
    Int(u64),
    #[prost(double, tag = "7")]
    Float(f64),
}
#[derive(Clone, Copy, PartialEq, Message)]
struct PbSpan {
    #[prost(sint32, tag = "1")]
    offset: i32,
    #[prost(uint32, tag = "2")]
    length: u32,
}
#[derive(Clone, PartialEq, Message)]
struct PbHistogram {
    #[prost(oneof = "PbCount", tags = "1,2")]
    count: Option<PbCount>,
    #[prost(double, tag = "3")]
    sum: f64,
    #[prost(sint32, tag = "4")]
    schema: i32,
    #[prost(double, tag = "5")]
    zero_threshold: f64,
    #[prost(oneof = "PbZeroCount", tags = "6,7")]
    zero_count: Option<PbZeroCount>,
    #[prost(message, repeated, tag = "8")]
    negative_spans: Vec<PbSpan>,
    #[prost(sint64, repeated, tag = "9")]
    negative_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "10")]
    negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    positive_spans: Vec<PbSpan>,
    #[prost(sint64, repeated, tag = "12")]
    positive_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "13")]
    positive_counts: Vec<f64>,
    #[prost(int32, tag = "14")]
    reset_hint: i32,
    #[prost(int64, tag = "15")]
    timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    custom_values: Vec<f64>,
    #[prost(int64, tag = "17")]
    start_timestamp: i64,
}

/// Exact Prometheus exponential bucket boundary for index `idx` at `schema` (-4..=8).
/// Matches `github.com/prometheus/prometheus/model/histogram.getBound`.
pub fn exp_bound(idx: i32, schema: i32) -> f64 {
    let schema = schema.clamp(MIN_EXP_SCHEMA, MAX_EXP_SCHEMA);
    if schema <= 0 {
        let exp = (idx as i64) << (-schema);
        if exp > 1023 {
            return f64::INFINITY;
        }
        if exp < -1074 {
            return 0.0;
        }
        return (2.0f64).powi(exp as i32);
    }
    let scale = 1i64 << schema; // 2^schema
    let q = (idx as i64).div_euclid(scale);
    let r = (idx as i64).rem_euclid(scale);
    // Exact power of 2 when r == 0!
    let base_pow = if r == 0 {
        1.0
    } else {
        (2.0f64).powf((r as f64) / (scale as f64))
    };
    if q > 1023 {
        return f64::INFINITY;
    }
    if q < -1074 {
        return 0.0;
    }
    ldexp(base_pow, q as i32)
}

#[inline]
fn ldexp(x: f64, exp: i32) -> f64 {
    if (-1022..=1023).contains(&exp) {
        x * f64::from_bits(((exp + 1023) as u64) << 52)
    } else {
        let half = exp / 2;
        ldexp(ldexp(x, half), exp - half)
    }
}

/// True iff `spans` is already canonical (positive lengths, strictly separated non-wrapping gaps,
/// and exact bucket count match), so `pairs_to_spans(&expand_spans(...))` is a no-op when no bucket is 0.0.
#[inline]
fn spans_are_canonical(spans: &[BucketSpan], buckets_len: usize) -> bool {
    let mut total = 0usize;
    let mut idx = 0i32;
    for (i, s) in spans.iter().enumerate() {
        if s.length == 0 || (i > 0 && s.offset <= 0) {
            return false;
        }
        let Some(start) = idx.checked_add(s.offset) else {
            return false;
        };
        let Ok(len_i32) = i32::try_from(s.length) else {
            return false;
        };
        let Some(end) = start.checked_add(len_i32) else {
            return false;
        };
        idx = end;
        total = total.saturating_add(s.length as usize);
    }
    total == buckets_len
}

/// Convert raw index-count pairs (sorted by index ascending) into compact spans + counts.
fn pairs_to_spans(pairs: &[(i32, f64)]) -> (Vec<BucketSpan>, Vec<f64>) {
    let mut spans = Vec::new();
    let mut counts = Vec::new();
    let mut prev_end: i32 = 0;
    let mut first = true;
    let mut i = 0;
    while i < pairs.len() {
        if pairs[i].1 == 0.0 {
            i += 1;
            continue;
        }
        let start_idx = pairs[i].0;
        let offset = if first {
            first = false;
            start_idx
        } else {
            start_idx - prev_end
        };
        let mut len = 0u32;
        let mut cur = start_idx;
        while i < pairs.len() && pairs[i].0 == cur {
            if pairs[i].1 == 0.0 {
                // Skip trailing or interior zero runs if long; keep 1-2 zeros only if merging is worth it.
                break;
            }
            counts.push(pairs[i].1);
            len += 1;
            cur += 1;
            i += 1;
        }
        spans.push(BucketSpan {
            offset,
            length: len,
        });
        prev_end = cur;
    }
    (spans, counts)
}

/// Expand spans + counts into sorted `(bucket_index, count)` pairs.
pub fn expand_spans(spans: &[BucketSpan], counts: &[f64]) -> Vec<(i32, f64)> {
    let mut out = Vec::with_capacity(counts.len());
    let mut idx = 0i32;
    let mut pos = 0usize;
    for s in spans {
        idx = idx.wrapping_add(s.offset);
        let take = (s.length as usize).min(counts.len().saturating_sub(pos));
        for _ in 0..take {
            out.push((idx, counts[pos]));
            pos += 1;
            idx = idx.wrapping_add(1);
        }
        if pos >= counts.len() {
            break;
        }
    }
    out
}

impl FloatHistogram {
    pub fn from_proto_bytes(bytes: &[u8]) -> Result<(Self, bool)> {
        let pb = PbHistogram::decode(bytes)?;
        let is_float = matches!(pb.count, Some(PbCount::Float(_)));
        let count = match pb.count {
            Some(PbCount::Int(n)) => n as f64,
            Some(PbCount::Float(f)) => f,
            None => 0.0,
        };
        let zero_count = match pb.zero_count {
            Some(PbZeroCount::Int(n)) => n as f64,
            Some(PbZeroCount::Float(f)) => f,
            None => 0.0,
        };
        let decode_buckets = |deltas: &[i64], fcounts: &[f64]| -> Vec<f64> {
            if is_float {
                fcounts.to_vec()
            } else {
                let mut acc = 0i64;
                let mut out = Vec::with_capacity(deltas.len());
                for &d in deltas {
                    acc += d;
                    out.push(acc as f64);
                }
                out
            }
        };
        let positive_spans = pb
            .positive_spans
            .iter()
            .map(|s| BucketSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect();
        let negative_spans = pb
            .negative_spans
            .iter()
            .map(|s| BucketSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect();
        let h = Self {
            counter_reset_hint: CounterResetHint::from_i32(pb.reset_hint),
            schema: pb.schema,
            zero_threshold: pb.zero_threshold,
            zero_count,
            count,
            sum: pb.sum,
            positive_spans,
            positive_buckets: decode_buckets(&pb.positive_deltas, &pb.positive_counts),
            negative_spans,
            negative_buckets: decode_buckets(&pb.negative_deltas, &pb.negative_counts),
            custom_values: pb.custom_values,
        };
        Ok((h, is_float))
    }

    pub fn is_stale(&self) -> bool {
        is_stale_nan(self.sum)
    }

    pub fn is_custom(&self) -> bool {
        self.schema == CUSTOM_BUCKETS_SCHEMA
    }

    pub fn uses_custom_buckets(&self) -> bool {
        self.schema == CUSTOM_BUCKETS_SCHEMA
    }

    /// Estimate sample-equivalent size for Prometheus `MaxSamples` accounting.
    pub fn sample_size(&self) -> usize {
        let bytes = 64
            + (self.positive_spans.len() + self.negative_spans.len()) * 8
            + (self.positive_buckets.len() + self.negative_buckets.len()) * 8
            + self.custom_values.len() * 8;
        (bytes + 8) / 16
    }

    /// Return all buckets in ascending numeric order (matching Prometheus `AllBucketIterator`).
    pub fn all_buckets(&self) -> Vec<Bucket> {
        let mut out = Vec::new();
        if self.is_custom() {
            let pairs = expand_spans(&self.positive_spans, &self.positive_buckets);
            for (idx, count) in pairs {
                if count == 0.0 || idx < 0 {
                    continue;
                }
                let u = idx as usize;
                let lower = if u == 0 {
                    f64::NEG_INFINITY
                } else {
                    match self.custom_values.get(u - 1) {
                        Some(&v) => v,
                        None => continue,
                    }
                };
                let upper = self.custom_values.get(u).copied().unwrap_or(f64::INFINITY);
                out.push(Bucket {
                    lower,
                    upper,
                    lower_inclusive: u == 0,
                    upper_inclusive: true,
                    count,
                });
            }
            return out;
        }
        // Negative buckets: highest index is most negative! Iterate in reverse index order.
        let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
        for &(idx, count) in neg.iter().rev() {
            if count == 0.0 {
                continue;
            }
            let lower = -exp_bound(idx, self.schema);
            let mut upper = -exp_bound(idx.saturating_sub(1), self.schema);
            if upper < 0.0 && upper > -self.zero_threshold {
                upper = -self.zero_threshold;
            }
            out.push(Bucket {
                lower,
                upper,
                lower_inclusive: true,
                upper_inclusive: false,
                count,
            });
        }
        // Zero bucket: match Prometheus `allFloatBucketIterator.Next()` (`i.h.ZeroCount > 0`)!
        if self.zero_count > 0.0 {
            out.push(Bucket {
                lower: -self.zero_threshold,
                upper: self.zero_threshold,
                lower_inclusive: true,
                upper_inclusive: true,
                count: self.zero_count,
            });
        }
        // Positive buckets: ascending index order.
        let pos = expand_spans(&self.positive_spans, &self.positive_buckets);
        for &(idx, count) in &pos {
            if count == 0.0 {
                continue;
            }
            let mut lower = exp_bound(idx.saturating_sub(1), self.schema);
            let upper = exp_bound(idx, self.schema);
            if lower > 0.0 && lower < self.zero_threshold {
                lower = self.zero_threshold;
            }
            out.push(Bucket {
                lower,
                upper,
                lower_inclusive: false,
                upper_inclusive: true,
                count,
            });
        }
        out
    }

    /// Format histogram matching Prometheus `FloatHistogram.String()` (used by `count_values`).
    pub fn prometheus_string(&self) -> String {
        use crate::format::format_float_go;
        let fmt_b = |b: &Bucket| -> String {
            let l = if b.lower_inclusive { '[' } else { '(' };
            let r = if b.upper_inclusive { ']' } else { ')' };
            format!(
                "{}{},{}{}:{}",
                l,
                format_float_go(b.lower),
                format_float_go(b.upper),
                r,
                format_float_go(b.count)
            )
        };
        let mut s = format!(
            "{{count:{}, sum:{}",
            format_float_go(self.count),
            format_float_go(self.sum)
        );
        if self.is_custom() {
            for b in self.all_buckets() {
                s.push_str(", ");
                s.push_str(&fmt_b(&b));
            }
            s.push('}');
            return s;
        }
        let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
        for &(idx, count) in neg.iter().rev() {
            if count == 0.0 {
                continue;
            }
            let b = Bucket {
                lower: -exp_bound(idx, self.schema),
                upper: -exp_bound(idx.saturating_sub(1), self.schema),
                lower_inclusive: true,
                upper_inclusive: false,
                count,
            };
            s.push_str(", ");
            s.push_str(&fmt_b(&b));
        }
        if self.zero_count != 0.0 {
            let b = Bucket {
                lower: -self.zero_threshold,
                upper: self.zero_threshold,
                lower_inclusive: true,
                upper_inclusive: true,
                count: self.zero_count,
            };
            s.push_str(", ");
            s.push_str(&fmt_b(&b));
        }
        let pos = expand_spans(&self.positive_spans, &self.positive_buckets);
        for &(idx, count) in &pos {
            if count == 0.0 {
                continue;
            }
            let b = Bucket {
                lower: exp_bound(idx.saturating_sub(1), self.schema),
                upper: exp_bound(idx, self.schema),
                lower_inclusive: false,
                upper_inclusive: true,
                count,
            };
            s.push_str(", ");
            s.push_str(&fmt_b(&b));
        }
        s.push('}');
        s
    }

    /// Semantic equality matching Prometheus `FloatHistogram.Equals` (ignores CounterResetHint and empty spans).
    pub fn prom_eq(&self, other: &Self) -> bool {
        let feq = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan());
        if self.schema != other.schema
            || !feq(self.zero_threshold, other.zero_threshold)
            || !feq(self.zero_count, other.zero_count)
            || !feq(self.count, other.count)
            || !feq(self.sum, other.sum)
            || self.custom_values != other.custom_values
        {
            return false;
        }
        let clean = |spans: &[BucketSpan], buckets: &[f64]| -> Vec<(i32, f64)> {
            expand_spans(spans, buckets)
                .into_iter()
                .filter(|&(_, c)| c != 0.0)
                .collect()
        };
        let pa = clean(&self.positive_spans, &self.positive_buckets);
        let pb = clean(&other.positive_spans, &other.positive_buckets);
        if pa.len() != pb.len() || !pa.iter().zip(&pb).all(|(x, y)| x.0 == y.0 && feq(x.1, y.1)) {
            return false;
        }
        let na = clean(&self.negative_spans, &self.negative_buckets);
        let nb = clean(&other.negative_spans, &other.negative_buckets);
        na.len() == nb.len() && na.iter().zip(&nb).all(|(x, y)| x.0 == y.0 && feq(x.1, y.1))
    }

    pub fn compact(&mut self) {
        let pos = expand_spans(&self.positive_spans, &self.positive_buckets);
        let (ps, pb) = pairs_to_spans(&pos);
        self.positive_spans = ps;
        self.positive_buckets = pb;
        let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
        let (ns, nb) = pairs_to_spans(&neg);
        self.negative_spans = ns;
        self.negative_buckets = nb;
    }

    /// Downscale exponential histogram from `self.schema` to lower `target_schema`.
    pub fn downscale(&mut self, target_schema: i32) {
        if self.is_custom() || target_schema >= self.schema {
            return;
        }
        let shift = ((self.schema - target_schema) as u32).min(31);
        let merge_side = |spans: &[BucketSpan], counts: &[f64]| -> (Vec<BucketSpan>, Vec<f64>) {
            let expanded = expand_spans(spans, counts);
            let mut merged: Vec<(i32, f64)> = Vec::new();
            for (idx, c) in expanded {
                // Prometheus bucket index mapping when downscaling by `shift`:
                // new_idx = ((idx - 1) >> shift) + 1
                let new_idx = (idx.saturating_sub(1) >> shift).saturating_add(1);
                if let Some(last) = merged.last_mut()
                    && last.0 == new_idx
                {
                    last.1 += c;
                } else {
                    merged.push((new_idx, c));
                }
            }
            pairs_to_spans(&merged)
        };
        let (ps, pb) = merge_side(&self.positive_spans, &self.positive_buckets);
        self.positive_spans = ps;
        self.positive_buckets = pb;
        let (ns, nb) = merge_side(&self.negative_spans, &self.negative_buckets);
        self.negative_spans = ns;
        self.negative_buckets = nb;
        self.schema = target_schema;
    }

    /// Check whether widening `self.zero_threshold` to `target` splits a populated bucket
    /// (matching Prometheus `zeroCountForLargerThreshold`: returns true if `newThreshold != target`).
    fn threshold_splits_populated_bucket(&self, target: f64) -> bool {
        if self.is_custom() || target <= self.zero_threshold {
            return false;
        }
        let schema = self.schema;
        for (spans, counts) in [
            (&self.positive_spans, &self.positive_buckets),
            (&self.negative_spans, &self.negative_buckets),
        ] {
            for (idx, c) in expand_spans(spans, counts) {
                if c == 0.0 {
                    continue;
                }
                let lo = exp_bound(idx.saturating_sub(1), schema).max(self.zero_threshold);
                let hi = exp_bound(idx, schema);
                if lo < target && target < hi {
                    return true;
                }
            }
        }
        false
    }

    /// Widen zero threshold to `target` by folding buckets completely inside `[-target, target]`
    /// into `zero_count`.
    fn widen_zero_threshold(&mut self, target: f64) {
        if self.is_custom() || target <= self.zero_threshold {
            return;
        }
        let schema = self.schema;
        let mut fold_side = |spans: &mut Vec<BucketSpan>, counts: &mut Vec<f64>| {
            let expanded = expand_spans(spans, counts);
            let mut keep = Vec::with_capacity(expanded.len());
            for (idx, c) in expanded {
                if exp_bound(idx, schema) <= target {
                    self.zero_count += c;
                } else {
                    keep.push((idx, c));
                }
            }
            let (s, b) = pairs_to_spans(&keep);
            *spans = s;
            *counts = b;
        };
        fold_side(&mut self.positive_spans, &mut self.positive_buckets);
        fold_side(&mut self.negative_spans, &mut self.negative_buckets);
        self.zero_threshold = target;
    }

    /// Detect counter reset comparing `self` (current) against `prev` (previous sample).
    pub fn detect_reset(&self, prev: &FloatHistogram) -> bool {
        if self.counter_reset_hint == CounterResetHint::CounterReset {
            return true;
        }
        if self.counter_reset_hint == CounterResetHint::NotCounterReset {
            return false;
        }
        if self.count < prev.count {
            return true;
        }
        if self.is_custom() != prev.is_custom() {
            return true;
        }
        if self.is_custom() {
            if self.custom_values == prev.custom_values {
                if self.positive_spans == prev.positive_spans
                    && self.positive_buckets.len() == prev.positive_buckets.len()
                {
                    return zm_core::kernel::promql::hist_decreased(
                        &prev.positive_buckets,
                        &self.positive_buckets,
                    );
                }
                let a = expand_spans(&self.positive_spans, &self.positive_buckets);
                let b = expand_spans(&prev.positive_spans, &prev.positive_buckets);
                return side_decreased(&b, &a);
            }
            return custom_buckets_decreased(
                &self.positive_spans,
                &self.positive_buckets,
                &self.custom_values,
                &prev.positive_spans,
                &prev.positive_buckets,
                &prev.custom_values,
            );
        }
        if self.schema > prev.schema || self.zero_threshold < prev.zero_threshold {
            return true;
        }
        let owned;
        let p: &FloatHistogram =
            if self.schema == prev.schema && self.zero_threshold == prev.zero_threshold {
                prev
            } else {
                let mut tmp = prev.clone();
                if self.schema < tmp.schema {
                    tmp.downscale(self.schema);
                }
                if self.zero_threshold > tmp.zero_threshold {
                    if tmp.threshold_splits_populated_bucket(self.zero_threshold) {
                        return true;
                    }
                    tmp.widen_zero_threshold(self.zero_threshold);
                }
                owned = tmp;
                &owned
            };
        if self.zero_count < p.zero_count {
            return true;
        }
        if self.positive_spans == p.positive_spans
            && self.positive_buckets.len() == p.positive_buckets.len()
        {
            if zm_core::kernel::promql::hist_decreased(&p.positive_buckets, &self.positive_buckets)
            {
                return true;
            }
        } else {
            let pa = expand_spans(&self.positive_spans, &self.positive_buckets);
            let pb = expand_spans(&p.positive_spans, &p.positive_buckets);
            if side_decreased(&pb, &pa) {
                return true;
            }
        }
        if self.negative_spans == p.negative_spans
            && self.negative_buckets.len() == p.negative_buckets.len()
        {
            zm_core::kernel::promql::hist_decreased(&p.negative_buckets, &self.negative_buckets)
        } else {
            let na = expand_spans(&self.negative_spans, &self.negative_buckets);
            let nb = expand_spans(&p.negative_spans, &p.negative_buckets);
            side_decreased(&nb, &na)
        }
    }

    pub fn mul(&mut self, factor: f64) {
        self.count *= factor;
        self.sum *= factor;
        self.zero_count *= factor;
        let pos_hz = zm_core::kernel::promql::hist_scale(&mut self.positive_buckets, factor, false);
        let neg_hz = zm_core::kernel::promql::hist_scale(&mut self.negative_buckets, factor, false);
        if factor < 0.0 {
            self.counter_reset_hint = CounterResetHint::GaugeType;
        }
        if pos_hz || !spans_are_canonical(&self.positive_spans, self.positive_buckets.len()) {
            let pos = expand_spans(&self.positive_spans, &self.positive_buckets);
            let (ps, pb) = pairs_to_spans(&pos);
            self.positive_spans = ps;
            self.positive_buckets = pb;
        }
        if neg_hz || !spans_are_canonical(&self.negative_spans, self.negative_buckets.len()) {
            let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
            let (ns, nb) = pairs_to_spans(&neg);
            self.negative_spans = ns;
            self.negative_buckets = nb;
        }
    }

    pub fn div(&mut self, divisor: f64) {
        self.count /= divisor;
        self.sum /= divisor;
        self.zero_count /= divisor;
        if divisor == 0.0 {
            self.positive_spans.clear();
            self.positive_buckets.clear();
            self.negative_spans.clear();
            self.negative_buckets.clear();
            return;
        }
        let pos_hz = zm_core::kernel::promql::hist_scale(&mut self.positive_buckets, divisor, true);
        let neg_hz = zm_core::kernel::promql::hist_scale(&mut self.negative_buckets, divisor, true);
        if divisor < 0.0 {
            self.counter_reset_hint = CounterResetHint::GaugeType;
        }
        if pos_hz || !spans_are_canonical(&self.positive_spans, self.positive_buckets.len()) {
            let pos = expand_spans(&self.positive_spans, &self.positive_buckets);
            let (ps, pb) = pairs_to_spans(&pos);
            self.positive_spans = ps;
            self.positive_buckets = pb;
        }
        if neg_hz || !spans_are_canonical(&self.negative_spans, self.negative_buckets.len()) {
            let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
            let (ns, nb) = pairs_to_spans(&neg);
            self.negative_spans = ns;
            self.negative_buckets = nb;
        }
    }

    /// Adjust counter reset hint on histogram addition/subtraction (matching Prometheus `adjustCounterReset`).
    /// Returns `true` on direct collision between `CounterReset` and `NotCounterReset`.
    pub fn adjust_counter_reset(&mut self, other: &FloatHistogram) -> bool {
        match (self.counter_reset_hint, other.counter_reset_hint) {
            (a, b) if a == b => false,
            (CounterResetHint::GaugeType, _) => false,
            (_, CounterResetHint::GaugeType) => {
                self.counter_reset_hint = CounterResetHint::GaugeType;
                false
            }
            (CounterResetHint::Unknown, _) => false,
            (_, CounterResetHint::Unknown) => {
                self.counter_reset_hint = CounterResetHint::Unknown;
                false
            }
            _ => {
                self.counter_reset_hint = CounterResetHint::Unknown;
                true
            }
        }
    }

    /// Add `other` into `self`. Returns `Ok((nhcb_reconciled, counter_reset_collision))`
    /// or `Err` if exponential vs custom schemas mix.
    pub fn add(&mut self, other: &FloatHistogram) -> Result<(bool, bool)> {
        self.combine(other, 1.0)
    }

    /// Subtract `other` from `self`. Returns `Ok((nhcb_reconciled, counter_reset_collision))`
    /// or `Err` if exponential vs custom schemas mix.
    pub fn sub(&mut self, other: &FloatHistogram) -> Result<(bool, bool)> {
        self.combine(other, -1.0)
    }

    fn combine(&mut self, other: &FloatHistogram, sign: f64) -> Result<(bool, bool)> {
        ensure!(
            self.is_custom() == other.is_custom(),
            "cannot combine exponential and custom-bucket histograms"
        );
        let collision = self.adjust_counter_reset(other);
        if self.is_custom() {
            self.count += sign * other.count;
            self.sum += sign * other.sum;
            if self.custom_values == other.custom_values {
                if self.positive_spans == other.positive_spans
                    && self.positive_buckets.len() == other.positive_buckets.len()
                {
                    let mut has_zero = false;
                    if sign > 0.0 {
                        for (a, &b) in self
                            .positive_buckets
                            .iter_mut()
                            .zip(&other.positive_buckets)
                        {
                            *a += b;
                            has_zero |= *a == 0.0;
                        }
                    } else {
                        for (a, &b) in self
                            .positive_buckets
                            .iter_mut()
                            .zip(&other.positive_buckets)
                        {
                            *a -= b;
                            has_zero |= *a == 0.0;
                        }
                    }
                    if has_zero {
                        let pairs = expand_spans(&self.positive_spans, &self.positive_buckets);
                        let (ps, pb) = pairs_to_spans(&pairs);
                        self.positive_spans = ps;
                        self.positive_buckets = pb;
                    }
                    return Ok((false, collision));
                }
                let a = expand_spans(&self.positive_spans, &self.positive_buckets);
                let b = expand_spans(&other.positive_spans, &other.positive_buckets);
                let merged = combine_pairs(&a, &b, sign);
                let (ps, pb) = pairs_to_spans(&merged);
                self.positive_spans = ps;
                self.positive_buckets = pb;
                return Ok((false, collision));
            }
            let intersected =
                intersect_custom_bucket_bounds(&self.custom_values, &other.custom_values);
            let (ps, pb) = add_custom_buckets_with_mismatches(
                sign < 0.0,
                &self.positive_spans,
                &self.positive_buckets,
                &self.custom_values,
                &other.positive_spans,
                &other.positive_buckets,
                &other.custom_values,
                &intersected,
            );
            self.custom_values = intersected;
            self.positive_spans = ps;
            self.positive_buckets = pb;
            return Ok((true, collision));
        }
        let target_schema = self.schema.min(other.schema);
        if self.schema > target_schema {
            self.downscale(target_schema);
        }
        let owned_rhs;
        let rhs: &FloatHistogram =
            if other.schema == target_schema && other.zero_threshold >= self.zero_threshold {
                if self.zero_threshold < other.zero_threshold {
                    self.widen_zero_threshold(other.zero_threshold);
                }
                other
            } else {
                let mut tmp = other.clone();
                if tmp.schema > target_schema {
                    tmp.downscale(target_schema);
                }
                let target_zt = self.zero_threshold.max(tmp.zero_threshold);
                if self.zero_threshold < target_zt {
                    self.widen_zero_threshold(target_zt);
                }
                if tmp.zero_threshold < target_zt {
                    tmp.widen_zero_threshold(target_zt);
                }
                owned_rhs = tmp;
                &owned_rhs
            };
        self.count += sign * rhs.count;
        self.sum += sign * rhs.sum;
        self.zero_count += sign * rhs.zero_count;
        if self.positive_spans == rhs.positive_spans
            && self.positive_buckets.len() == rhs.positive_buckets.len()
        {
            let mut has_zero = false;
            if sign > 0.0 {
                for (a, &b) in self.positive_buckets.iter_mut().zip(&rhs.positive_buckets) {
                    *a += b;
                    has_zero |= *a == 0.0;
                }
            } else {
                for (a, &b) in self.positive_buckets.iter_mut().zip(&rhs.positive_buckets) {
                    *a -= b;
                    has_zero |= *a == 0.0;
                }
            }
            if has_zero {
                let pairs = expand_spans(&self.positive_spans, &self.positive_buckets);
                let (ps, pbuf) = pairs_to_spans(&pairs);
                self.positive_spans = ps;
                self.positive_buckets = pbuf;
            }
        } else {
            let pa = expand_spans(&self.positive_spans, &self.positive_buckets);
            let pb = expand_spans(&rhs.positive_spans, &rhs.positive_buckets);
            let (ps, pbuf) = pairs_to_spans(&combine_pairs(&pa, &pb, sign));
            self.positive_spans = ps;
            self.positive_buckets = pbuf;
        }
        if self.negative_spans == rhs.negative_spans
            && self.negative_buckets.len() == rhs.negative_buckets.len()
        {
            let mut has_zero = false;
            if sign > 0.0 {
                for (a, &b) in self.negative_buckets.iter_mut().zip(&rhs.negative_buckets) {
                    *a += b;
                    has_zero |= *a == 0.0;
                }
            } else {
                for (a, &b) in self.negative_buckets.iter_mut().zip(&rhs.negative_buckets) {
                    *a -= b;
                    has_zero |= *a == 0.0;
                }
            }
            if has_zero {
                let pairs = expand_spans(&self.negative_spans, &self.negative_buckets);
                let (ns, nbuf) = pairs_to_spans(&pairs);
                self.negative_spans = ns;
                self.negative_buckets = nbuf;
            }
        } else {
            let na = expand_spans(&self.negative_spans, &self.negative_buckets);
            let nb = expand_spans(&rhs.negative_spans, &rhs.negative_buckets);
            let (ns, nbuf) = pairs_to_spans(&combine_pairs(&na, &nb, sign));
            self.negative_spans = ns;
            self.negative_buckets = nbuf;
        }
        Ok((false, collision))
    }

    /// Bucket trimming for `</` (`is_upper_trim = true`) and `>/` (`is_upper_trim = false`),
    /// matching Prometheus 3.17.0 `FloatHistogram.TrimUpper` / `TrimLower`.
    pub fn trim_buckets(&mut self, rhs: f64, is_upper_trim: bool) {
        let is_custom = self.is_custom();
        let has_neg = !is_custom && self.negative_buckets.iter().any(|&c| c > 0.0);
        let has_pos = !is_custom && self.positive_buckets.iter().any(|&c| c > 0.0);
        let mut updated_count = 0.0;
        let mut updated_sum = 0.0;
        let mut trimmed_any = false;

        if is_custom {
            let mut keep = Vec::new();
            for (idx, c) in expand_spans(&self.positive_spans, &self.positive_buckets) {
                if c == 0.0 || idx < 0 {
                    continue;
                }
                let u = idx as usize;
                let lower = if u == 0 {
                    f64::NEG_INFINITY
                } else {
                    match self.custom_values.get(u - 1) {
                        Some(&v) => v,
                        None => continue,
                    }
                };
                let upper = self.custom_values.get(u).copied().unwrap_or(f64::INFINITY);
                let b = Bucket {
                    lower,
                    upper,
                    lower_inclusive: u == 0,
                    upper_inclusive: true,
                    count: c,
                };
                let (keep_c, mid) = trim_single_bucket(&b, rhs, is_upper_trim, true, true);
                if keep_c != c {
                    trimmed_any = true;
                }
                if keep_c > 0.0 {
                    keep.push((idx, keep_c));
                }
                updated_count += keep_c;
                updated_sum += mid * keep_c;
            }
            if trimmed_any {
                let (ps, pb) = pairs_to_spans(&keep);
                self.positive_spans = ps;
                self.positive_buckets = pb;
                self.count = updated_count;
                self.sum = updated_sum;
                self.compact();
            }
            return;
        }

        let schema = self.schema;
        let mut keep_pos = Vec::new();
        for (idx, c) in expand_spans(&self.positive_spans, &self.positive_buckets) {
            if c == 0.0 {
                continue;
            }
            let mut lower = exp_bound(idx.saturating_sub(1), schema);
            let upper = exp_bound(idx, schema);
            if lower > 0.0 && lower < self.zero_threshold {
                lower = self.zero_threshold;
            }
            let b = Bucket {
                lower,
                upper,
                lower_inclusive: false,
                upper_inclusive: true,
                count: c,
            };
            let (keep_c, mid) = trim_single_bucket(&b, rhs, is_upper_trim, true, false);
            if keep_c != c {
                trimmed_any = true;
            }
            if keep_c > 0.0 {
                keep_pos.push((idx, keep_c));
            }
            updated_count += keep_c;
            updated_sum += mid * keep_c;
        }

        let mut keep_neg = Vec::new();
        for (idx, c) in expand_spans(&self.negative_spans, &self.negative_buckets) {
            if c == 0.0 {
                continue;
            }
            let lower = -exp_bound(idx, schema);
            let mut upper = -exp_bound(idx.saturating_sub(1), schema);
            if upper < 0.0 && upper > -self.zero_threshold {
                upper = -self.zero_threshold;
            }
            let b = Bucket {
                lower,
                upper,
                lower_inclusive: true,
                upper_inclusive: false,
                count: c,
            };
            let (keep_c, mid) = trim_single_bucket(&b, rhs, is_upper_trim, false, false);
            if keep_c != c {
                trimmed_any = true;
            }
            if keep_c > 0.0 {
                keep_neg.push((idx, keep_c));
            }
            updated_count += keep_c;
            updated_sum += mid * keep_c;
        }

        if self.zero_count > 0.0 {
            let mut lo = -self.zero_threshold;
            let mut hi = self.zero_threshold;
            if has_neg && !has_pos {
                hi = 0.0;
            } else if has_pos && !has_neg {
                lo = 0.0;
            }
            let (keep_c, mid) = if is_upper_trim {
                if rhs <= lo {
                    (0.0, 0.0)
                } else if rhs >= hi {
                    (self.zero_count, (lo + hi) * 0.5)
                } else {
                    let frac = (rhs - lo) / (hi - lo);
                    (self.zero_count * frac, (lo + rhs) * 0.5)
                }
            } else if rhs <= lo {
                (self.zero_count, (lo + hi) * 0.5)
            } else if rhs >= hi {
                (0.0, 0.0)
            } else {
                let frac = (hi - rhs) / (hi - lo);
                (self.zero_count * frac, (rhs + hi) * 0.5)
            };
            if keep_c != self.zero_count {
                self.zero_count = keep_c;
                trimmed_any = true;
            }
            updated_count += keep_c;
            updated_sum += mid * keep_c;
        }

        if trimmed_any {
            let (ps, pb) = pairs_to_spans(&keep_pos);
            let (ns, nb) = pairs_to_spans(&keep_neg);
            self.positive_spans = ps;
            self.positive_buckets = pb;
            self.negative_spans = ns;
            self.negative_buckets = nb;
            self.count = updated_count;
            self.sum = updated_sum;
            self.compact();
        }
    }

    pub fn avg(&self) -> f64 {
        if self.count == 0.0 {
            f64::NAN
        } else {
            self.sum / self.count
        }
    }

    pub fn stdvar(&self) -> f64 {
        let mean = self.sum / self.count;
        let mut variance = 0.0;
        let mut c_var = 0.0;
        for b in self.all_buckets() {
            if b.count == 0.0 {
                continue;
            }
            let val = if self.is_custom() {
                (b.upper + b.lower) / 2.0
            } else if b.lower <= 0.0 && b.upper >= 0.0 {
                0.0
            } else {
                let g = (b.upper * b.lower).sqrt();
                if b.upper < 0.0 { -g } else { g }
            };
            let d = val - mean;
            crate::aggregators::kahan_add(&mut variance, &mut c_var, b.count * d * d);
        }
        (variance + c_var) / self.count
    }

    pub fn stddev(&self) -> f64 {
        self.stdvar().sqrt()
    }

    /// Prometheus 3.17.0 native histogram quantile (exponential & custom buckets).
    pub fn quantile(&self, q: f64) -> (f64, QuantileNanInfo) {
        if q < 0.0 {
            return (f64::NEG_INFINITY, QuantileNanInfo::None);
        }
        if q > 1.0 {
            return (f64::INFINITY, QuantileNanInfo::None);
        }
        if self.count == 0.0 || q.is_nan() {
            return (f64::NAN, QuantileNanInfo::None);
        }
        let forward = self.sum.is_nan() || q < 0.5;
        let mut rank = if forward {
            q * self.count
        } else {
            (1.0 - q) * self.count
        };
        let buckets = self.all_buckets();
        if buckets.is_empty() {
            if self.sum.is_nan() && rank > 0.0 {
                return (f64::NAN, QuantileNanInfo::NanResult);
            }
            return (f64::NAN, QuantileNanInfo::None);
        }
        let mut count = 0.0;
        let mut chosen: Option<Bucket> = None;
        let mut remaining_count = 0.0;
        if forward {
            let mut it = buckets.into_iter();
            for b in it.by_ref() {
                if b.count == 0.0 {
                    continue;
                }
                count += b.count;
                chosen = Some(b);
                if count >= rank {
                    break;
                }
            }
            if self.sum.is_nan() {
                for b in it {
                    remaining_count += b.count;
                }
            }
        } else {
            for b in buckets.into_iter().rev() {
                if b.count == 0.0 {
                    continue;
                }
                count += b.count;
                chosen = Some(b);
                if count >= rank {
                    break;
                }
            }
        }
        let Some(mut bucket) = chosen else {
            if self.sum.is_nan() && rank > 0.0 {
                return (f64::NAN, QuantileNanInfo::NanResult);
            }
            return (f64::NAN, QuantileNanInfo::None);
        };
        if !self.is_custom() && bucket.lower < 0.0 && bucket.upper > 0.0 {
            if self.negative_buckets.is_empty() && !self.positive_buckets.is_empty() {
                bucket.lower = 0.0;
            } else if self.positive_buckets.is_empty() && !self.negative_buckets.is_empty() {
                bucket.upper = 0.0;
            }
        } else if self.is_custom() {
            if bucket.lower == f64::NEG_INFINITY {
                if bucket.upper <= 0.0 {
                    return (bucket.upper, QuantileNanInfo::None);
                }
                bucket.lower = 0.0;
            } else if bucket.upper == f64::INFINITY {
                return (bucket.lower, QuantileNanInfo::None);
            }
        }
        if count > self.count {
            count = self.count;
        }
        if count < rank {
            if self.sum.is_nan() {
                return (f64::NAN, QuantileNanInfo::NanResult);
            }
            return (bucket.upper, QuantileNanInfo::None);
        }
        if forward {
            rank -= count - bucket.count;
        } else {
            rank = count - rank;
        }
        let nan_info = if self.sum.is_nan() && (count + remaining_count) < self.count {
            QuantileNanInfo::NanSkew
        } else {
            QuantileNanInfo::None
        };
        let frac = rank / bucket.count;
        if self.is_custom() || (bucket.lower <= 0.0 && bucket.upper >= 0.0) {
            return (
                bucket.lower + (bucket.upper - bucket.lower) * frac,
                nan_info,
            );
        }
        let log_lower = bucket.lower.abs().log2();
        let log_upper = bucket.upper.abs().log2();
        let res = if bucket.lower > 0.0 {
            (log_lower + (log_upper - log_lower) * frac).exp2()
        } else {
            -(log_upper + (log_lower - log_upper) * (1.0 - frac)).exp2()
        };
        (res, nan_info)
    }

    /// Prometheus 3.17.0 `HistogramFraction(lower, upper, h)` exact port.
    /// Returns `(fraction, has_nan_observations_excluded)`.
    pub fn fraction(&self, lower: f64, upper: f64) -> (f64, bool) {
        if self.count == 0.0 || lower.is_nan() || upper.is_nan() {
            return (f64::NAN, false);
        }
        if lower >= upper {
            return (0.0, false);
        }
        let mut count = 0.0;
        let mut rank = 0.0;
        let mut lower_rank = 0.0;
        let mut upper_rank = 0.0;
        let mut lower_set = false;
        let mut upper_set = false;
        let has_neg = !self.negative_buckets.is_empty();
        let has_pos = !self.positive_buckets.is_empty();
        let is_custom = self.is_custom();

        let all = self.all_buckets();
        let mut it = all.into_iter();
        for mut b in it.by_ref() {
            count += b.count;
            let mut zero_bucket = false;
            if is_custom {
                if b.lower == f64::NEG_INFINITY && b.upper > 0.0 {
                    b.lower = 0.0;
                }
            } else if b.lower <= 0.0 && b.upper >= 0.0 {
                zero_bucket = true;
                if !has_neg && has_pos {
                    b.lower = 0.0;
                } else if !has_pos && has_neg {
                    b.upper = 0.0;
                }
            }

            let interp = |v: f64, b: &Bucket, rank: f64, linear: bool| -> f64 {
                if linear && b.lower == f64::NEG_INFINITY {
                    return b.count;
                }
                rank + b.count * bucket_fraction_below(b, v, linear)
            };

            if !lower_set && b.lower >= lower {
                lower_rank = rank;
                lower_set = true;
            }
            if !upper_set && b.lower >= upper {
                upper_rank = rank;
                upper_set = true;
            }
            if lower_set && upper_set {
                break;
            }
            let linear = is_custom || zero_bucket;
            if !lower_set && b.lower < lower && b.upper > lower {
                lower_rank = interp(lower, &b, rank, linear);
                lower_set = true;
            }
            if !upper_set && b.lower < upper && b.upper > upper {
                upper_rank = interp(upper, &b, rank, linear);
                upper_set = true;
            }
            if lower_set && upper_set {
                break;
            }
            rank = count;
        }
        let mut total_bucket_count = count;
        if self.sum.is_nan() {
            for b in it {
                total_bucket_count += b.count;
            }
        }
        let has_nan = self.sum.is_nan() && total_bucket_count < self.count;

        let total = if self.count > count {
            self.count
        } else {
            count
        };
        if !lower_set || lower_rank > count {
            lower_rank = count;
        }
        if !upper_set || upper_rank > count {
            upper_rank = count;
        }
        if total == 0.0 {
            return (f64::NAN, has_nan);
        }
        let frac = (upper_rank - lower_rank) / total;
        let clamped = frac.clamp(0.0, 1.0);
        (clamped, has_nan)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantileNanInfo {
    None,
    NanResult,
    NanSkew,
}

#[derive(Clone, Copy, Debug)]
pub struct ClassicMonoFix {
    pub min_bucket: f64,
    pub max_bucket: f64,
    pub max_diff: f64,
}

/// Kahan-compensated + overflow-safe incremental accumulator for `sum`, `avg`,
/// `sum_over_time`, and `avg_over_time` on native histograms (matching Prometheus 3.17.0).
pub struct HistAccumulator {
    acc: FloatHistogram,
    sum_c: f64,
    count_c: f64,
    zero_c: f64,
    pos_c: Vec<f64>,
    neg_c: Vec<f64>,
    n: usize,
    is_avg: bool,
    incremental: bool,
    counter_reset_seen: bool,
    not_counter_reset_seen: bool,
    reconciled: bool,
}

impl HistAccumulator {
    pub fn new(first: FloatHistogram, is_avg: bool) -> Self {
        let pos_len = first.positive_buckets.len();
        let neg_len = first.negative_buckets.len();
        let cr = first.counter_reset_hint == CounterResetHint::CounterReset;
        let ncr = first.counter_reset_hint == CounterResetHint::NotCounterReset;
        Self {
            acc: first,
            sum_c: 0.0,
            count_c: 0.0,
            zero_c: 0.0,
            pos_c: vec![0.0; pos_len],
            neg_c: vec![0.0; neg_len],
            n: 1,
            is_avg,
            incremental: false,
            counter_reset_seen: cr,
            not_counter_reset_seen: ncr,
            reconciled: false,
        }
    }

    pub fn counter_reset_collision(&self) -> bool {
        self.counter_reset_seen && self.not_counter_reset_seen
    }

    pub fn reconciled(&self) -> bool {
        self.reconciled
    }

    pub fn add(&mut self, other: &FloatHistogram) -> Result<bool> {
        ensure!(
            self.acc.is_custom() == other.is_custom(),
            "cannot combine exponential and custom-bucket histograms"
        );
        match other.counter_reset_hint {
            CounterResetHint::CounterReset => self.counter_reset_seen = true,
            CounterResetHint::NotCounterReset => self.not_counter_reset_seen = true,
            _ => {}
        }
        self.acc.adjust_counter_reset(other);
        self.n += 1;
        let n_f = self.n as f64;
        let prev_n = (self.n - 1) as f64;

        let owned_rhs;
        let mut reconciled = false;
        let rhs: &FloatHistogram = if self.acc.is_custom() {
            if self.acc.custom_values == other.custom_values {
                other
            } else {
                let mut tmp = other.clone();
                let intersected =
                    intersect_custom_bucket_bounds(&self.acc.custom_values, &tmp.custom_values);
                let (ps, pb) = add_custom_buckets_with_mismatches(
                    false,
                    &self.acc.positive_spans,
                    &self.acc.positive_buckets,
                    &self.acc.custom_values,
                    &[],
                    &[],
                    &[],
                    &intersected,
                );
                self.acc.positive_spans = ps;
                self.acc.positive_buckets = pb;
                self.pos_c = vec![0.0; self.acc.positive_buckets.len()];
                self.acc.custom_values = intersected.clone();

                let (rps, rpb) = add_custom_buckets_with_mismatches(
                    false,
                    &tmp.positive_spans,
                    &tmp.positive_buckets,
                    &tmp.custom_values,
                    &[],
                    &[],
                    &[],
                    &intersected,
                );
                tmp.positive_spans = rps;
                tmp.positive_buckets = rpb;
                tmp.custom_values = intersected;
                reconciled = true;
                self.reconciled = true;
                owned_rhs = tmp;
                &owned_rhs
            }
        } else {
            let target_schema = self.acc.schema.min(other.schema);
            if self.acc.schema > target_schema {
                self.acc.downscale(target_schema);
                self.pos_c = vec![0.0; self.acc.positive_buckets.len()];
                self.neg_c = vec![0.0; self.acc.negative_buckets.len()];
            }
            if other.schema == target_schema && other.zero_threshold >= self.acc.zero_threshold {
                if self.acc.zero_threshold < other.zero_threshold {
                    self.acc.widen_zero_threshold(other.zero_threshold);
                    self.pos_c = vec![0.0; self.acc.positive_buckets.len()];
                    self.neg_c = vec![0.0; self.acc.negative_buckets.len()];
                }
                other
            } else {
                let mut tmp = other.clone();
                if tmp.schema > target_schema {
                    tmp.downscale(target_schema);
                }
                let target_zt = self.acc.zero_threshold.max(tmp.zero_threshold);
                if self.acc.zero_threshold < target_zt {
                    self.acc.widen_zero_threshold(target_zt);
                    self.pos_c = vec![0.0; self.acc.positive_buckets.len()];
                    self.neg_c = vec![0.0; self.acc.negative_buckets.len()];
                }
                if tmp.zero_threshold < target_zt {
                    tmp.widen_zero_threshold(target_zt);
                }
                owned_rhs = tmp;
                &owned_rhs
            }
        };

        // Check whether adding would overflow count/sum/zero/buckets in avg mode (matching FloatHistogram.HasOverflow).
        if self.is_avg && !self.incremental {
            let bucket_overflows =
                |a_s: &[BucketSpan], a_b: &[f64], b_s: &[BucketSpan], b_b: &[f64]| -> bool {
                    if a_s == b_s && a_b.len() == b_b.len() {
                        return a_b
                            .iter()
                            .zip(b_b)
                            .any(|(&a, &b)| (a + b).is_infinite() && !b.is_infinite());
                    }
                    let pa = expand_spans(a_s, a_b);
                    let pb = expand_spans(b_s, b_b);
                    let (mut i, mut j) = (0, 0);
                    while i < pa.len() && j < pb.len() {
                        if pa[i].0 < pb[j].0 {
                            i += 1;
                        } else if pa[i].0 > pb[j].0 {
                            j += 1;
                        } else {
                            if (pa[i].1 + pb[j].1).is_infinite() && !pb[j].1.is_infinite() {
                                return true;
                            }
                            i += 1;
                            j += 1;
                        }
                    }
                    false
                };
            let overflows = (self.acc.count + rhs.count).is_infinite() && !rhs.count.is_infinite()
                || (self.acc.sum + rhs.sum).is_infinite() && !rhs.sum.is_infinite()
                || (self.acc.zero_count + rhs.zero_count).is_infinite()
                    && !rhs.zero_count.is_infinite()
                || bucket_overflows(
                    &self.acc.positive_spans,
                    &self.acc.positive_buckets,
                    &rhs.positive_spans,
                    &rhs.positive_buckets,
                )
                || (!self.acc.is_custom()
                    && bucket_overflows(
                        &self.acc.negative_spans,
                        &self.acc.negative_buckets,
                        &rhs.negative_spans,
                        &rhs.negative_buckets,
                    ));
            if overflows {
                self.incremental = true;
                self.acc.count /= prev_n;
                self.count_c /= prev_n;
                self.acc.sum /= prev_n;
                self.sum_c /= prev_n;
                self.acc.zero_count /= prev_n;
                self.zero_c /= prev_n;
                for v in &mut self.acc.positive_buckets {
                    *v /= prev_n;
                }
                for v in &mut self.pos_c {
                    *v /= prev_n;
                }
                for v in &mut self.acc.negative_buckets {
                    *v /= prev_n;
                }
                for v in &mut self.neg_c {
                    *v /= prev_n;
                }
            }
        }

        // Exact Prometheus incremental mean scaling: multiply running mean/comp by q = (n-1)/n
        // and DIVIDE incoming rhs by n (not multiply by 1/n, which differs by 1 ULP for n=3!).
        let rhs_div = if self.incremental {
            let q = prev_n / n_f;
            self.acc.count *= q;
            self.count_c *= q;
            self.acc.sum *= q;
            self.sum_c *= q;
            self.acc.zero_count *= q;
            self.zero_c *= q;
            for v in &mut self.acc.positive_buckets {
                *v *= q;
            }
            for v in &mut self.pos_c {
                *v *= q;
            }
            for v in &mut self.acc.negative_buckets {
                *v *= q;
            }
            for v in &mut self.neg_c {
                *v *= q;
            }
            n_f
        } else {
            1.0
        };

        let scale_rhs = |x: f64| if rhs_div == 1.0 { x } else { x / rhs_div };

        crate::aggregators::kahan_add(&mut self.acc.count, &mut self.count_c, scale_rhs(rhs.count));
        crate::aggregators::kahan_add(&mut self.acc.sum, &mut self.sum_c, scale_rhs(rhs.sum));
        crate::aggregators::kahan_add(
            &mut self.acc.zero_count,
            &mut self.zero_c,
            scale_rhs(rhs.zero_count),
        );

        let combine_side = |a_spans: &[BucketSpan],
                            a_b: &[f64],
                            a_c: &[f64],
                            b_spans: &[BucketSpan],
                            b_b: &[f64]|
         -> (Vec<BucketSpan>, Vec<f64>, Vec<f64>) {
            let pa = expand_spans(a_spans, a_b);
            let ca = expand_spans(a_spans, a_c);
            let pb = expand_spans(b_spans, b_b);
            let mut merged_v = Vec::with_capacity(pa.len() + pb.len());
            let mut merged_c = Vec::with_capacity(pa.len() + pb.len());
            let (mut i, mut j) = (0, 0);
            while i < pa.len() && j < pb.len() {
                if pa[i].0 < pb[j].0 {
                    merged_v.push(pa[i]);
                    merged_c.push((pa[i].0, ca.get(i).map_or(0.0, |x| x.1)));
                    i += 1;
                } else if pa[i].0 > pb[j].0 {
                    merged_v.push((pb[j].0, scale_rhs(pb[j].1)));
                    merged_c.push((pb[j].0, 0.0));
                    j += 1;
                } else {
                    let mut s = pa[i].1;
                    let mut c = ca.get(i).map_or(0.0, |x| x.1);
                    crate::aggregators::kahan_add(&mut s, &mut c, scale_rhs(pb[j].1));
                    merged_v.push((pa[i].0, s));
                    merged_c.push((pa[i].0, c));
                    i += 1;
                    j += 1;
                }
            }
            while i < pa.len() {
                merged_v.push(pa[i]);
                merged_c.push((pa[i].0, ca.get(i).map_or(0.0, |x| x.1)));
                i += 1;
            }
            while j < pb.len() {
                merged_v.push((pb[j].0, scale_rhs(pb[j].1)));
                merged_c.push((pb[j].0, 0.0));
                j += 1;
            }
            // Build contiguous spans preserving non-zero (v + c) buckets
            let mut spans = Vec::new();
            let mut vals = Vec::new();
            let mut comps = Vec::new();
            let mut prev_end = 0i32;
            let mut k = 0;
            while k < merged_v.len() {
                if merged_v[k].1 == 0.0 && merged_c[k].1 == 0.0 {
                    k += 1;
                    continue;
                }
                let start = merged_v[k].0;
                let offset = if spans.is_empty() {
                    start
                } else {
                    start - prev_end
                };
                let mut len = 0u32;
                let mut cur = start;
                while k < merged_v.len() && merged_v[k].0 == cur {
                    if merged_v[k].1 == 0.0 && merged_c[k].1 == 0.0 {
                        break;
                    }
                    vals.push(merged_v[k].1);
                    comps.push(merged_c[k].1);
                    len += 1;
                    cur += 1;
                    k += 1;
                }
                spans.push(BucketSpan {
                    offset,
                    length: len,
                });
                prev_end = cur;
            }
            (spans, vals, comps)
        };

        // Fast aligned in-place Kahan path (auto-vectorized by LLVM; avoids 5 temporary Vec allocations).
        let combine_aligned_or_general = |a_spans: &mut Vec<BucketSpan>,
                                          a_b: &mut Vec<f64>,
                                          a_c: &mut Vec<f64>,
                                          b_spans: &[BucketSpan],
                                          b_b: &[f64]| {
            if a_spans.as_slice() == b_spans && a_b.len() == b_b.len() && a_c.len() == a_b.len() {
                let mut has_both_zero = false;
                if rhs_div == 1.0 {
                    for ((v, c), &r) in a_b.iter_mut().zip(a_c.iter_mut()).zip(b_b) {
                        crate::aggregators::kahan_add(v, c, r);
                        has_both_zero |= *v == 0.0 && *c == 0.0;
                    }
                } else {
                    for ((v, c), &r) in a_b.iter_mut().zip(a_c.iter_mut()).zip(b_b) {
                        crate::aggregators::kahan_add(v, c, r / rhs_div);
                        has_both_zero |= *v == 0.0 && *c == 0.0;
                    }
                }
                if !has_both_zero && spans_are_canonical(a_spans, a_b.len()) {
                    return;
                }
                let pa = expand_spans(a_spans, a_b);
                let ca = expand_spans(a_spans, a_c);
                let mut spans = Vec::new();
                let mut vals = Vec::new();
                let mut comps = Vec::new();
                let mut prev_end = 0i32;
                let mut k = 0;
                while k < pa.len() {
                    if pa[k].1 == 0.0 && ca[k].1 == 0.0 {
                        k += 1;
                        continue;
                    }
                    let start = pa[k].0;
                    let offset = if spans.is_empty() {
                        start
                    } else {
                        start - prev_end
                    };
                    let mut len = 0u32;
                    let mut cur = start;
                    while k < pa.len() && pa[k].0 == cur {
                        if pa[k].1 == 0.0 && ca[k].1 == 0.0 {
                            break;
                        }
                        vals.push(pa[k].1);
                        comps.push(ca[k].1);
                        len += 1;
                        cur += 1;
                        k += 1;
                    }
                    spans.push(BucketSpan {
                        offset,
                        length: len,
                    });
                    prev_end = cur;
                }
                *a_spans = spans;
                *a_b = vals;
                *a_c = comps;
                return;
            }
            let (ns, nb, nc) = combine_side(a_spans, a_b, a_c, b_spans, b_b);
            *a_spans = ns;
            *a_b = nb;
            *a_c = nc;
        };

        combine_aligned_or_general(
            &mut self.acc.positive_spans,
            &mut self.acc.positive_buckets,
            &mut self.pos_c,
            &rhs.positive_spans,
            &rhs.positive_buckets,
        );

        if !self.acc.is_custom() {
            combine_aligned_or_general(
                &mut self.acc.negative_spans,
                &mut self.acc.negative_buckets,
                &mut self.neg_c,
                &rhs.negative_spans,
                &rhs.negative_buckets,
            );
        }
        Ok(reconciled)
    }

    pub fn finish(mut self) -> FloatHistogram {
        if self.is_avg && !self.incremental {
            let n = self.n as f64;
            self.acc.count = self.acc.count / n + self.count_c / n;
            self.acc.sum = self.acc.sum / n + self.sum_c / n;
            self.acc.zero_count = self.acc.zero_count / n + self.zero_c / n;
            for (v, c) in self.acc.positive_buckets.iter_mut().zip(&self.pos_c) {
                *v = *v / n + *c / n;
            }
            for (v, c) in self.acc.negative_buckets.iter_mut().zip(&self.neg_c) {
                *v = *v / n + *c / n;
            }
        } else {
            self.acc.count += self.count_c;
            self.acc.sum += self.sum_c;
            self.acc.zero_count += self.zero_c;
            for (v, c) in self.acc.positive_buckets.iter_mut().zip(&self.pos_c) {
                *v += *c;
            }
            for (v, c) in self.acc.negative_buckets.iter_mut().zip(&self.neg_c) {
                *v += *c;
            }
        }
        self.acc.compact();
        self.acc
    }
}

fn bucket_fraction_below(b: &Bucket, v: f64, linear: bool) -> f64 {
    if linear {
        return (v - b.lower) / (b.upper - b.lower);
    }
    if b.upper > 0.0 {
        // Exponential positive bucket (exact log2 matching Prometheus quantile.go)
        (v.log2() - b.lower.log2()) / (b.upper.log2() - b.lower.log2())
    } else {
        // Exponential negative bucket: lower < v < upper <= 0
        ((-b.lower).log2() - (-v).log2()) / ((-b.lower).log2() - (-b.upper).log2())
    }
}

fn trim_single_bucket(
    b: &Bucket,
    rhs: f64,
    is_upper_trim: bool,
    is_positive: bool,
    is_custom: bool,
) -> (f64, f64) {
    let keep_all = if is_upper_trim {
        b.upper <= rhs
    } else {
        b.lower >= rhs
    };
    let contains = if is_upper_trim {
        b.lower < rhs
    } else {
        b.upper > rhs
    };
    if keep_all {
        return (
            b.count,
            compute_midpoint(b.lower, b.upper, is_positive, is_custom),
        );
    }
    if !contains {
        return (0.0, 0.0);
    }
    if b.lower.is_infinite() || b.upper.is_infinite() {
        return handle_infinity_bucket(is_upper_trim, b, rhs);
    }
    let under_count = if rhs <= b.lower {
        0.0
    } else if rhs >= b.upper {
        b.count
    } else {
        b.count * bucket_fraction_below(b, rhs, is_custom)
    };
    if is_upper_trim {
        (
            under_count,
            compute_midpoint(b.lower, rhs, is_positive, is_custom),
        )
    } else {
        (
            b.count - under_count,
            compute_midpoint(rhs, b.upper, is_positive, is_custom),
        )
    }
}

fn handle_infinity_bucket(is_upper_trim: bool, b: &Bucket, rhs: f64) -> (f64, f64) {
    let zero_if_inf = |x: f64| if x.is_infinite() { 0.0 } else { x };
    if b.lower == f64::NEG_INFINITY {
        if is_upper_trim {
            if rhs >= b.upper {
                return (b.count, 0.0);
            }
            if rhs > 0.0 && b.upper > 0.0 && b.upper.is_finite() {
                return (b.count * rhs / b.upper, rhs * 0.5);
            }
            if b.upper <= 0.0 {
                return (b.count, rhs);
            }
            return (0.0, zero_if_inf(b.upper));
        }
        if rhs <= b.lower {
            return (b.count, 0.0);
        }
        if rhs >= 0.0 && b.upper > rhs && b.upper.is_finite() {
            return (b.count * (1.0 - rhs / b.upper), (rhs + b.upper) * 0.5);
        }
        return (0.0, zero_if_inf(b.upper));
    }
    // b.upper == +Inf
    if is_upper_trim {
        return (0.0, zero_if_inf(b.lower));
    }
    if rhs >= b.lower {
        (b.count, rhs)
    } else {
        (0.0, zero_if_inf(b.lower))
    }
}

fn compute_midpoint(lo: f64, hi: f64, is_positive: bool, is_linear: bool) -> f64 {
    if lo.is_infinite() {
        if hi.is_infinite() {
            return 0.0;
        }
        return if hi > 0.0 { hi * 0.5 } else { hi };
    }
    if hi.is_infinite() {
        return lo;
    }
    if is_linear {
        return (lo + hi) * 0.5;
    }
    let geo = (lo * hi).abs().sqrt();
    if is_positive { geo } else { -geo }
}

fn side_decreased(prev: &[(i32, f64)], curr: &[(i32, f64)]) -> bool {
    let mut j = 0;
    for &(pi, pc) in prev {
        if pc <= 0.0 {
            continue;
        }
        while j < curr.len() && curr[j].0 < pi {
            j += 1;
        }
        if j >= curr.len() || curr[j].0 != pi || curr[j].1 < pc {
            return true;
        }
    }
    false
}

fn combine_pairs(a: &[(i32, f64)], b: &[(i32, f64)], sign: f64) -> Vec<(i32, f64)> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if a[i].0 < b[j].0 {
            out.push(a[i]);
            i += 1;
        } else if a[i].0 > b[j].0 {
            out.push((b[j].0, sign * b[j].1));
            j += 1;
        } else {
            out.push((a[i].0, a[i].1 + sign * b[j].1));
            i += 1;
            j += 1;
        }
    }
    while i < a.len() {
        out.push(a[i]);
        i += 1;
    }
    while j < b.len() {
        out.push((b[j].0, sign * b[j].1));
        j += 1;
    }
    out
}

fn intersect_custom_bucket_bounds(bounds_a: &[f64], bounds_b: &[f64]) -> Vec<f64> {
    let mut result = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < bounds_a.len() && j < bounds_b.len() {
        if bounds_a[i] == bounds_b[j] {
            result.push(bounds_a[i]);
            i += 1;
            j += 1;
        } else if bounds_a[i] < bounds_b[j] {
            i += 1;
        } else {
            j += 1;
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
fn add_custom_buckets_with_mismatches(
    negative: bool,
    spans_a: &[BucketSpan],
    buckets_a: &[f64],
    bounds_a: &[f64],
    spans_b: &[BucketSpan],
    buckets_b: &[f64],
    bounds_b: &[f64],
    intersected_bounds: &[f64],
) -> (Vec<BucketSpan>, Vec<f64>) {
    let mut target = vec![0.0f64; intersected_bounds.len() + 1];
    let mut comp = vec![0.0f64; intersected_bounds.len() + 1];
    let mut map_buckets = |spans: &[BucketSpan], buckets: &[f64], bounds: &[f64], neg: bool| {
        let mut src_idx = 0usize;
        let mut bucket_idx = 0usize;
        let mut intersect_idx = 0usize;
        for span in spans {
            src_idx = (src_idx as i32 + span.offset) as usize;
            for _ in 0..span.length {
                if bucket_idx < buckets.len() {
                    let val = if neg {
                        -buckets[bucket_idx]
                    } else {
                        buckets[bucket_idx]
                    };
                    let mut target_idx = target.len() - 1;
                    if src_idx < bounds.len() {
                        let src_bound = bounds[src_idx];
                        while intersect_idx < intersected_bounds.len() {
                            if intersected_bounds[intersect_idx] >= src_bound {
                                target_idx = intersect_idx;
                                break;
                            }
                            intersect_idx += 1;
                        }
                    }
                    crate::aggregators::kahan_add(
                        &mut target[target_idx],
                        &mut comp[target_idx],
                        val,
                    );
                }
                src_idx += 1;
                bucket_idx += 1;
            }
        }
    };
    map_buckets(spans_a, buckets_a, bounds_a, false);
    map_buckets(spans_b, buckets_b, bounds_b, negative);
    let pairs: Vec<(i32, f64)> = target
        .into_iter()
        .zip(comp)
        .enumerate()
        .filter_map(|(i, (s, c))| {
            let v = s + c;
            (v != 0.0).then_some((i as i32, v))
        })
        .collect();
    pairs_to_spans(&pairs)
}

fn custom_buckets_decreased(
    curr_spans: &[BucketSpan],
    curr_buckets: &[f64],
    curr_bounds: &[f64],
    prev_spans: &[BucketSpan],
    prev_buckets: &[f64],
    prev_bounds: &[f64],
) -> bool {
    let intersected = intersect_custom_bucket_bounds(curr_bounds, prev_bounds);
    let map_to = |spans: &[BucketSpan], buckets: &[f64], bounds: &[f64]| -> Vec<f64> {
        let mut target = vec![0.0f64; intersected.len() + 1];
        let mut src_idx = 0usize;
        let mut bucket_idx = 0usize;
        let mut intersect_idx = 0usize;
        for span in spans {
            src_idx = (src_idx as i32 + span.offset) as usize;
            for _ in 0..span.length {
                if bucket_idx < buckets.len() {
                    let mut target_idx = target.len() - 1;
                    if src_idx < bounds.len() {
                        let src_bound = bounds[src_idx];
                        while intersect_idx < intersected.len() {
                            if intersected[intersect_idx] >= src_bound {
                                target_idx = intersect_idx;
                                break;
                            }
                            intersect_idx += 1;
                        }
                    }
                    target[target_idx] += buckets[bucket_idx];
                }
                src_idx += 1;
                bucket_idx += 1;
            }
        }
        target
    };
    let c = map_to(curr_spans, curr_buckets, curr_bounds);
    let p = map_to(prev_spans, prev_buckets, prev_bounds);
    c.iter().zip(p.iter()).any(|(&cv, &pv)| cv < pv)
}

fn coalesce_buckets(buckets: &mut Vec<(f64, f64)>) {
    if buckets.len() <= 1 {
        return;
    }
    let mut write = 0usize;
    for read in 1..buckets.len() {
        if buckets[read].0 == buckets[write].0 {
            buckets[write].1 += buckets[read].1;
        } else {
            write += 1;
            buckets[write] = buckets[read];
        }
    }
    buckets.truncate(write + 1);
}

/// Classic `le` bucket fraction matching Prometheus `BucketFraction` (exact port of `promql/quantile.go`).
pub fn classic_bucket_fraction(lower: f64, upper: f64, buckets: &mut Vec<(f64, f64)>) -> f64 {
    if buckets.is_empty() {
        return f64::NAN;
    }
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let Some(&(highest_ub, _)) = buckets.last() else {
        return f64::NAN;
    };
    if !highest_ub.is_infinite() || highest_ub.is_sign_negative() {
        return f64::NAN;
    }
    coalesce_buckets(buckets);
    // Enforce monotonicity (matching ensureMonotonic)
    let mut max = buckets[0].1;
    for b in buckets.iter_mut().skip(1) {
        if b.1 < max {
            b.1 = max;
        } else {
            max = b.1;
        }
    }
    let count = buckets.last().map_or(0.0, |b| b.1);
    if count == 0.0 || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    }
    if lower >= upper {
        return 0.0;
    }
    let mut lower_bound = if buckets[0].0 <= 0.0 {
        f64::NEG_INFINITY
    } else {
        0.0
    };
    let mut rank = 0.0;
    let mut lower_rank = 0.0;
    let mut upper_rank = 0.0;
    let (mut lower_set, mut upper_set) = (false, false);

    for (i, &(upper_bound, b_count)) in buckets.iter().enumerate() {
        if i > 0 {
            lower_bound = buckets[i - 1].0;
        }
        let interp = |v: f64| -> f64 {
            if lower_bound == f64::NEG_INFINITY {
                return b_count;
            }
            rank + (b_count - rank) * (v - lower_bound) / (upper_bound - lower_bound)
        };
        if !lower_set && lower_bound >= lower {
            lower_rank = rank;
            lower_set = true;
        }
        if !upper_set && lower_bound >= upper {
            upper_rank = rank;
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        if !lower_set && lower_bound < lower && upper_bound > lower {
            lower_rank = interp(lower);
            lower_set = true;
        }
        if !upper_set && lower_bound < upper && upper_bound > upper {
            upper_rank = interp(upper);
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        rank = b_count;
    }
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    ((upper_rank - lower_rank) / count).clamp(0.0, 1.0)
}

fn almost_equal(a: f64, b: f64, epsilon: f64) -> bool {
    if a == b {
        return true;
    }
    let diff = (a - b).abs();
    if a == 0.0 || b == 0.0 || diff < f64::MIN_POSITIVE {
        return diff < epsilon * f64::MIN_POSITIVE;
    }
    diff / (a.abs() + b.abs()).min(f64::MAX) < epsilon
}

/// Classic `le` bucket quantile matching Prometheus `BucketQuantile` and
/// `ensureMonotonicAndIgnoreSmallDeltas(..., 1e-12)`.
pub fn classic_bucket_quantile(
    q: f64,
    buckets: &mut Vec<(f64, f64)>,
) -> (f64, Option<ClassicMonoFix>) {
    if q.is_nan() {
        return (f64::NAN, None);
    }
    if q < 0.0 {
        return (f64::NEG_INFINITY, None);
    }
    if q > 1.0 {
        return (f64::INFINITY, None);
    }
    if buckets.is_empty() {
        return (f64::NAN, None);
    }
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let Some(&(highest_ub, _)) = buckets.last() else {
        return (f64::NAN, None);
    };
    if !highest_ub.is_infinite() || highest_ub.is_sign_negative() {
        return (f64::NAN, None);
    }
    coalesce_buckets(buckets);
    let mut forced_monotonic = false;
    let mut min_bucket = f64::INFINITY;
    let mut max_bucket = f64::NEG_INFINITY;
    let mut max_diff = 0.0f64;
    let mut prev = buckets[0].1;
    for b in buckets.iter_mut().skip(1) {
        let curr = b.1;
        if curr == prev {
            continue;
        }
        if almost_equal(prev, curr, 1e-12) {
            b.1 = prev;
            continue;
        }
        if curr < prev {
            b.1 = prev;
            forced_monotonic = true;
            if b.0 < min_bucket {
                min_bucket = b.0;
            }
            if b.0 > max_bucket {
                max_bucket = b.0;
            }
            let diff = prev - curr;
            if diff > max_diff {
                max_diff = diff;
            }
            continue;
        }
        prev = curr;
    }
    let fix = forced_monotonic.then_some(ClassicMonoFix {
        min_bucket,
        max_bucket,
        max_diff,
    });
    if buckets.len() < 2 {
        return (f64::NAN, fix);
    }
    let total = buckets.last().map_or(0.0, |b| b.1);
    if total == 0.0 {
        return (f64::NAN, fix);
    }
    let rank = q * total;
    let b = buckets.partition_point(|x| x.1 < rank);
    if b == buckets.len() - 1 {
        return (buckets[buckets.len() - 2].0, fix);
    }
    if b == 0 && buckets[0].0 <= 0.0 {
        return (buckets[0].0, fix);
    }
    let mut bucket_start = 0.0;
    let bucket_end = buckets[b].0;
    let mut count = buckets[b].1;
    let mut rank_in_bucket = rank;
    if b > 0 {
        bucket_start = buckets[b - 1].0;
        count -= buckets[b - 1].1;
        rank_in_bucket -= buckets[b - 1].1;
    }
    if count == 0.0 {
        return (bucket_start, fix);
    }
    (
        bucket_start + (bucket_end - bucket_start) * (rank_in_bucket / count),
        fix,
    )
}

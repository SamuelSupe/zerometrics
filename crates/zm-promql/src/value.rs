//! PromQL runtime value types, sorted Labels, Series, Annotations, and Queryable trait.
use crate::{histogram::FloatHistogram, matcher::CompiledSelector};
use anyhow::Result;
use chrono::{DateTime, SecondsFormat};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

/// Prometheus StaleNaN bit pattern (`0x7ff0000000000002`).
pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
/// Prometheus normal NaN bit pattern (`0x7ff8000000000001`).
pub const NORMAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0001;

#[inline]
pub fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}

#[inline]
pub fn stale_nan() -> f64 {
    f64::from_bits(STALE_NAN_BITS)
}

/// Canonical sorted label pairs (no empty values).
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Labels(pub Vec<(String, String)>);

impl Hash for Labels {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for (k, v) in &self.0 {
            k.hash(state);
            0xffu8.hash(state);
            v.hash(state);
            0xffu8.hash(state);
        }
    }
}

impl Labels {
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    pub fn from_pairs(mut pairs: Vec<(String, String)>) -> Self {
        pairs.retain(|(_, v)| !v.is_empty());
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs.dedup_by(|a, b| a.0 == b.0);
        Self(pairs)
    }

    /// Decode ZeroMetrics canonical binary key format (`[u16 klen][u16 vlen][k][v]...`).
    pub fn from_canonical_key(mut key: &[u8]) -> Result<Self> {
        let mut pairs = Vec::with_capacity(8);
        while !key.is_empty() {
            anyhow::ensure!(key.len() >= 4, "truncated canonical key");
            let nk = u16::from_le_bytes([key[0], key[1]]) as usize;
            let nv = u16::from_le_bytes([key[2], key[3]]) as usize;
            anyhow::ensure!(key.len() >= 4 + nk + nv, "truncated label bytes");
            let k = std::str::from_utf8(&key[4..4 + nk])?.to_owned();
            let v = std::str::from_utf8(&key[4 + nk..4 + nk + nv])?.to_owned();
            if !v.is_empty() {
                pairs.push((k, v));
            }
            key = &key[4 + nk + nv..];
        }
        Ok(Self(pairs))
    }

    pub fn get(&self, name: &str) -> &str {
        self.0
            .binary_search_by(|(k, _)| k.as_str().cmp(name))
            .map(|i| self.0[i].1.as_str())
            .unwrap_or("")
    }

    pub fn has(&self, name: &str) -> bool {
        self.0
            .binary_search_by(|(k, _)| k.as_str().cmp(name))
            .is_ok()
    }

    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        match self.0.binary_search_by(|(k, _)| k.cmp(&name)) {
            Ok(i) => {
                if value.is_empty() {
                    self.0.remove(i);
                } else {
                    self.0[i].1 = value;
                }
            }
            Err(i) => {
                if !value.is_empty() {
                    self.0.insert(i, (name, value));
                }
            }
        }
    }

    pub fn del(&mut self, name: &str) {
        if let Ok(i) = self.0.binary_search_by(|(k, _)| k.as_str().cmp(name)) {
            self.0.remove(i);
        }
    }

    pub fn drop_name(&self) -> Self {
        let mut out = self.clone();
        out.del("__name__");
        out.del("__type__");
        out.del("__unit__");
        out
    }

    pub fn keep_labels(&self, names: &[String]) -> Self {
        let mut out = Vec::with_capacity(names.len().min(self.0.len()));
        for (k, v) in &self.0 {
            if names.iter().any(|n| n == k) {
                out.push((k.clone(), v.clone()));
            }
        }
        Self(out)
    }

    /// Format labels matching Go Prometheus `Labels.String()`: `{k1="v1", k2="v2"}`.
    pub fn format_prom(&self) -> String {
        let mut out = String::from("{");
        for (i, (k, v)) in self.0.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            out.push_str(k);
            out.push('=');
            out.push_str(&go_quote_bytes(v.as_bytes()));
        }
        out.push('}');
        out
    }

    pub fn drop_labels(&self, names: &[String], drop_metric_name: bool) -> Self {
        let mut out = Vec::with_capacity(self.0.len());
        for (k, v) in &self.0 {
            if (drop_metric_name && matches!(k.as_str(), "__name__" | "__type__" | "__unit__"))
                || names.iter().any(|n| n == k)
            {
                continue;
            }
            out.push((k.clone(), v.clone()));
        }
        Self(out)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

#[derive(Clone, Debug)]
pub enum SampleValue {
    Float(f64),
    Histogram(Box<FloatHistogram>),
}

impl SampleValue {
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Histogram(_) => None,
        }
    }
    pub fn as_histogram(&self) -> Option<&FloatHistogram> {
        match self {
            Self::Float(_) => None,
            Self::Histogram(h) => Some(h),
        }
    }
    pub fn is_histogram(&self) -> bool {
        matches!(self, Self::Histogram(_))
    }
}

#[derive(Clone, Debug)]
pub struct Sample {
    pub metric: Labels,
    /// Evaluation timestamp reported in JSON output.
    pub ts: i64,
    /// Original stored sample timestamp (used only by `timestamp()`).
    pub sample_ts: i64,
    pub value: SampleValue,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct FPoint {
    pub ts: i64,
    pub val: f64,
    pub st: i64,
}

const _: () = {
    use std::mem::offset_of;
    use zm_core::kernel::promql::Point24;
    assert!(size_of::<FPoint>() == size_of::<Point24>());
    assert!(align_of::<FPoint>() == align_of::<Point24>());
    assert!(offset_of!(FPoint, ts) == offset_of!(Point24, ts));
    assert!(offset_of!(FPoint, val) == offset_of!(Point24, val));
    assert!(offset_of!(FPoint, st) == offset_of!(Point24, st));
};

impl FPoint {
    #[inline]
    pub fn as_point24_slice(slice: &[Self]) -> &[zm_core::kernel::promql::Point24] {
        // SAFETY: compile-time assertions above guarantee identical size, alignment, and field layout.
        unsafe {
            std::slice::from_raw_parts(
                slice.as_ptr().cast::<zm_core::kernel::promql::Point24>(),
                slice.len(),
            )
        }
    }

    #[inline]
    pub fn as_point24_slice_mut(slice: &mut [Self]) -> &mut [zm_core::kernel::promql::Point24] {
        // SAFETY: compile-time assertions above guarantee identical size, alignment, and field layout.
        unsafe {
            std::slice::from_raw_parts_mut(
                slice
                    .as_mut_ptr()
                    .cast::<zm_core::kernel::promql::Point24>(),
                slice.len(),
            )
        }
    }
}

#[derive(Clone, Debug)]
pub struct HPoint {
    pub ts: i64,
    pub hist: FloatHistogram,
    pub st: i64,
    /// True when this counter histogram reset relative to its immediate continuous predecessor.
    /// Promoted to `CounterResetHint::CounterReset` under Prometheus `HistogramStatsIterator`
    /// (`histogram_count`/`histogram_sum`/`histogram_avg`).
    pub reset_from_prior: bool,
}

#[derive(Clone, Debug)]
pub struct Series {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}

impl Series {
    pub fn is_empty(&self) -> bool {
        self.floats.is_empty() && self.histograms.is_empty()
    }
}

#[derive(Clone, Debug)]
pub enum EvalValue {
    Vector(Vec<Sample>),
    Matrix(Vec<Series>),
    Scalar(i64, f64),
    String(i64, String),
}

#[derive(Clone, Debug)]
pub struct MonoFix {
    pub pos: usize,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_bucket: f64,
    pub max_bucket: f64,
    pub max_diff: f64,
    pub count: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Annotations {
    /// Keyed by annotation message body (without `(line:col)`), matching Prometheus deduplication.
    /// Last-writer-wins position mirrors Prometheus `Annotations.Add`.
    pub warnings: BTreeMap<String, Option<usize>>,
    pub infos: BTreeMap<String, Option<usize>>,
    pub mono_fix: Option<MonoFix>,
    /// Keyed by metric name -> `(pos, occurrence_count)`, matching Prometheus `startTimeOverlapErr`.
    pub start_time_overlaps: BTreeMap<String, (usize, usize)>,
}

pub fn byte_pos_to_line_col(src: &str, pos: usize) -> (usize, usize) {
    let prefix = &src[..pos.min(src.len())];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = match prefix.rfind('\n') {
        Some(idx) => prefix[idx + 1..].chars().count() + 1,
        None => prefix.chars().count() + 1,
    };
    (line, col)
}

/// Format bytes as a Go double-quoted string (`strconv.Quote` / `%q`), preserving invalid UTF-8 bytes as `\xNN`.
pub fn go_quote_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() + 2);
    out.push('"');
    let mut i = 0;
    while i < bytes.len() {
        match std::str::from_utf8(&bytes[i..]) {
            Ok(valid) => {
                for ch in valid.chars() {
                    push_go_escaped_char(&mut out, ch);
                }
                break;
            }
            Err(e) => {
                let valid_len = e.valid_up_to();
                if valid_len > 0 {
                    let valid = std::str::from_utf8(&bytes[i..i + valid_len]).unwrap();
                    for ch in valid.chars() {
                        push_go_escaped_char(&mut out, ch);
                    }
                    i += valid_len;
                }
                let bad = bytes[i];
                out.push_str(&format!("\\x{bad:02x}"));
                i += 1;
            }
        }
    }
    out.push('"');
    out
}

fn push_go_escaped_char(out: &mut String, ch: char) {
    match ch {
        '"' => out.push_str("\\\""),
        '\\' => out.push_str("\\\\"),
        '\x07' => out.push_str("\\a"),
        '\x08' => out.push_str("\\b"),
        '\x0c' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        '\x0b' => out.push_str("\\v"),
        c if (c as u32) < 0x20 || c == '\x7f' => {
            out.push_str(&format!("\\x{:02x}", c as u32));
        }
        c => out.push(c),
    }
}

/// Format float matching Go `%g` (shortest general format: `+Inf`, `-Inf`, `NaN`, no trailing `.0`).
pub fn format_go_g(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_owned();
    }
    if v.is_infinite() {
        return if v.is_sign_negative() {
            "-Inf".to_owned()
        } else {
            "+Inf".to_owned()
        };
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0".to_owned()
        } else {
            "0".to_owned()
        };
    }
    let abs = v.abs();
    if !(1e-4..1e6).contains(&abs) {
        let s = format!("{v:e}");
        if let Some((mant, exp)) = s.split_once('e') {
            let exp_i: i32 = exp.parse().unwrap_or(0);
            let sign = if exp_i < 0 { '-' } else { '+' };
            return format!("{mant}e{sign}{:02}", exp_i.abs());
        }
        return s;
    }
    format!("{v}")
}

/// Format float matching Go `%.2g` (2 significant digits).
pub fn format_go_2g(v: f64) -> String {
    if v.is_nan() || v.is_infinite() || v == 0.0 {
        return format_go_g(v);
    }
    let s = format!("{v:.1e}");
    let Some((mant, exp)) = s.split_once('e') else {
        return format_go_g(v);
    };
    let exp_i: i32 = exp.parse().unwrap_or(0);
    let rounded: f64 = s.parse().unwrap_or(v);
    if (-4..2).contains(&exp_i) {
        let mut t = format!("{rounded}");
        if t.contains('.') {
            while t.ends_with('0') {
                t.pop();
            }
            if t.ends_with('.') {
                t.pop();
            }
        }
        return t;
    }
    let mut m = mant.to_owned();
    if m.contains('.') {
        while m.ends_with('0') {
            m.pop();
        }
        if m.ends_with('.') {
            m.pop();
        }
    }
    let sign = if exp_i < 0 { '-' } else { '+' };
    format!("{m}e{sign}{:02}", exp_i.abs())
}

impl Annotations {
    pub fn warn(&mut self, msg: impl Into<String>) {
        self.warnings.insert(msg.into(), None);
    }
    pub fn warn_at(&mut self, msg: impl Into<String>, pos: usize) {
        self.warnings.insert(msg.into(), Some(pos));
    }
    pub fn info(&mut self, msg: impl Into<String>) {
        self.infos.insert(msg.into(), None);
    }
    pub fn info_at(&mut self, msg: impl Into<String>, pos: usize) {
        self.infos.insert(msg.into(), Some(pos));
    }
    pub fn add_mono_fix(
        &mut self,
        pos: usize,
        ts_ms: i64,
        min_bucket: f64,
        max_bucket: f64,
        max_diff: f64,
    ) {
        match &mut self.mono_fix {
            Some(m) => {
                if ts_ms < m.min_ts {
                    m.min_ts = ts_ms;
                }
                if ts_ms > m.max_ts {
                    m.max_ts = ts_ms;
                }
                if min_bucket < m.min_bucket {
                    m.min_bucket = min_bucket;
                }
                if max_bucket > m.max_bucket {
                    m.max_bucket = max_bucket;
                }
                if max_diff > m.max_diff {
                    m.max_diff = max_diff;
                }
                m.count += 1;
            }
            None => {
                self.mono_fix = Some(MonoFix {
                    pos,
                    min_ts: ts_ms,
                    max_ts: ts_ms,
                    min_bucket,
                    max_bucket,
                    max_diff,
                    count: 1,
                });
            }
        }
    }
    pub fn add_start_time_overlap(&mut self, metric_name: &str, pos: usize) {
        let entry = self
            .start_time_overlaps
            .entry(metric_name.to_owned())
            .or_insert((pos, 0));
        entry.0 = pos;
        entry.1 += 1;
    }
    pub fn merge(&mut self, other: Annotations) {
        self.warnings.extend(other.warnings);
        self.infos.extend(other.infos);
        for (name, (pos, cnt)) in other.start_time_overlaps {
            let entry = self.start_time_overlaps.entry(name).or_insert((pos, 0));
            entry.0 = pos;
            entry.1 += cnt;
        }
        if let Some(om) = other.mono_fix {
            match &mut self.mono_fix {
                Some(m) => {
                    m.min_ts = m.min_ts.min(om.min_ts);
                    m.max_ts = m.max_ts.max(om.max_ts);
                    m.min_bucket = m.min_bucket.min(om.min_bucket);
                    m.max_bucket = m.max_bucket.max(om.max_bucket);
                    m.max_diff = m.max_diff.max(om.max_diff);
                    m.count += om.count;
                }
                None => self.mono_fix = Some(om),
            }
        }
    }
    pub fn is_empty(&self) -> bool {
        self.warnings.is_empty()
            && self.infos.is_empty()
            && self.mono_fix.is_none()
            && self.start_time_overlaps.is_empty()
    }
    pub fn render(&self, expr_text: &str) -> (Vec<String>, Vec<String>) {
        let fmt_entry = |(msg, pos): (&String, &Option<usize>)| -> String {
            match pos {
                Some(p) => {
                    let (line, col) = byte_pos_to_line_col(expr_text, *p);
                    format!("{msg} ({line}:{col})")
                }
                None => msg.clone(),
            }
        };
        let mut warnings: Vec<String> = self.warnings.iter().map(fmt_entry).collect();
        for (metric_name, &(pos, count)) in &self.start_time_overlaps {
            let (line, col) = byte_pos_to_line_col(expr_text, pos);
            let qname = go_quote_bytes(metric_name.as_bytes());
            if count > 1 {
                warnings.push(format!(
                    "PromQL warning: sample has start time that overlaps with previous sample timestamp for metric {qname} ({count} occurrences) ({line}:{col})"
                ));
            } else {
                warnings.push(format!(
                    "PromQL warning: sample has start time that overlaps with previous sample timestamp for metric {qname} ({line}:{col})"
                ));
            }
        }
        let mut infos: Vec<String> = self.infos.iter().map(fmt_entry).collect();
        if let Some(m) = &self.mono_fix {
            let (line, col) = byte_pos_to_line_col(expr_text, m.pos);
            let start = DateTime::from_timestamp(m.min_ts / 1000, 0)
                .unwrap_or_default()
                .to_rfc3339_opts(SecondsFormat::Secs, true);
            let end = DateTime::from_timestamp(m.max_ts / 1000, 0)
                .unwrap_or_default()
                .to_rfc3339_opts(SecondsFormat::Secs, true);
            infos.push(format!(
                "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets {} to {}, with a max diff of {}, over {} samples from {} to {} ({line}:{col})",
                format_go_g(m.min_bucket),
                format_go_g(m.max_bucket),
                format_go_2g(m.max_diff),
                m.count,
                start,
                end,
            ));
        }
        (warnings, infos)
    }
}

#[derive(Clone, Debug, Default)]
pub struct QueryStats {
    pub total_queryable_samples: i64,
    pub samples_read: i64,
    pub series_touched: i64,
    pub peak_samples: i64,
    pub eval_total_time_secs: f64,
    pub exec_total_time_secs: f64,
}

/// Raw series returned by the storage layer into the PromQL evaluator.
#[derive(Clone, Debug)]
pub struct SelectedSeries {
    pub metric: Labels,
    /// Sorted by timestamp ascending. Float points and histogram points are kept separate
    /// or interleaved via their timestamps (matching Prometheus TSDB chunk iteration).
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}

/// Structured result of a sub-expression batch pushdown (avoids JSON roundtrips).
pub struct BatchMatrix {
    pub series: Vec<Series>,
    pub series_touched: usize,
}

/// Storage callback trait implemented directly in Rust by both local `Snapshot`
/// and cluster `Reader` (zero CGO, zero serialization overhead!).
pub trait Queryable: Sync {
    fn select(
        &self,
        lo_ms: i64,
        hi_ms: i64,
        selector: &CompiledSelector,
    ) -> Result<Vec<SelectedSeries>>;

    fn is_cancelled(&self) -> bool;

    /// Optional fast-path batch execution returning raw Prometheus JSON response directly.
    fn try_batch(
        &self,
        _plan: &crate::ast::BatchPlan,
        _selector: &CompiledSelector,
    ) -> Option<Result<Vec<u8>>> {
        None
    }

    /// Optional structured batch execution for sub-expressions inside compound PromQL ASTs.
    fn try_batch_matrix(
        &self,
        _plan: &crate::ast::BatchPlan,
        _selector: &CompiledSelector,
    ) -> Option<Result<BatchMatrix>> {
        None
    }
}

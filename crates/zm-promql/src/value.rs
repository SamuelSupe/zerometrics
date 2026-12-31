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

/// Structured result of a distributed cluster window pushdown (avoids JSON roundtrips).
pub struct BatchMatrix {
    pub series: Vec<Series>,
    pub series_touched: usize,
}

// =========================================================================
// Unified Physical Execution Engine Primitives (P0.2–P0.4)
// SoA SeriesBatch, Late Label Materialization, KeyArena, CatalogView, MorselSource
// =========================================================================

/// Flat contiguous arena storing canonical binary label keys (`[u16 klen][u16 vlen][k][v]...`).
/// Eliminates per-series heap allocations during intermediate execution.
#[derive(Clone, Debug)]
pub struct KeyArena {
    bytes: Vec<u8>,
    offsets: Vec<u32>,
}

impl Default for KeyArena {
    fn default() -> Self {
        Self {
            bytes: Vec::new(),
            offsets: vec![0],
        }
    }
}

impl KeyArena {
    pub fn with_capacity(keys: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(keys + 1);
        offsets.push(0);
        Self {
            bytes: Vec::with_capacity(bytes),
            offsets,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&mut self) {
        self.bytes.clear();
        self.offsets.clear();
        self.offsets.push(0);
    }

    #[inline]
    pub fn push(&mut self, key: &[u8]) -> u32 {
        let idx = self.len() as u32;
        self.bytes.extend_from_slice(key);
        self.offsets.push(self.bytes.len() as u32);
        idx
    }

    #[inline]
    pub fn push_with(&mut self, f: impl FnOnce(&mut Vec<u8>)) -> u32 {
        let idx = self.len() as u32;
        f(&mut self.bytes);
        self.offsets.push(self.bytes.len() as u32);
        idx
    }

    #[inline]
    pub fn get(&self, idx: u32) -> &[u8] {
        let i = idx as usize;
        let lo = self.offsets[i] as usize;
        let hi = self.offsets[i + 1] as usize;
        &self.bytes[lo..hi]
    }

    #[inline]
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }
}

/// Iterator over canonical binary label pairs `(&[u8] name, &[u8] value, &[u8] full_entry)`.
pub struct CanonicalIter<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for CanonicalIter<'a> {
    type Item = (&'a [u8], &'a [u8], &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.len() < 4 {
            return None;
        }
        let nk = u16::from_le_bytes([self.rest[0], self.rest[1]]) as usize;
        let nv = u16::from_le_bytes([self.rest[2], self.rest[3]]) as usize;
        let entry_len = 4 + nk + nv;
        if self.rest.len() < entry_len {
            self.rest = &[];
            return None;
        }
        let entry = &self.rest[..entry_len];
        let k = &entry[4..4 + nk];
        let v = &entry[4 + nk..entry_len];
        self.rest = &self.rest[entry_len..];
        Some((k, v, entry))
    }
}

#[inline]
pub fn canonical_iter(key: &[u8]) -> CanonicalIter<'_> {
    CanonicalIter { rest: key }
}

/// Zero-allocation lookup of a label value inside a canonical binary key.
#[inline]
pub fn canonical_label<'a>(key: &'a [u8], name: &str) -> &'a str {
    let target = name.as_bytes();
    for (k, v, _) in canonical_iter(key) {
        match k.cmp(target) {
            std::cmp::Ordering::Equal => return std::str::from_utf8(v).unwrap_or(""),
            std::cmp::Ordering::Greater => break,
            std::cmp::Ordering::Less => {}
        }
    }
    ""
}

#[inline]
pub fn canonical_has_metadata_labels(key: &[u8]) -> bool {
    for (k, _, _) in canonical_iter(key) {
        if k == b"__type__" || k == b"__unit__" {
            return true;
        }
    }
    false
}

/// Append canonical key bytes with `__name__`, `__type__`, and `__unit__` stripped.
#[inline]
pub fn canonical_drop_name(key: &[u8], out: &mut Vec<u8>) {
    for (k, _, entry) in canonical_iter(key) {
        if k != b"__name__" && k != b"__type__" && k != b"__unit__" {
            out.extend_from_slice(entry);
        }
    }
}

/// Project a canonical key according to PromQL `by (grouping)` or `without (grouping)`.
pub fn canonical_project(
    key: &[u8],
    grouping: &[String],
    without: bool,
    drop_meta: bool,
    out: &mut Vec<u8>,
) {
    for (k, _, entry) in canonical_iter(key) {
        let is_meta = k == b"__name__" || k == b"__type__" || k == b"__unit__";
        let member = grouping.iter().any(|g| g.as_bytes() == k);
        let keep = if without {
            !(drop_meta && is_meta) && !member
        } else {
            member
        };
        if keep {
            out.extend_from_slice(entry);
        }
    }
}

/// Produce a canonical key with label `dst` set to `val` (or deleted if `val` is empty).
pub fn canonical_set_label(key: &[u8], dst: &str, val: &str, out: &mut Vec<u8>) {
    let dst_b = dst.as_bytes();
    let val_b = val.as_bytes();
    let mut inserted = false;
    for (k, _, entry) in canonical_iter(key) {
        if !inserted && k >= dst_b {
            if !val_b.is_empty() {
                push_canonical_entry(out, dst_b, val_b);
            }
            inserted = true;
            if k == dst_b {
                continue;
            }
        }
        out.extend_from_slice(entry);
    }
    if !inserted && !val_b.is_empty() {
        push_canonical_entry(out, dst_b, val_b);
    }
}

#[inline]
pub fn push_canonical_entry(out: &mut Vec<u8>, k: &[u8], v: &[u8]) {
    if v.is_empty() {
        return;
    }
    out.extend_from_slice(&(k.len() as u16).to_le_bytes());
    out.extend_from_slice(&(v.len() as u16).to_le_bytes());
    out.extend_from_slice(k);
    out.extend_from_slice(v);
}

pub fn canonical_from_labels(labels: &Labels, out: &mut Vec<u8>) {
    for (k, v) in &labels.0 {
        if !v.is_empty() {
            push_canonical_entry(out, k.as_bytes(), v.as_bytes());
        }
    }
}

/// Format canonical binary key matching Go Prometheus `Labels.String()`: `{k1="v1", k2="v2"}`.
pub fn canonical_format_prom(key: &[u8]) -> String {
    let mut out = String::from("{");
    for (i, (k, v, _)) in canonical_iter(key).enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(std::str::from_utf8(k).unwrap_or(""));
        out.push('=');
        out.push_str(&go_quote_bytes(v));
    }
    out.push('}');
    out
}

/// Compact 8-byte series key inside a `SeriesBatch` (zero heap allocation per series).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SeriesKey {
    /// Storage-backed series referenced directly by `SeriesId`; labels stay unmaterialized
    /// until final JSON serialization or explicit label transformation.
    Storage { id: u32, drop_name: bool },
    /// Derived/projected canonical key stored in the batch's `KeyArena`.
    Derived(u32),
}

/// Shared evaluation timestamp grid for a `SeriesBatch`.
/// Instant queries are simply `StepGrid { count: 1, step_ms: 0 }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepGrid {
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    pub count: usize,
}

impl StepGrid {
    #[inline]
    pub fn instant(ts: i64) -> Self {
        Self {
            start_ms: ts,
            end_ms: ts,
            step_ms: 0,
            count: 1,
        }
    }

    #[inline]
    pub fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> Self {
        let count = if step_ms <= 0 || end_ms < start_ms {
            1
        } else {
            ((end_ms - start_ms) / step_ms) as usize + 1
        };
        Self {
            start_ms,
            end_ms,
            step_ms,
            count,
        }
    }

    #[inline]
    pub fn ts(&self, step_idx: usize) -> i64 {
        self.start_ms + (step_idx as i64) * self.step_ms
    }

    #[inline]
    pub fn is_range(&self) -> bool {
        self.step_ms > 0
    }
}

/// SoA float value storage for a `SeriesBatch`:
/// - `Dense`: contiguous `f64` slab (`N * S`) + optional 1-bit `present` mask (empty = all present).
///   Uses an explicit bitmask instead of NaN sentinels so IEEE-754 NaNs and `-0.0` stay 0-ULP exact.
/// - `Sparse`: CSR `(offsets, step_idx, vals)` — slashes memory 90%+ for sparse/ephemeral series!
#[derive(Clone, Debug)]
pub enum BatchValues {
    Dense {
        vals: Vec<f64>,
        /// Empty means all `N * steps` slots are present.
        present: Vec<u64>,
        steps: usize,
    },
    Sparse {
        offsets: Vec<u32>,
        step_idx: Vec<u32>,
        vals: Vec<f64>,
    },
}

impl BatchValues {
    pub fn empty_dense(steps: usize) -> Self {
        Self::Dense {
            vals: Vec::new(),
            present: Vec::new(),
            steps,
        }
    }

    pub fn empty_sparse() -> Self {
        Self::Sparse {
            offsets: vec![0],
            step_idx: Vec::new(),
            vals: Vec::new(),
        }
    }

    #[inline]
    pub fn num_series(&self) -> usize {
        match self {
            Self::Dense { vals, steps, .. } => vals.len().checked_div(*steps).unwrap_or(0),
            Self::Sparse { offsets, .. } => offsets.len().saturating_sub(1),
        }
    }

    #[inline]
    pub fn total_points(&self) -> usize {
        match self {
            Self::Dense { vals, present, .. } => {
                if present.is_empty() {
                    vals.len()
                } else {
                    present.iter().map(|w| w.count_ones() as usize).sum()
                }
            }
            Self::Sparse { vals, .. } => vals.len(),
        }
    }

    #[inline]
    pub fn is_present(&self, si: usize, step: usize) -> bool {
        match self {
            Self::Dense { present, steps, .. } => {
                if present.is_empty() {
                    true
                } else {
                    let bit = si * *steps + step;
                    (present[bit >> 6] >> (bit & 63)) & 1 != 0
                }
            }
            Self::Sparse {
                offsets, step_idx, ..
            } => {
                let lo = offsets[si] as usize;
                let hi = offsets[si + 1] as usize;
                step_idx[lo..hi].binary_search(&(step as u32)).is_ok()
            }
        }
    }

    #[inline]
    pub fn value_at(&self, si: usize, step: usize) -> Option<f64> {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } => {
                let idx = si * *steps + step;
                if present.is_empty() || ((present[idx >> 6] >> (idx & 63)) & 1 != 0) {
                    Some(vals[idx])
                } else {
                    None
                }
            }
            Self::Sparse {
                offsets,
                step_idx,
                vals,
            } => {
                let lo = offsets[si] as usize;
                let hi = offsets[si + 1] as usize;
                step_idx[lo..hi]
                    .binary_search(&(step as u32))
                    .ok()
                    .map(|pos| vals[lo + pos])
            }
        }
    }

    #[inline]
    pub fn for_each_present(&self, si: usize, mut f: impl FnMut(u32, f64)) {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } => {
                let base = si * *steps;
                let row = &vals[base..base + *steps];
                if present.is_empty() {
                    for (s, &v) in row.iter().enumerate() {
                        f(s as u32, v);
                    }
                } else {
                    for (s, &v) in row.iter().enumerate() {
                        let bit = base + s;
                        if (present[bit >> 6] >> (bit & 63)) & 1 != 0 {
                            f(s as u32, v);
                        }
                    }
                }
            }
            Self::Sparse {
                offsets,
                step_idx,
                vals,
            } => {
                let lo = offsets[si] as usize;
                let hi = offsets[si + 1] as usize;
                for (&s, &v) in step_idx[lo..hi].iter().zip(&vals[lo..hi]) {
                    f(s, v);
                }
            }
        }
    }

    /// True if this dense row has every step present, returning the raw `&[f64]` slice.
    #[inline]
    pub fn dense_full_row(&self, si: usize) -> Option<&[f64]> {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } if present.is_empty() => {
                let base = si * *steps;
                Some(&vals[base..base + *steps])
            }
            _ => None,
        }
    }

    /// O(1) check returning `(start_step, &[f64])` whenever series `si`'s active steps form a
    /// contiguous range `[start_step .. start_step + len]` (works for BOTH `Dense` and `Sparse`,
    /// unlocking SIMD `steps::accumulate` on full rows AND contiguous suffixes like `rate` step `2..N`!).
    #[inline]
    pub fn contiguous_row(&self, si: usize) -> Option<(usize, &[f64])> {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } if present.is_empty() => {
                let base = si * *steps;
                (*steps > 0).then_some((0, &vals[base..base + *steps]))
            }
            Self::Sparse {
                offsets,
                step_idx,
                vals,
            } => {
                let lo = offsets[si] as usize;
                let hi = offsets[si + 1] as usize;
                let len = hi - lo;
                if len == 0 {
                    return None;
                }
                let first = step_idx[lo] as usize;
                let last = step_idx[hi - 1] as usize;
                (last - first + 1 == len).then_some((first, &vals[lo..hi]))
            }
            _ => None,
        }
    }
}

/// Sparse Native Histogram overlay keyed by `(series_idx, Vec<(step_idx, HPoint)>)`, sorted by `series_idx`.
pub type HistOverlay = Vec<(usize, Vec<(u32, HPoint)>)>;

/// Compact columnar table of interned integer label value IDs (`0` = empty/absent, `1..` = dictionary index).
/// Ready to accept native `Catalog` `ValueId`s directly once `@p1-index` merges.
#[derive(Clone, Debug, Default)]
pub struct ExtractedLabels {
    pub num_cols: usize,
    pub num_rows: usize,
    /// Row-major `row * num_cols + col -> val_id` (`0` = empty/absent).
    pub ids: Vec<u32>,
    dict_bytes: Vec<u8>,
    dict_offsets: Vec<u32>,
}

impl ExtractedLabels {
    pub fn reset(&mut self, num_cols: usize, num_rows: usize) {
        self.num_cols = num_cols;
        self.num_rows = num_rows;
        self.ids.clear();
        self.ids.resize(num_cols * num_rows, 0);
        self.dict_bytes.clear();
        self.dict_offsets.clear();
        self.dict_offsets.push(0);
    }

    #[inline]
    pub fn set(&mut self, row: usize, col: usize, val_id: u32) {
        self.ids[row * self.num_cols + col] = val_id;
    }

    #[inline]
    pub fn get(&self, row: usize, col: usize) -> u32 {
        self.ids[row * self.num_cols + col]
    }

    #[inline]
    pub fn row_slice(&self, row: usize) -> &[u32] {
        let base = row * self.num_cols;
        &self.ids[base..base + self.num_cols]
    }

    #[inline]
    pub fn val_bytes(&self, id: u32) -> &[u8] {
        if id == 0 {
            return &[];
        }
        let idx = (id - 1) as usize;
        let lo = self.dict_offsets[idx] as usize;
        let hi = self.dict_offsets[idx + 1] as usize;
        &self.dict_bytes[lo..hi]
    }

    #[inline]
    pub fn val_str(&self, id: u32) -> &str {
        std::str::from_utf8(self.val_bytes(id)).unwrap_or("")
    }

    /// Append a distinct non-empty value directly into the flat dictionary (`0` for empty),
    /// used when the caller already deduplicates by catalog integer `ValueId`.
    #[inline]
    pub fn push_value(&mut self, val: &[u8]) -> u32 {
        if val.is_empty() {
            return 0;
        }
        let id = self.dict_offsets.len() as u32;
        self.dict_bytes.extend_from_slice(val);
        self.dict_offsets.push(self.dict_bytes.len() as u32);
        id
    }

    /// Intern a non-empty UTF-8 value slice into this batch's flat dictionary (`0` for empty).
    #[inline]
    pub fn intern(
        &mut self,
        table: &mut hashbrown::HashTable<u32>,
        hasher: &foldhash::fast::RandomState,
        val: &[u8],
    ) -> u32 {
        use std::hash::BuildHasher;
        if val.is_empty() {
            return 0;
        }
        let h = hasher.hash_one(val);
        let bytes = &self.dict_bytes;
        let offs = &self.dict_offsets;
        if let Some(&id) = table.find(h, |&id| {
            let idx = (id - 1) as usize;
            &bytes[offs[idx] as usize..offs[idx + 1] as usize] == val
        }) {
            return id;
        }
        let id = self.dict_offsets.len() as u32;
        self.dict_bytes.extend_from_slice(val);
        self.dict_offsets.push(self.dict_bytes.len() as u32);
        let bytes = &self.dict_bytes;
        let offs = &self.dict_offsets;
        table.insert_unique(h, id, |&existing| {
            let idx = (existing - 1) as usize;
            hasher.hash_one(&bytes[offs[idx] as usize..offs[idx + 1] as usize])
        });
        id
    }
}

/// Read-only label projection interface over storage `Catalog` (implemented in `zm-cluster`,
/// structured to plug straight into `@p1-index`'s `ValueId` API when merged).
pub trait CatalogView: Sync {
    /// Optional label-name integer ID lookup (hook for `@p1-index` `Catalog::name_id`).
    fn name_id(&self, _name: &str) -> Option<u32> {
        None
    }

    /// Batch-project canonical keys for `ids` under a single catalog read lock.
    /// Returns `(total_original_key_bytes, had_metadata_labels)`.
    fn project_batch(
        &self,
        ids: &[u32],
        grouping: &[String],
        without: bool,
        plain: bool,
        drop_name: bool,
        out: &mut KeyArena,
    ) -> Result<(usize, bool)>;

    /// Batch-extract specific label values as compact interned integer `ValueId`s under one lock.
    fn extract_labels_batch(&self, ids: &[u32], names: &[&str], out: &mut ExtractedLabels);

    /// Collect distinct `__name__` values among `ids` that do not end in `_total/_sum/_count/_bucket`.
    fn collect_non_counter_names(&self, ids: &[u32]) -> Vec<String>;

    /// Late-materialize canonical binary keys for final output `ids`.
    /// Returns `true` if any series carried `__type__` or `__unit__` metadata labels.
    fn materialize_keys(&self, ids: &[u32], drop_name: bool, out: &mut KeyArena) -> bool;

    /// Encode a single series's canonical key into `out` (used for rare tie-breaks / errors).
    fn canonical_key(&self, id: u32, drop_name: bool, out: &mut Vec<u8>);

    /// Read a single label value of one series (used for rare annotations / diagnostics).
    fn label_of(&self, id: u32, name: &str) -> String;

    /// O(1) check whether ANY series in the catalog carries `__type__` or `__unit__` metadata labels.
    fn catalog_has_metadata_labels(&self) -> bool {
        true
    }

    /// Fast check whether any series in `ids` contains `__type__` or `__unit__` metadata labels.
    fn has_any_metadata_labels(&self, ids: &[u32]) -> bool;
}

/// Unified window / scan operation executed by `StepScan` across BOTH bare `VectorSelector`
/// and ALL `MatrixSelector` functions (zero AST specialization).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum WindowOp {
    VectorSelector { lookback_ms: i64 },
    Rate,
    Increase,
    Delta,
    Irate,
    Idelta,
    Resets,
    Changes,
    CountOverTime,
    PresentOverTime,
    LastOverTime,
    FirstOverTime,
    MinOverTime,
    MaxOverTime,
    SumOverTime,
    AvgOverTime,
    Deriv,
    PredictLinear(f64),
    StddevOverTime,
    StdvarOverTime,
    QuantileOverTime(f64),
}

impl WindowOp {
    #[inline]
    pub fn keeps_name(self) -> bool {
        matches!(
            self,
            Self::VectorSelector { .. } | Self::LastOverTime | Self::FirstOverTime
        )
    }

    #[inline]
    pub fn is_counter_rate(self) -> bool {
        matches!(self, Self::Rate | Self::Increase)
    }

    #[inline]
    pub fn as_func_name(self) -> &'static str {
        match self {
            Self::VectorSelector { .. } => "selector",
            Self::Rate => "rate",
            Self::Increase => "increase",
            Self::Delta => "delta",
            Self::Irate => "irate",
            Self::Idelta => "idelta",
            Self::Resets => "resets",
            Self::Changes => "changes",
            Self::CountOverTime => "count_over_time",
            Self::PresentOverTime => "present_over_time",
            Self::LastOverTime => "last_over_time",
            Self::FirstOverTime => "first_over_time",
            Self::MinOverTime => "min_over_time",
            Self::MaxOverTime => "max_over_time",
            Self::SumOverTime => "sum_over_time",
            Self::AvgOverTime => "avg_over_time",
            Self::Deriv => "deriv",
            Self::PredictLinear(_) => "predict_linear",
            Self::StddevOverTime => "stddev_over_time",
            Self::StdvarOverTime => "stdvar_over_time",
            Self::QuantileOverTime(_) => "quantile_over_time",
        }
    }

    pub fn from_matrix_func(func: &str, scalar_param: Option<f64>) -> Option<Self> {
        Some(match func {
            "rate" => Self::Rate,
            "increase" => Self::Increase,
            "delta" => Self::Delta,
            "irate" => Self::Irate,
            "idelta" => Self::Idelta,
            "resets" => Self::Resets,
            "changes" => Self::Changes,
            "count_over_time" => Self::CountOverTime,
            "present_over_time" => Self::PresentOverTime,
            "last_over_time" => Self::LastOverTime,
            "first_over_time" => Self::FirstOverTime,
            "min_over_time" => Self::MinOverTime,
            "max_over_time" => Self::MaxOverTime,
            "sum_over_time" => Self::SumOverTime,
            "avg_over_time" => Self::AvgOverTime,
            "deriv" => Self::Deriv,
            "predict_linear" => Self::PredictLinear(scalar_param.unwrap_or(f64::NAN)),
            "stddev_over_time" => Self::StddevOverTime,
            "stdvar_over_time" => Self::StdvarOverTime,
            "quantile_over_time" => Self::QuantileOverTime(scalar_param.unwrap_or(f64::NAN)),
            _ => return None,
        })
    }

    /// True if the storage columnar `Span` fast window evaluator supports this operation.
    #[inline]
    pub fn supports_span(self) -> bool {
        match self {
            Self::QuantileOverTime(q) => q.is_finite() && (0.0..=1.0).contains(&q),
            Self::PredictLinear(t) => t.is_finite(),
            _ => true,
        }
    }
}

/// Parameters for evaluating one morsel of a `StepScan` over `MorselSource`.
#[derive(Clone, Debug)]
pub struct WindowMorselReq {
    pub op: WindowOp,
    pub grid: StepGrid,
    pub window_ms: i64,
    pub offset_ms: i64,
    pub pinned_ts: Option<i64>,
    pub lookback_ms: i64,
    pub anchored: bool,
    pub smoothed: bool,
    pub use_start_timestamps: bool,
    pub stats_hint_mode: bool,
    pub collect_stats: bool,
    pub arg_pos: usize,
    pub param_pos: usize,
}

#[derive(Clone, Debug, Default)]
pub struct MorselStats {
    pub total_queryable: usize,
    pub samples_read: usize,
    pub max_win_samples: usize,
    pub used_float_spans: bool,
    pub fell_back: bool,
}

/// Compact output of evaluating a single morsel of `SeriesId`s over `StepGrid`.
pub struct MorselEval {
    /// Active storage `SeriesId`s that produced at least one float or histogram point.
    pub active_ids: Vec<u32>,
    pub values: BatchValues,
    pub histograms: Option<HistOverlay>,
    /// True if every float value in `values` is finite and `|v| < 1e290` (safe for SIMD accumulate).
    pub all_safe_finite: bool,
    pub annotations: Annotations,
    pub stats: MorselStats,
}

/// Storage-backed morsel scanner for a single matched `VectorSelector`.
/// Matches `SeriesId`s ONCE without loading samples or materializing `Labels`, then
/// scans & evaluates morsels in parallel via Rayon.
pub trait MorselSource: Sync {
    fn total_series(&self) -> usize;
    fn has_derived(&self) -> bool;
    /// If the selector has an exact `__name__="foo"` matcher, returns `Some("foo")`.
    fn exact_single_metric_name(&self) -> Option<&str>;
    /// Evaluate `req` on `ids[series_range]` and return compact `MorselEval`.
    fn eval_window_morsel(
        &self,
        series_range: std::ops::Range<usize>,
        req: &WindowMorselReq,
    ) -> Result<MorselEval>;
    fn catalog(&self) -> &dyn CatalogView;
    fn derived_series(&self, lo_ms: i64, hi_ms: i64) -> Result<Vec<SelectedSeries>>;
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

    /// Open a streaming storage-backed `MorselSource` (local storage path).
    /// Returns `None` for non-local sources (e.g. unit-test `MemDb` or remote cluster gateways).
    fn open_morsel_source(
        &self,
        _selector: &CompiledSelector,
        _lo_ms: i64,
        _hi_ms: i64,
    ) -> Option<Result<Box<dyn MorselSource + '_>>> {
        None
    }

    /// Optional read-only `CatalogView` for late label materialization and integer label extraction.
    fn catalog_view(&self) -> Option<&dyn CatalogView> {
        None
    }

    /// Record columnar scan telemetry & RangeCache shift accounting for local queries.
    fn record_columnar_scan(
        &self,
        _series_count: usize,
        _read_through_ms: i64,
        _used_spans: bool,
        _fell_back: bool,
    ) {
    }

    /// Approximate active concurrent query count for adaptive Morsel parallelism.
    fn active_concurrency(&self) -> usize {
        1
    }

    /// Optional distributed cluster shard-pushdown returning final Prometheus JSON directly
    /// (ONLY used by distributed cluster gateways; local storage uses the unified Morsel engine).
    fn try_cluster_window_json(
        &self,
        _plan: &crate::ast::BatchPlan,
        _selector: &CompiledSelector,
    ) -> Option<Result<Vec<u8>>> {
        None
    }

    /// Optional distributed cluster shard-pushdown returning a structured `BatchMatrix`.
    fn try_cluster_window(
        &self,
        _plan: &crate::ast::BatchPlan,
        _selector: &CompiledSelector,
    ) -> Option<Result<BatchMatrix>> {
        None
    }
}

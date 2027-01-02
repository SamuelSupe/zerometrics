//! PromQL runtime value types, Labels, Annotations, and unified SoA primitives.
pub(crate) use crate::format::{format_go_g, go_quote_bytes};
use crate::{
    ast::BatchPlan as Bp, format::format_go_2g, histogram::FloatHistogram,
    matcher::CompiledSelector as Sel,
};
use anyhow::{Result, bail};
use chrono::{DateTime, SecondsFormat};
use rayon::prelude::*;
use std::{cmp::Ordering, collections::BTreeMap, ops::Range};

pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
pub const NORMAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0001;
#[inline]
pub fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}
#[inline]
pub fn stale_nan() -> f64 {
    f64::from_bits(STALE_NAN_BITS)
}
pub(crate) fn cmp_prom_float(va: f64, vb: f64, desc: bool) -> Ordering {
    if va.is_nan() || vb.is_nan() {
        return va.is_nan().cmp(&vb.is_nan());
    }
    let ord = va.partial_cmp(&vb).unwrap_or(Ordering::Equal);
    if desc { ord.reverse() } else { ord }
}
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScalarSource<'a> {
    Const(f64),
    Steps(&'a [f64]),
}
impl ScalarSource<'_> {
    pub(crate) fn at(self, s: usize) -> f64 {
        match self {
            Self::Const(v) => v,
            Self::Steps(a) => a[s],
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Labels(pub Vec<(String, String)>);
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
    pub fn from_canonical_key(mut key: &[u8]) -> Result<Self> {
        let mut pairs = Vec::with_capacity(8);
        while !key.is_empty() {
            let Some((kb, vb, _, rest)) = decode_canonical_entry(key) else {
                bail!("truncated canonical key");
            };
            let (k, v) = (std::str::from_utf8(kb)?, std::str::from_utf8(vb)?);
            if !v.is_empty() {
                pairs.push((k.to_owned(), v.to_owned()));
            }
            key = rest;
        }
        Ok(Self(pairs))
    }
    pub fn get(&self, name: &str) -> &str {
        let i = self.0.binary_search_by(|(k, _)| k.as_str().cmp(name));
        i.map_or("", |i| self.0[i].1.as_str())
    }
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let (name, val) = (name.into(), value.into());
        match self.0.binary_search_by(|(k, _)| k.cmp(&name)) {
            Ok(i) if val.is_empty() => drop(self.0.remove(i)),
            Ok(i) => self.0[i].1 = val,
            Err(i) if !val.is_empty() => self.0.insert(i, (name, val)),
            Err(_) => {}
        }
    }
    pub fn drop_name(&self) -> Self {
        let mut v = self.0.clone();
        v.retain(|(k, _)| !is_meta_label(k.as_bytes()));
        Self(v)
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
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct FPoint {
    pub ts: i64,
    pub val: f64,
    pub st: i64,
}
const _: () = {
    use std::mem::offset_of as off;
    use zm_core::kernel::promql::Point24 as P;
    assert!(size_of::<FPoint>() == size_of::<P>() && align_of::<FPoint>() == align_of::<P>());
    assert!(off!(FPoint, ts) == off!(P, ts) && off!(FPoint, val) == off!(P, val));
    assert!(off!(FPoint, st) == off!(P, st));
};
impl FPoint {
    #[inline]
    pub fn as_point24_slice(slice: &[Self]) -> &[zm_core::kernel::promql::Point24] {
        // SAFETY: compile-time layout assertions above guarantee identical representation.
        unsafe { std::slice::from_raw_parts(slice.as_ptr().cast(), slice.len()) }
    }
}
#[derive(Clone, Debug)]
pub struct HPoint {
    pub ts: i64,
    pub hist: FloatHistogram,
    pub st: i64,
    pub reset_from_prior: bool,
}
impl HPoint {
    pub(crate) fn at(ts: i64, hist: FloatHistogram) -> Self {
        Self {
            ts,
            hist,
            st: 0,
            reset_from_prior: false,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Series {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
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
    pub warnings: BTreeMap<String, Option<usize>>,
    pub infos: BTreeMap<String, Option<usize>>,
    pub mono_fix: Option<MonoFix>,
    pub start_time_overlaps: BTreeMap<String, (usize, usize)>,
}
impl Annotations {
    pub fn warn(&mut self, msg: impl Into<String>) {
        self.warnings.insert(msg.into(), None);
    }
    pub fn warn_at(&mut self, msg: impl Into<String>, pos: usize) {
        self.warnings.insert(msg.into(), Some(pos));
    }
    pub fn info_at(&mut self, msg: impl Into<String>, pos: usize) {
        self.infos.insert(msg.into(), Some(pos));
    }
    fn merge_mono(&mut self, o: MonoFix) {
        let Some(m) = &mut self.mono_fix else {
            return self.mono_fix = Some(o);
        };
        (m.min_ts, m.max_ts) = (m.min_ts.min(o.min_ts), m.max_ts.max(o.max_ts));
        m.min_bucket = m.min_bucket.min(o.min_bucket);
        m.max_bucket = m.max_bucket.max(o.max_bucket);
        (m.max_diff, m.count) = (m.max_diff.max(o.max_diff), m.count + o.count);
    }
    pub fn add_mono_fix(&mut self, pos: usize, ts: i64, min_b: f64, max_b: f64, max_d: f64) {
        self.merge_mono(MonoFix {
            pos,
            min_ts: ts,
            max_ts: ts,
            min_bucket: min_b,
            max_bucket: max_b,
            max_diff: max_d,
            count: 1,
        });
    }
    fn add_overlap(&mut self, name: String, pos: usize, n: usize) {
        let e = self.start_time_overlaps.entry(name).or_insert((pos, 0));
        (e.0, e.1) = (pos, e.1 + n);
    }
    pub fn add_start_time_overlap(&mut self, name: &str, pos: usize) {
        self.add_overlap(name.into(), pos, 1);
    }
    pub fn merge(&mut self, o: Annotations) {
        self.warnings.extend(o.warnings);
        self.infos.extend(o.infos);
        for (name, (pos, cnt)) in o.start_time_overlaps {
            self.add_overlap(name, pos, cnt);
        }
        if let Some(om) = o.mono_fix {
            self.merge_mono(om);
        }
    }
    pub fn is_empty(&self) -> bool {
        self.warnings.is_empty()
            && self.infos.is_empty()
            && self.mono_fix.is_none()
            && self.start_time_overlaps.is_empty()
    }
    pub fn render(&self, expr: &str) -> (Vec<String>, Vec<String>) {
        let lc = |p| crate::parser::line_col(expr, p);
        let fmt_e = |(m, p): (&String, &Option<usize>)| {
            p.map_or_else(|| m.clone(), |p| format!("{m} ({}:{})", lc(p).0, lc(p).1))
        };
        let mut warnings: Vec<_> = self.warnings.iter().map(fmt_e).collect();
        for (name, &(pos, cnt)) in &self.start_time_overlaps {
            let ((l, c), qn) = (lc(pos), go_quote_bytes(name.as_bytes()));
            let occ = if cnt > 1 {
                format!(" ({cnt} occurrences)")
            } else {
                String::new()
            };
            warnings.push(format!("PromQL warning: sample has start time that overlaps with previous sample timestamp for metric {qn}{occ} ({l}:{c})"));
        }
        let mut infos: Vec<_> = self.infos.iter().map(fmt_e).collect();
        if let Some(m) = &self.mono_fix {
            let (l, c) = lc(m.pos);
            let ts = |ms| {
                let dt = DateTime::from_timestamp(ms / 1000, 0).unwrap_or_default();
                dt.to_rfc3339_opts(SecondsFormat::Secs, true)
            };
            let (b0, b1) = (format_go_g(m.min_bucket), format_go_g(m.max_bucket));
            let (t0, t1) = (ts(m.min_ts), ts(m.max_ts));
            let (md, n) = (format_go_2g(m.max_diff), m.count);
            infos.push(format!("PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile), from buckets {b0} to {b1}, with a max diff of {md}, over {n} samples from {t0} to {t1} ({l}:{c})"));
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
#[derive(Clone, Debug)]
pub struct SelectedSeries {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}
pub struct BatchMatrix {
    pub series: Vec<Series>,
    pub series_touched: usize,
}
#[derive(Clone, Debug)]
pub struct KeyArena {
    bytes: Vec<u8>,
    offsets: Vec<usize>,
}
impl Default for KeyArena {
    fn default() -> Self {
        Self::with_capacity(0, 0)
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
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }
    pub fn push(&mut self, key: &[u8]) -> u32 {
        let idx = self.len() as u32;
        self.bytes.extend_from_slice(key);
        self.offsets.push(self.bytes.len());
        idx
    }
    #[inline]
    pub fn get(&self, idx: u32) -> &[u8] {
        let i = idx as usize;
        &self.bytes[self.offsets[i]..self.offsets[i + 1]]
    }
    pub fn append_arena(&mut self, other: &KeyArena) {
        if other.is_empty() {
            return;
        }
        let base = self.bytes.len();
        self.bytes.extend_from_slice(&other.bytes);
        self.offsets.reserve(other.len());
        for &off in &other.offsets[1..] {
            self.offsets.push(base + off);
        }
    }
}
fn is_meta_label(k: &[u8]) -> bool {
    matches!(k, b"__name__" | b"__type__" | b"__unit__")
}
pub type CanonicalEntry<'a> = (&'a [u8], &'a [u8], &'a [u8], &'a [u8]);
#[inline]
pub fn decode_canonical_entry(rest: &[u8]) -> Option<CanonicalEntry<'_>> {
    let h = rest.get(..4)?;
    let u16 = |a, b| u16::from_le_bytes([a, b]) as usize;
    let (nk, nv) = (u16(h[0], h[1]), u16(h[2], h[3]));
    let (hdr, kl, vl): (usize, usize, usize) = if nk == 0 && nv == 0 {
        let x = rest.get(4..12)?;
        let u = |s: &[u8]| u32::from_le_bytes(s.try_into().unwrap()) as usize;
        (12, u(&x[..4]), u(&x[4..]))
    } else {
        (4, nk, nv)
    };
    let end = hdr.checked_add(kl)?.checked_add(vl)?;
    let e = rest.get(..end)?;
    Some((&e[hdr..hdr + kl], &e[hdr + kl..end], e, &rest[end..]))
}
pub struct CanonicalIter<'a>(&'a [u8]);
impl<'a> Iterator for CanonicalIter<'a> {
    type Item = (&'a [u8], &'a [u8], &'a [u8]);
    fn next(&mut self) -> Option<Self::Item> {
        let Some((k, v, e, t)) = decode_canonical_entry(self.0) else {
            self.0 = &[];
            return None;
        };
        self.0 = t;
        Some((k, v, e))
    }
}
pub fn canonical_iter(key: &[u8]) -> CanonicalIter<'_> {
    CanonicalIter(key)
}
pub fn canonical_label<'a>(key: &'a [u8], name: &str) -> &'a str {
    let t = name.as_bytes();
    let v = canonical_iter(key)
        .find(|(k, _, _)| *k >= t)
        .filter(|(k, _, _)| *k == t)
        .map(|(_, v, _)| v);
    v.and_then(|b| std::str::from_utf8(b).ok()).unwrap_or("")
}
pub fn canonical_has_metadata_labels(key: &[u8]) -> bool {
    canonical_iter(key).any(|(k, _, _)| k == b"__type__" || k == b"__unit__")
}
pub fn canonical_drop_name(key: &[u8], out: &mut Vec<u8>) {
    canonical_iter(key)
        .filter(|(k, _, _)| !is_meta_label(k))
        .for_each(|(_, _, e)| out.extend_from_slice(e));
}
pub fn canonical_project(key: &[u8], grp: &[String], wo: bool, dm: bool, out: &mut Vec<u8>) {
    for (k, _, e) in canonical_iter(key) {
        let m = grp.iter().any(|g| g.as_bytes() == k);
        if (wo && !m && !(dm && is_meta_label(k))) || (!wo && m) {
            out.extend_from_slice(e);
        }
    }
}
pub fn canonical_set_label(key: &[u8], dst: &str, val: &str, out: &mut Vec<u8>) {
    let (db, vb, mut ins) = (dst.as_bytes(), val.as_bytes(), false);
    for (k, _, e) in canonical_iter(key) {
        if !ins && k >= db {
            push_canonical_entry(out, db, vb);
            ins = true;
            if k == db {
                continue;
            }
        }
        out.extend_from_slice(e);
    }
    if !ins {
        push_canonical_entry(out, db, vb);
    }
}
/// Single-pass merge of `key` with strictly sorted, deduplicated `(label_name, label_value)` updates.
pub fn canonical_set_labels_sorted(key: &[u8], updates: &[(&[u8], &[u8])], out: &mut Vec<u8>) {
    let mut ui = 0usize;
    for (k, _, e) in canonical_iter(key) {
        while ui < updates.len() && updates[ui].0 < k {
            push_canonical_entry(out, updates[ui].0, updates[ui].1);
            ui += 1;
        }
        if ui < updates.len() && updates[ui].0 == k {
            push_canonical_entry(out, updates[ui].0, updates[ui].1);
            ui += 1;
            continue;
        }
        out.extend_from_slice(e);
    }
    while ui < updates.len() {
        push_canonical_entry(out, updates[ui].0, updates[ui].1);
        ui += 1;
    }
}
#[inline]
pub fn push_canonical_entry(out: &mut Vec<u8>, k: &[u8], v: &[u8]) {
    if v.is_empty() {
        return;
    }
    let cap = u32::MAX as usize;
    let (kl, vl) = (k.len().min(cap), v.len().min(cap));
    if kl <= u16::MAX as usize && vl <= u16::MAX as usize {
        out.extend_from_slice(&(kl as u16).to_le_bytes());
        out.extend_from_slice(&(vl as u16).to_le_bytes());
    } else {
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&(kl as u32).to_le_bytes());
        out.extend_from_slice(&(vl as u32).to_le_bytes());
    }
    out.extend_from_slice(&k[..kl]);
    out.extend_from_slice(&v[..vl]);
}
pub fn canonical_from_labels(labels: &Labels, out: &mut Vec<u8>) {
    for (k, v) in &labels.0 {
        push_canonical_entry(out, k.as_bytes(), v.as_bytes());
    }
}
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SeriesKey {
    Storage { id: u32, drop_name: bool },
    Derived(u32),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepGrid {
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    pub count: usize,
}
impl StepGrid {
    pub fn instant(ts: i64) -> Self {
        Self::range(ts, ts, 0)
    }
    pub fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> Self {
        let count = if step_ms <= 0 || end_ms < start_ms {
            1
        } else {
            let span = (i128::from(end_ms) - i128::from(start_ms)) as u128;
            let q = usize::try_from(span / step_ms as u128).unwrap_or(usize::MAX - 1);
            q.saturating_add(1)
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
        let t = i128::from(self.start_ms) + i128::from(step_idx as u64) * i128::from(self.step_ms);
        t.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
    }
    pub fn is_range(&self) -> bool {
        self.step_ms > 0
    }
}
fn bit_set(present: &[u64], idx: usize) -> bool {
    present.is_empty() || ((present[idx >> 6] >> (idx & 63)) & 1 != 0)
}
#[derive(Clone, Debug)]
pub enum BatchValues {
    Dense {
        vals: Vec<f64>,
        present: Vec<u64>,
        steps: usize,
    },
    Sparse {
        offsets: Vec<u32>,
        step_idx: Vec<u32>,
        vals: Vec<f64>,
    },
}
type DenseRow<'a> = (&'a [f64], &'a [u64], usize);
impl BatchValues {
    pub fn empty_dense(steps: usize) -> Self {
        Self::Dense {
            vals: Vec::new(),
            present: Vec::new(),
            steps,
        }
    }
    #[inline(always)]
    fn row_view(&self, si: usize) -> Result<DenseRow<'_>, (&[u32], &[f64])> {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } => Ok((vals, present, *steps)),
            Self::Sparse {
                offsets,
                step_idx,
                vals,
            } => {
                let (lo, hi) = (offsets[si] as usize, offsets[si + 1] as usize);
                Err((&step_idx[lo..hi], &vals[lo..hi]))
            }
        }
    }
    pub fn total_points(&self) -> usize {
        match self {
            Self::Dense { vals, present, .. } if present.is_empty() => vals.len(),
            Self::Dense { present, .. } => present.iter().map(|w| w.count_ones() as usize).sum(),
            Self::Sparse { vals, .. } => vals.len(),
        }
    }
    pub fn is_present(&self, si: usize, step: usize) -> bool {
        self.value_at(si, step).is_some()
    }
    #[inline]
    pub fn value_at(&self, si: usize, step: usize) -> Option<f64> {
        match self.row_view(si) {
            Ok((v, p, st)) => bit_set(p, si * st + step).then(|| v[si * st + step]),
            Err((idx, v)) => idx.binary_search(&(step as u32)).ok().map(|p| v[p]),
        }
    }
    #[inline]
    pub fn for_each_present(&self, si: usize, mut f: impl FnMut(u32, f64)) {
        match self.row_view(si) {
            Ok((v, p, st)) => {
                let b = si * st;
                for (s, &x) in v[b..b + st].iter().enumerate() {
                    if bit_set(p, b + s) {
                        f(s as u32, x);
                    }
                }
            }
            Err((idx, v)) => idx.iter().zip(v).for_each(|(&s, &x)| f(s, x)),
        }
    }
    pub fn map_in_place(&mut self, f: impl Fn(usize, f64) -> f64 + Sync) {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
            } => {
                let sc = (*steps).max(1);
                if present.is_empty() && vals.len() >= 16_384 {
                    let g = |(i, x): (usize, &mut f64)| *x = f(i % sc, *x);
                    vals.par_iter_mut().enumerate().for_each(g);
                } else {
                    for (i, x) in vals.iter_mut().enumerate() {
                        if bit_set(present, i) {
                            *x = f(i % sc, *x);
                        }
                    }
                }
            }
            Self::Sparse { step_idx, vals, .. } => {
                let g = |(&s, x): (&u32, &mut f64)| *x = f(s as usize, *x);
                if vals.len() >= 16_384 {
                    step_idx.par_iter().zip(vals.par_iter_mut()).for_each(g);
                } else {
                    step_idx.iter().zip(vals).for_each(g);
                }
            }
        }
    }
    pub fn dense_full_row(&self, si: usize) -> Option<&[f64]> {
        match self.row_view(si) {
            Ok((v, [], st)) => Some(&v[si * st..(si + 1) * st]),
            _ => None,
        }
    }
    pub fn contiguous_row(&self, si: usize) -> Option<(usize, &[f64])> {
        match self.row_view(si) {
            Ok((v, [], st)) if st > 0 => Some((0, &v[si * st..(si + 1) * st])),
            Err((idx, v)) if !idx.is_empty() => {
                let ok = (*idx.last().unwrap() - idx[0]) as usize + 1 == idx.len();
                ok.then_some((idx[0] as usize, v))
            }
            _ => None,
        }
    }
    pub fn series_has_any(&self, si: usize) -> bool {
        match self.row_view(si) {
            Ok((_, p, st)) => st > 0 && (p.is_empty() || (0..st).any(|s| bit_set(p, si * st + s))),
            Err((idx, _)) => !idx.is_empty(),
        }
    }
}
pub type HistOverlay = Vec<(usize, Vec<(u32, HPoint)>)>;
#[derive(Clone, Debug, Default)]
pub struct ExtractedLabels {
    pub num_cols: usize,
    pub num_rows: usize,
    pub ids: Vec<u32>,
    dict_bytes: Vec<u8>,
    dict_offsets: Vec<usize>,
}
impl ExtractedLabels {
    pub fn reset(&mut self, cols: usize, rows: usize) {
        (self.num_cols, self.num_rows) = (cols, rows);
        self.ids.clear();
        self.ids.resize(cols * rows, 0);
        self.dict_bytes.clear();
        self.dict_offsets.clear();
        self.dict_offsets.push(0);
    }
    #[inline]
    pub fn set(&mut self, r: usize, c: usize, id: u32) {
        self.ids[r * self.num_cols + c] = id;
    }
    #[inline]
    pub fn get(&self, r: usize, c: usize) -> u32 {
        self.ids[r * self.num_cols + c]
    }
    pub fn row_slice(&self, r: usize) -> &[u32] {
        let b = r * self.num_cols;
        &self.ids[b..b + self.num_cols]
    }
    #[inline]
    pub fn val_bytes(&self, id: u32) -> &[u8] {
        if id == 0 {
            return &[];
        }
        let i = id as usize;
        &self.dict_bytes[self.dict_offsets[i - 1]..self.dict_offsets[i]]
    }
    pub fn val_str(&self, id: u32) -> &str {
        std::str::from_utf8(self.val_bytes(id)).unwrap_or("")
    }
    pub fn push_value(&mut self, val: &[u8]) -> u32 {
        if val.is_empty() {
            return 0;
        }
        let id = self.dict_offsets.len() as u32;
        self.dict_bytes.extend_from_slice(val);
        self.dict_offsets.push(self.dict_bytes.len());
        id
    }
}
pub trait CatalogView: Sync {
    fn name_id(&self, _name: &str) -> Option<u32> {
        None
    }
    fn project_batch(
        &self,
        ids: &[u32],
        g: &[String],
        wo: bool,
        pl: bool,
        dn: bool,
        out: &mut KeyArena,
    ) -> Result<(usize, bool)>;
    fn extract_labels_batch(&self, ids: &[u32], names: &[&str], out: &mut ExtractedLabels);
    fn collect_non_counter_names(&self, ids: &[u32]) -> Vec<String>;
    fn materialize_keys(&self, ids: &[u32], drop_name: bool, out: &mut KeyArena) -> bool {
        self.project_batch(ids, &[], false, true, drop_name, out)
            .is_ok_and(|(_, m)| m)
    }
    fn canonical_key(&self, id: u32, drop_name: bool, out: &mut Vec<u8>);
    fn label_of(&self, id: u32, name: &str) -> String;
    fn catalog_has_metadata_labels(&self) -> bool {
        true
    }
    fn has_any_metadata_labels(&self, ids: &[u32]) -> bool;
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum WindowOp {
    VectorSelector { lookback_ms: i64 },
    Timestamp { lookback_ms: i64 },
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
    pub fn keeps_name(self) -> bool {
        matches!(
            self,
            Self::VectorSelector { .. } | Self::LastOverTime | Self::FirstOverTime
        )
    }
    pub fn is_counter_rate(self) -> bool {
        matches!(self, Self::Rate | Self::Increase)
    }
    pub fn is_selector(self) -> bool {
        matches!(self, Self::VectorSelector { .. } | Self::Timestamp { .. })
    }
    pub fn from_matrix_func(func: &str, p: Option<f64>) -> Option<Self> {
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
            "stddev_over_time" => Self::StddevOverTime,
            "stdvar_over_time" => Self::StdvarOverTime,
            "predict_linear" => Self::PredictLinear(p.unwrap_or(f64::NAN)),
            "quantile_over_time" => Self::QuantileOverTime(p.unwrap_or(f64::NAN)),
            _ => return None,
        })
    }
    pub fn supports_span(self) -> bool {
        match self {
            Self::QuantileOverTime(q) => q.is_finite() && (0.0..=1.0).contains(&q),
            Self::PredictLinear(t) => t.is_finite(),
            _ => true,
        }
    }
}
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
    pub step_params: Option<Vec<f64>>,
}
impl WindowMorselReq {
    pub fn time_bounds(&self) -> (i64, i64) {
        let (off, lb) = (self.offset_ms, self.lookback_ms);
        let at = |ms| self.pinned_ts.unwrap_or(ms).saturating_sub(off);
        let (s0, s1) = (at(self.grid.start_ms), at(self.grid.end_ms));
        let lo = if self.op.is_selector() {
            s0.saturating_sub(lb).saturating_add(1)
        } else {
            let ext = lb * i64::from(self.anchored || self.smoothed);
            s0.saturating_sub(self.window_ms).saturating_sub(ext)
        };
        let add_hi = self.smoothed && !matches!(self.op, WindowOp::Timestamp { .. });
        (lo, s1.saturating_add(lb * i64::from(add_hi)))
    }
}
#[derive(Clone, Debug, Default)]
pub struct MorselStats {
    pub total_queryable: usize,
    pub samples_read: usize,
    pub max_win_samples: usize,
    pub series_touched: usize,
    pub peak_samples: usize,
    pub used_float_spans: bool,
    pub fell_back: bool,
}
pub struct MorselEval {
    pub active_ids: Vec<u32>,
    pub values: BatchValues,
    pub histograms: Option<HistOverlay>,
    pub all_safe_finite: bool,
    pub annotations: Annotations,
    pub stats: MorselStats,
    pub charged_bytes: usize,
}
pub trait MorselSource: Sync {
    fn total_series(&self) -> usize;
    fn has_derived(&self) -> bool;
    fn exact_single_metric_name(&self) -> Option<&str>;
    fn eval_window_morsel(&self, r: Range<usize>, req: &WindowMorselReq) -> Result<MorselEval>;
    fn catalog(&self) -> &dyn CatalogView;
    fn derived_series(&self, lo_ms: i64, hi_ms: i64) -> Result<Vec<SelectedSeries>>;
    fn charge_extra_bytes(&self, _bytes: usize) -> Result<()> {
        Ok(())
    }
    fn release_morsel_bytes(&self, _bytes: usize) {}
}
pub trait Queryable: Sync {
    fn select(&self, lo: i64, hi: i64, sel: &Sel) -> Result<Vec<SelectedSeries>>;
    fn is_cancelled(&self) -> bool;
    fn open_morsel_source(
        &self,
        _s: &Sel,
        _lo: i64,
        _hi: i64,
    ) -> Option<Result<Box<dyn MorselSource + '_>>> {
        None
    }
    fn catalog_view(&self) -> Option<&dyn CatalogView> {
        None
    }
    fn record_columnar_scan(&self, _series: usize, _through: i64, _spans: bool, _fb: bool) {}
    fn active_concurrency(&self) -> usize {
        1
    }
    fn query_memory_bytes(&self) -> usize {
        256 << 20
    }
    fn try_cluster_window_json(&self, _p: &Bp, _s: &Sel) -> Option<Result<Vec<u8>>> {
        None
    }
    fn try_cluster_window(&self, _p: &Bp, _s: &Sel) -> Option<Result<BatchMatrix>> {
        None
    }
}

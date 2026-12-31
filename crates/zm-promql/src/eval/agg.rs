//! Unbounded Streaming Morsel `HashAggregate` & `O(N log K)` `TopK`/`BottomK` physical operator.
//!
//! Two seamlessly unified execution modes (zero hardcoded `50M` or `64 MiB` fallbacks!):
//! 1. **Fused Super-Morsel Streaming over `MorselSource`**: scans storage in parallel morsels
//!    (1,024–4,096 series), extracts compact integer `ValId` grouping keys under one catalog lock,
//!    folds directly into group accumulators (in parallel across groups/steps or inside worker
//!    threads for associative ops), and drops raw sample buffers after every Super-Morsel!
//! 2. **Composable `SeriesBatch -> SeriesBatch`**: handles arbitrary nested aggregations,
//!    post-join / post-`label_replace` aggregations, `count_values`, and `MemDb`/cluster inputs
//!    without eager `Labels` materialization.
//!
//! Preserves 100% Prometheus 3.17.0 0-ULP semantics (Neumaier/Kahan exact `SeriesId` order,
//! `incremental_mean` overflow protection, Welford+Kahan stddev/stdvar, `-0.0`, `NaN`, histograms).
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit, pack_step_rows_auto},
    map_select_error,
    scan::{
        ScanSpec, build_morsel_req, extract_scan_spec, morsel_schedule, scan_time_bounds,
        unwrap_const_scalar,
    },
};
use crate::{
    aggregators::{calc_quantile, kahan_add, validate_k_param},
    ast::{AggOp, Expr},
    format::{compare_canonical_keys, format_float_fixed_go},
    functions::maybe_warn_not_counter_name,
    histogram::HistAccumulator,
    matcher::CompiledSelector,
    value::{
        Annotations, BatchValues, CatalogView, ExtractedLabels, HPoint, HistOverlay, KeyArena,
        MorselEval, MorselSource, SeriesKey, StepGrid, canonical_label, canonical_project,
        canonical_set_label, format_go_g, go_quote_bytes, push_canonical_entry,
    },
};
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::{cmp::Ordering, collections::BinaryHeap, hash::BuildHasher};
use zm_core::kernel::steps::Slot;

/// Per-(group, step) exact Prometheus 3.17.0 accumulator state.
#[derive(Default)]
struct StepAcc {
    count: u32,
    slot: Slot, // value + Neumaier correction (also stores min/max value or mean)
    mean: f64,
    c_mean: f64,
    aux: f64,
    c_aux: f64,
    incremental: bool,
    non_finite: bool,
    has_float: bool,
    has_hist: bool,
    invalid_hist: bool,
    vals: Vec<f64>,
    hist: Option<HistAccumulator>,
}

impl StepAcc {
    #[inline]
    fn push_float(&mut self, op: AggOp, v: f64) {
        self.count += 1;
        self.has_float = true;
        if self.has_hist && matches!(op, AggOp::Sum | AggOp::Avg) {
            return;
        }
        match op {
            AggOp::Sum => {
                if self.count == 1 {
                    self.slot.value = v;
                    self.slot.correction = 0.0;
                } else {
                    kahan_add(&mut self.slot.value, &mut self.slot.correction, v);
                }
            }
            AggOp::Avg => {
                if self.count == 1 {
                    self.slot.value = v;
                    self.slot.correction = 0.0;
                    self.mean = v;
                    self.c_mean = 0.0;
                } else if !self.incremental {
                    let mut nv = self.slot.value;
                    let mut nc = self.slot.correction;
                    kahan_add(&mut nv, &mut nc, v);
                    if !nv.is_infinite() || v.is_infinite() {
                        self.slot.value = nv;
                        self.slot.correction = nc;
                    } else {
                        self.incremental = true;
                        let prev_n = (self.count - 1) as f64;
                        self.mean = self.slot.value / prev_n;
                        self.c_mean = self.slot.correction / prev_n;
                        let n = self.count as f64;
                        let q = prev_n / n;
                        self.mean *= q;
                        self.c_mean *= q;
                        kahan_add(&mut self.mean, &mut self.c_mean, v / n);
                    }
                } else if v.is_infinite() {
                    self.mean += v;
                    self.c_mean = 0.0;
                } else {
                    let n = self.count as f64;
                    let q = ((self.count - 1) as f64) / n;
                    self.mean *= q;
                    self.c_mean *= q;
                    kahan_add(&mut self.mean, &mut self.c_mean, v / n);
                }
            }
            AggOp::Min => {
                if self.count == 1 || self.slot.value.is_nan() || v < self.slot.value {
                    self.slot.value = v;
                }
            }
            AggOp::Max => {
                if self.count == 1 || self.slot.value.is_nan() || v > self.slot.value {
                    self.slot.value = v;
                }
            }
            AggOp::Count | AggOp::Group => {}
            AggOp::Stddev | AggOp::Stdvar => {
                if !v.is_finite() {
                    self.non_finite = true;
                }
                if self.count == 1 {
                    self.mean = v;
                    self.c_mean = 0.0;
                    self.aux = 0.0;
                    self.c_aux = 0.0;
                } else {
                    let n = self.count as f64;
                    let d1 = v - (self.mean + self.c_mean);
                    kahan_add(&mut self.mean, &mut self.c_mean, d1 / n);
                    let d2 = v - (self.mean + self.c_mean);
                    kahan_add(&mut self.aux, &mut self.c_aux, d1 * d2);
                }
            }
            AggOp::Quantile => {
                self.vals.push(v);
            }
            _ => {}
        }
    }

    fn push_hist(
        &mut self,
        op: AggOp,
        h: &crate::histogram::FloatHistogram,
        metric_name: &str,
        expr_pos: usize,
        annos: &mut Annotations,
    ) {
        match op {
            AggOp::Sum | AggOp::Avg => {
                self.count += 1;
                let is_avg = op == AggOp::Avg;
                self.has_hist = true;
                if self.has_float || self.invalid_hist {
                    return;
                }
                if let Some(acc) = &mut self.hist {
                    if acc.add(h).is_err() {
                        annos.warn_at(
                            format!(
                                "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                                go_quote_bytes(metric_name.as_bytes())
                            ),
                            expr_pos,
                        );
                        self.hist = None;
                        self.invalid_hist = true;
                    }
                } else {
                    self.hist = Some(HistAccumulator::new(h.clone(), is_avg));
                }
            }
            AggOp::Count | AggOp::Group => {
                self.count += 1;
            }
            AggOp::Min | AggOp::Max | AggOp::Stddev | AggOp::Stdvar | AggOp::Quantile => {
                // Histograms are ignored and MUST NOT increment float sample `count`!
                annos.info_at(
                    format!(
                        "PromQL info: ignored histogram in {} aggregation",
                        op.as_str()
                    ),
                    expr_pos,
                );
            }
            _ => {}
        }
    }

    fn finish(
        &mut self,
        op: AggOp,
        q_param: f64,
        expr_pos: usize,
        annos: &mut Annotations,
    ) -> Option<FinishedVal> {
        if self.count == 0 {
            return None;
        }
        match op {
            AggOp::Sum | AggOp::Avg => {
                if self.has_float && self.has_hist {
                    annos.warn_at(
                        "PromQL warning: encountered a mix of histograms and floats for aggregation",
                        expr_pos,
                    );
                    return None;
                }
                if self.invalid_hist {
                    return None;
                }
                if self.has_hist {
                    let acc = self.hist.take()?;
                    if acc.counter_reset_collision() {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram aggregation",
                            expr_pos,
                        );
                    }
                    if acc.reconciled() {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during aggregation",
                            expr_pos,
                        );
                    }
                    Some(FinishedVal::Hist(acc.finish()))
                } else if self.has_float {
                    let v = if op == AggOp::Sum {
                        self.slot.value + self.slot.correction
                    } else if self.incremental {
                        self.mean + self.c_mean
                    } else {
                        let n = self.count as f64;
                        self.slot.value / n + self.slot.correction / n
                    };
                    Some(FinishedVal::Float(v))
                } else {
                    None
                }
            }
            AggOp::Min | AggOp::Max => self
                .has_float
                .then_some(FinishedVal::Float(self.slot.value)),
            AggOp::Count => Some(FinishedVal::Float(self.count as f64)),
            AggOp::Group => Some(FinishedVal::Float(1.0)),
            AggOp::Stdvar | AggOp::Stddev => {
                if !self.has_float {
                    return None;
                }
                let res = if self.non_finite {
                    f64::NAN
                } else {
                    let var = ((self.aux + self.c_aux) / (self.count as f64)).max(0.0);
                    if op == AggOp::Stddev { var.sqrt() } else { var }
                };
                Some(FinishedVal::Float(res))
            }
            AggOp::Quantile => {
                if !self.has_float {
                    return None;
                }
                Some(FinishedVal::Float(calc_quantile(q_param, &mut self.vals)))
            }
            _ => None,
        }
    }
}

enum FinishedVal {
    Float(f64),
    Hist(crate::histogram::FloatHistogram),
}

/// Fast pure-float group state for `Sum` / `Avg` / `Min` / `Max` / `Count` / `Group`
/// enabling SIMD `zm_core::kernel::steps::accumulate` on dense float rows (`steps >= 64`)!
struct FastFloatGroup {
    key_idx: u32,
    slots: Vec<Slot>,
    counts: Vec<u32>,
    /// Single uniform count while every contributing series has been dense (zero `counts` overhead!).
    uniform: u32,
    /// True if any step had `|v| >= 1e290` or non-finite value -> use exact `StepAcc` fallback for safety.
    had_unsafe: bool,
    /// Fallback per-step `StepAcc` only allocated if `had_unsafe` becomes true!
    fallback: Vec<StepAcc>,
}

impl FastFloatGroup {
    fn new(key_idx: u32, steps: usize) -> Self {
        Self {
            key_idx,
            slots: vec![Slot::default(); steps],
            counts: Vec::new(),
            uniform: 0,
            had_unsafe: false,
            fallback: Vec::new(),
        }
    }

    fn promote_to_fallback(&mut self, op: AggOp) {
        if self.had_unsafe {
            return;
        }
        let steps = self.slots.len();
        let mut fb = Vec::with_capacity(steps);
        for s in 0..steps {
            let n = if self.counts.is_empty() {
                self.uniform
            } else {
                self.counts[s]
            };
            let mut acc = StepAcc::default();
            if n > 0 {
                acc.count = n;
                acc.has_float = true;
                acc.slot = self.slots[s];
                if op == AggOp::Avg {
                    acc.mean = self.slots[s].value;
                }
            }
            fb.push(acc);
        }
        self.fallback = fb;
        self.had_unsafe = true;
    }

    /// Fold a contiguous step slice `[start .. start + row.len()]`, dispatching directly to
    /// SIMD `zm_core::kernel::steps::accumulate` on both full rows AND contiguous suffixes/windows
    /// (`len >= 8`, e.g. 60-step 1h and 120-step 2h queries even when steps `0..2` are empty!).
    #[inline]
    fn fold_contiguous_slice(
        &mut self,
        op: AggOp,
        start: usize,
        row: &[f64],
        row_safe_finite: bool,
    ) {
        let len = row.len();
        if len == 0 {
            return;
        }
        let end = start + len;
        if self.had_unsafe || !row_safe_finite {
            if !self.had_unsafe {
                self.promote_to_fallback(op);
            }
            for (acc, &v) in self.fallback[start..end].iter_mut().zip(row) {
                acc.push_float(op, v);
            }
            return;
        }
        let steps = self.slots.len();
        if start == 0 && len == steps && self.counts.is_empty() {
            if self.uniform > 0 && matches!(op, AggOp::Sum | AggOp::Avg) && len >= 8 {
                self.uniform += 1;
                zm_core::kernel::steps::accumulate(&mut self.slots, row);
                return;
            }
            self.uniform += 1;
            let n = self.uniform;
            if n == 1 {
                for (sl, &v) in self.slots.iter_mut().zip(row) {
                    sl.value = v;
                }
            } else {
                match op {
                    AggOp::Sum | AggOp::Avg => {
                        for (sl, &v) in self.slots.iter_mut().zip(row) {
                            zm_core::kernel::steps::add(&mut sl.value, &mut sl.correction, v);
                        }
                    }
                    AggOp::Min => {
                        for (sl, &v) in self.slots.iter_mut().zip(row) {
                            if v < sl.value {
                                sl.value = v;
                            }
                        }
                    }
                    AggOp::Max => {
                        for (sl, &v) in self.slots.iter_mut().zip(row) {
                            if v > sl.value {
                                sl.value = v;
                            }
                        }
                    }
                    AggOp::Count | AggOp::Group => {}
                    _ => unreachable!(),
                }
            }
            return;
        }
        if self.counts.is_empty() {
            self.counts.resize(steps, self.uniform);
        }
        let cnt_slice = &mut self.counts[start..end];
        let slot_slice = &mut self.slots[start..end];
        if matches!(op, AggOp::Sum | AggOp::Avg) && len >= 8 && cnt_slice.iter().all(|&c| c > 0) {
            zm_core::kernel::steps::accumulate(slot_slice, row);
            for c in cnt_slice.iter_mut() {
                *c += 1;
            }
            return;
        }
        if matches!(op, AggOp::Count | AggOp::Group) {
            for c in cnt_slice.iter_mut() {
                *c += 1;
            }
            return;
        }
        for ((c, sl), &v) in cnt_slice.iter_mut().zip(slot_slice.iter_mut()).zip(row) {
            *c += 1;
            if *c == 1 {
                sl.value = v;
            } else {
                match op {
                    AggOp::Sum | AggOp::Avg => {
                        zm_core::kernel::steps::add(&mut sl.value, &mut sl.correction, v);
                    }
                    AggOp::Min if v < sl.value => sl.value = v,
                    AggOp::Max if v > sl.value => sl.value = v,
                    _ => {}
                }
            }
        }
    }

    #[inline]
    fn fold_sparse_step(&mut self, op: AggOp, step: usize, v: f64, safe_finite: bool) {
        if self.had_unsafe || !safe_finite {
            if !self.had_unsafe {
                self.promote_to_fallback(op);
            }
            self.fallback[step].push_float(op, v);
            return;
        }
        if self.counts.is_empty() {
            self.counts.resize(self.slots.len(), self.uniform);
        }
        self.counts[step] += 1;
        let n = self.counts[step];
        let sl = &mut self.slots[step];
        if n == 1 {
            sl.value = v;
        } else {
            match op {
                AggOp::Sum | AggOp::Avg => {
                    zm_core::kernel::steps::add(&mut sl.value, &mut sl.correction, v);
                }
                AggOp::Min if v < sl.value => sl.value = v,
                AggOp::Max if v > sl.value => sl.value = v,
                _ => {}
            }
        }
    }

    /// Merge another associative `FastFloatGroup` (ONLY for `Min`/`Max`/`Count`/`Group` in strict morsel order!).
    fn merge_associative(&mut self, op: AggOp, other: &Self) {
        if other.had_unsafe {
            self.promote_to_fallback(op);
            for (dst, src) in self.fallback.iter_mut().zip(&other.fallback) {
                if src.count == 0 {
                    continue;
                }
                match op {
                    AggOp::Count | AggOp::Group => {
                        dst.count += src.count;
                        dst.has_float |= src.has_float;
                    }
                    AggOp::Min => {
                        if src.has_float {
                            if !dst.has_float
                                || dst.slot.value.is_nan()
                                || src.slot.value < dst.slot.value
                            {
                                dst.slot.value = src.slot.value;
                            }
                            dst.has_float = true;
                            dst.count += src.count;
                        }
                    }
                    AggOp::Max => {
                        if src.has_float {
                            if !dst.has_float
                                || dst.slot.value.is_nan()
                                || src.slot.value > dst.slot.value
                            {
                                dst.slot.value = src.slot.value;
                            }
                            dst.has_float = true;
                            dst.count += src.count;
                        }
                    }
                    _ => unreachable!(),
                }
            }
            return;
        }
        let steps = self.slots.len();
        if self.had_unsafe {
            for s in 0..steps {
                let n = if other.counts.is_empty() {
                    other.uniform
                } else {
                    other.counts[s]
                };
                if n == 0 {
                    continue;
                }
                let dst = &mut self.fallback[s];
                let v = other.slots[s].value;
                match op {
                    AggOp::Count | AggOp::Group => {
                        dst.count += n;
                        dst.has_float = true;
                    }
                    AggOp::Min => {
                        if !dst.has_float || dst.slot.value.is_nan() || v < dst.slot.value {
                            dst.slot.value = v;
                        }
                        dst.has_float = true;
                        dst.count += n;
                    }
                    AggOp::Max => {
                        if !dst.has_float || dst.slot.value.is_nan() || v > dst.slot.value {
                            dst.slot.value = v;
                        }
                        dst.has_float = true;
                        dst.count += n;
                    }
                    _ => unreachable!(),
                }
            }
            return;
        }
        if self.counts.is_empty() && other.counts.is_empty() {
            if other.uniform == 0 {
                return;
            }
            let prev = self.uniform;
            self.uniform += other.uniform;
            if prev == 0 {
                self.slots.copy_from_slice(&other.slots);
            } else {
                match op {
                    AggOp::Min => {
                        for (a, b) in self.slots.iter_mut().zip(&other.slots) {
                            if b.value < a.value {
                                a.value = b.value;
                            }
                        }
                    }
                    AggOp::Max => {
                        for (a, b) in self.slots.iter_mut().zip(&other.slots) {
                            if b.value > a.value {
                                a.value = b.value;
                            }
                        }
                    }
                    AggOp::Count | AggOp::Group => {}
                    _ => unreachable!(),
                }
            }
            return;
        }
        if self.counts.is_empty() {
            self.counts.resize(steps, self.uniform);
        }
        for s in 0..steps {
            let bn = if other.counts.is_empty() {
                other.uniform
            } else {
                other.counts[s]
            };
            if bn == 0 {
                continue;
            }
            let an = self.counts[s];
            self.counts[s] = an + bn;
            if an == 0 {
                self.slots[s] = other.slots[s];
            } else {
                match op {
                    AggOp::Min if other.slots[s].value < self.slots[s].value => {
                        self.slots[s].value = other.slots[s].value;
                    }
                    AggOp::Max if other.slots[s].value > self.slots[s].value => {
                        self.slots[s].value = other.slots[s].value;
                    }
                    _ => {}
                }
            }
        }
    }

    fn finish_row(&mut self, op: AggOp) -> Vec<(u32, f64)> {
        let steps = self.slots.len();
        let mut out = Vec::with_capacity(steps.min(256));
        if self.had_unsafe {
            let mut dummy_annos = Annotations::default();
            for (s, acc) in self.fallback.iter_mut().enumerate() {
                if let Some(FinishedVal::Float(v)) = acc.finish(op, 0.0, 0, &mut dummy_annos) {
                    out.push((s as u32, v));
                }
            }
            return out;
        }
        for s in 0..steps {
            let n = if self.counts.is_empty() {
                self.uniform
            } else {
                self.counts[s]
            };
            if n == 0 {
                continue;
            }
            let sl = self.slots[s];
            let v = match op {
                AggOp::Sum => sl.value + sl.correction,
                AggOp::Avg => {
                    let nf = n as f64;
                    sl.value / nf + sl.correction / nf
                }
                AggOp::Count => n as f64,
                AggOp::Group => 1.0,
                AggOp::Min | AggOp::Max => sl.value,
                _ => unreachable!(),
            };
            out.push((s as u32, v));
        }
        out
    }
}

/// Entry for streaming `O(N log K)` bounded binary heap `TopK`/`BottomK`.
/// `BinaryHeap` pops the **worst** element (smallest for `topk`, largest for `bottomk`),
/// so the root is immediately compared against each incoming candidate in O(1)!
#[derive(Clone)]
struct HeapCandidate {
    val: f64,
    key_bytes: Vec<u8>,
    series_key: SeriesKey,
    descending: bool,
}

impl HeapCandidate {
    /// Returns `true` if `(val_a, key_a)` is strictly BETTER than `(val_b, key_b)` under `topk`/`bottomk`.
    #[inline]
    fn is_better_val(va: f64, vb: f64, descending: bool) -> Option<bool> {
        match (va.is_nan(), vb.is_nan()) {
            (true, true) => None, // tie -> compare canonical keys
            (true, false) => Some(false),
            (false, true) => Some(true),
            (false, false) => {
                let ord = if descending {
                    va.total_cmp(&vb)
                } else {
                    vb.total_cmp(&va)
                };
                match ord {
                    Ordering::Greater => Some(true),
                    Ordering::Less => Some(false),
                    Ordering::Equal => None, // tie -> compare canonical keys
                }
            }
        }
    }
}

impl PartialEq for HeapCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.val.to_bits() == other.val.to_bits() && self.key_bytes == other.key_bytes
    }
}
impl Eq for HeapCandidate {}

impl PartialOrd for HeapCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapCandidate {
    /// Max-heap root = **WORST** element among the top-K, so `other` worse than `self` => `self < other`.
    fn cmp(&self, other: &Self) -> Ordering {
        match Self::is_better_val(self.val, other.val, self.descending) {
            Some(true) => Ordering::Less,
            Some(false) => Ordering::Greater,
            None => compare_canonical_keys(&self.key_bytes, &other.key_bytes),
        }
    }
}

/// Push a candidate into a size-`k` bounded heap with lazy canonical-key resolution!
/// 99.9% of rejected candidates never even touch `resolve_key` (ZERO label lookups!).
#[inline]
fn push_bounded_topk(
    heap: &mut BinaryHeap<HeapCandidate>,
    k: usize,
    val: f64,
    series_key: SeriesKey,
    descending: bool,
    resolve_key: impl FnOnce() -> Vec<u8>,
) {
    if k == 0 {
        return;
    }
    if heap.len() < k {
        heap.push(HeapCandidate {
            val,
            key_bytes: resolve_key(),
            series_key,
            descending,
        });
        return;
    }
    let worst = heap.peek().unwrap();
    match HeapCandidate::is_better_val(val, worst.val, descending) {
        Some(false) => (), // O(1) float reject — ZERO key allocation!
        Some(true) => {
            heap.pop();
            heap.push(HeapCandidate {
                val,
                key_bytes: resolve_key(),
                series_key,
                descending,
            });
        }
        None => {
            let kb = resolve_key();
            if compare_canonical_keys(&kb, &worst.key_bytes) == Ordering::Less {
                heap.pop();
                heap.push(HeapCandidate {
                    val,
                    key_bytes: kb,
                    series_key,
                    descending,
                });
            }
        }
    }
}

/// Extract compact group key bytes for a slice of `SeriesId`s in ONE catalog batch read!
/// Uses compact integer `ValId` extraction for `by (...)` (encoding canonical bytes ONLY ONCE per distinct group!).
struct MorselGrouped {
    /// Local distinct group canonical keys in this morsel.
    group_arena: KeyArena,
    /// Per active series `local_si -> local_group_id`.
    series_group: Vec<u32>,
}

fn group_morsel_storage_ids(
    active_ids: &[u32],
    grouping: &[String],
    sorted_by: &[&str],
    without: bool,
    catalog: &dyn CatalogView,
) -> Result<MorselGrouped, EvalError> {
    let n = active_ids.len();
    if n == 0 {
        return Ok(MorselGrouped {
            group_arena: KeyArena::default(),
            series_group: Vec::new(),
        });
    }
    // Single global group (`sum(...)`, `avg(...)`, `count(...)`) -> ZERO catalog lock!
    if !without && sorted_by.is_empty() {
        let mut group_arena = KeyArena::with_capacity(1, 0);
        group_arena.push(&[]);
        return Ok(MorselGrouped {
            group_arena,
            series_group: vec![0u32; n],
        });
    }
    if !without {
        // `by (k1, k2, ...)`: extract ONLY the grouping columns as compact integer `ValId`s!
        let mut extracted = ExtractedLabels::default();
        catalog.extract_labels_batch(active_ids, sorted_by, &mut extracted);
        let ncols = sorted_by.len();
        let mut group_arena = KeyArena::with_capacity(32, 512);
        let mut series_group = Vec::with_capacity(n);
        let mut key_buf = Vec::with_capacity(64);

        if ncols == 1 {
            // Ultra-fast 1-label integer grouping (`sum by (service)`, `sum by (client_id)`, `max by (namespace)`):
            // Direct dense array lookup indexed by `ValId` — ZERO hashing per series!
            let max_vid = extracted.ids.iter().copied().max().unwrap_or(0) as usize;
            let mut vid_to_gid = vec![u32::MAX; max_vid + 1];
            let name_b = sorted_by[0].as_bytes();
            for row in 0..n {
                let vid = extracted.get(row, 0);
                let mut gid = vid_to_gid[vid as usize];
                if gid == u32::MAX {
                    key_buf.clear();
                    if vid != 0 {
                        push_canonical_entry(&mut key_buf, name_b, extracted.val_bytes(vid));
                    }
                    gid = group_arena.push(&key_buf);
                    vid_to_gid[vid as usize] = gid;
                }
                series_group.push(gid);
            }
            return Ok(MorselGrouped {
                group_arena,
                series_group,
            });
        }

        if ncols == 2 {
            // Ultra-fast 2-label integer grouping (`sum by (service, status)`, `sum by (le, region)`):
            // Packed `u64 = (v0 << 32) | v1` integer hash — ZERO canonical byte assembly per series!
            let mut map: HashMap<u64, u32> = HashMap::with_capacity(64);
            let n0 = sorted_by[0].as_bytes();
            let n1 = sorted_by[1].as_bytes();
            for row in 0..n {
                let v0 = extracted.get(row, 0);
                let v1 = extracted.get(row, 1);
                let packed = (u64::from(v0) << 32) | u64::from(v1);
                let gid = if let Some(&g) = map.get(&packed) {
                    g
                } else {
                    key_buf.clear();
                    if v0 != 0 {
                        push_canonical_entry(&mut key_buf, n0, extracted.val_bytes(v0));
                    }
                    if v1 != 0 {
                        push_canonical_entry(&mut key_buf, n1, extracted.val_bytes(v1));
                    }
                    let g = group_arena.push(&key_buf);
                    map.insert(packed, g);
                    g
                };
                series_group.push(gid);
            }
            return Ok(MorselGrouped {
                group_arena,
                series_group,
            });
        }

        // General K-label (`K >= 3`) integer tuple grouping!
        let hasher = foldhash::fast::RandomState::default();
        let mut table: HashTable<(u32, u32)> = HashTable::with_capacity(64);
        // `(representative_row, gid)`
        for row in 0..n {
            let tuple = extracted.row_slice(row);
            let h = hasher.hash_one(tuple);
            let gid = if let Some(&(_, g)) = table.find(h, |&(rep_row, _)| {
                extracted.row_slice(rep_row as usize) == tuple
            }) {
                g
            } else {
                key_buf.clear();
                for (col, &name) in sorted_by.iter().enumerate() {
                    let vid = tuple[col];
                    if vid != 0 {
                        push_canonical_entry(
                            &mut key_buf,
                            name.as_bytes(),
                            extracted.val_bytes(vid),
                        );
                    }
                }
                let g = group_arena.push(&key_buf);
                table.insert_unique(h, (row as u32, g), |&(rep_row, _)| {
                    hasher.hash_one(extracted.row_slice(rep_row as usize))
                });
                g
            };
            series_group.push(gid);
        }
        return Ok(MorselGrouped {
            group_arena,
            series_group,
        });
    }

    // `without (...)`: project canonical keys under ONE catalog lock, then deduplicate into local groups!
    let mut raw_arena = KeyArena::with_capacity(n, n.saturating_mul(48));
    catalog
        .project_batch(active_ids, grouping, true, false, true, &mut raw_arena)
        .map_err(|e| EvalError::Execution(e.to_string()))?;
    let hasher = foldhash::fast::RandomState::default();
    let mut group_arena = KeyArena::with_capacity(n.min(256), raw_arena.byte_len().min(32_768));
    let mut table: HashTable<u32> = HashTable::with_capacity(n.min(256));
    let mut series_group = Vec::with_capacity(n);
    for row in 0..n {
        let kb = raw_arena.get(row as u32);
        let h = hasher.hash_one(kb);
        let gid = if let Some(&g) = table.find(h, |&g| group_arena.get(g) == kb) {
            g
        } else {
            let g = group_arena.push(kb);
            table.insert_unique(h, g, |&idx| hasher.hash_one(group_arena.get(idx)));
            g
        };
        series_group.push(gid);
    }
    Ok(MorselGrouped {
        group_arena,
        series_group,
    })
}

/// Global group-key dictionary mapping canonical bytes -> global `group_id` (zero double-clone!).
struct GlobalGroupMap {
    arena: KeyArena,
    table: HashTable<usize>,
    hasher: foldhash::fast::RandomState,
}

impl GlobalGroupMap {
    fn new() -> Self {
        Self {
            arena: KeyArena::with_capacity(32, 1024),
            table: HashTable::with_capacity(32),
            hasher: foldhash::fast::RandomState::default(),
        }
    }

    #[inline]
    fn get_or_insert(&mut self, kb: &[u8]) -> (usize, bool) {
        let h = self.hasher.hash_one(kb);
        if let Some(&gi) = self.table.find(h, |&gi| self.arena.get(gi as u32) == kb) {
            return (gi, false);
        }
        let gi = self.arena.push(kb) as usize;
        let arena = &self.arena;
        let hasher = &self.hasher;
        self.table
            .insert_unique(h, gi, |&idx| hasher.hash_one(arena.get(idx as u32)));
        (gi, true)
    }
}

impl<'a> Evaluator<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval_batch_aggregate(
        &mut self,
        op: AggOp,
        inner: &Expr,
        param: Option<&Expr>,
        grouping: &[String],
        without: bool,
        agg_pos: usize,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        // Parse constant param (if any). Non-constant dynamic scalar params fall back to `eval_at`.
        let mut param_scalar = None;
        let mut param_str: Option<(&str, &[u8])> = None;
        let param_pos = param.map_or(agg_pos, Expr::pos);
        if let Some(p) = param {
            let mut ep = p;
            while let Expr::Paren(i, _) = ep {
                ep = i;
            }
            if let Some(v) = unwrap_const_scalar(ep) {
                param_scalar = Some(v);
            } else if let Expr::StringLiteral(s, raw, _) = ep {
                param_str = Some((s.as_str(), raw.as_slice()));
            } else {
                return Ok(None);
            }
        }

        // Quantile out-of-range warning BEFORE empty check (matches Prometheus 3.17.0).
        if op == AggOp::Quantile {
            let q = param_scalar.unwrap_or(f64::NAN);
            if q.is_nan() || !(0.0..=1.0).contains(&q) {
                self.annos.warn_at(
                    format!(
                        "PromQL warning: quantile value should be between 0 and 1, got {}",
                        format_go_g(q)
                    ),
                    param_pos,
                );
            }
        }

        // Validate topk/bottomk parameter BEFORE evaluating child (matches Prometheus 3.17.0).
        let topk_k = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            let p = param_scalar.unwrap_or(0.0);
            match validate_k_param(p).map_err(|e| EvalError::Execution(e.to_string()))? {
                Some(k) => k,
                None => return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid)))),
            }
        } else {
            0
        };

        // 1. Try Fused Super-Morsel Streaming over `MorselSource` when child is a direct `StepScan`!
        //    Avoids materializing 300k–800k+ input series (Q75–Q86, Q07–Q30, Q37–Q41, Q61–Q64)!
        if op != AggOp::CountValues
            && let Some(spec) = extract_scan_spec(inner, self.lookback_ms)?
            && !spec.is_absent_over_time
        {
            let (lo, hi, pinned_ts) = scan_time_bounds(self, &spec, grid);
            let sel = CompiledSelector::from_matchers(spec.vs.matchers.clone())
                .map_err(|e| EvalError::BadData(e.to_string()))?;
            if let Some(src_res) = self.db.open_morsel_source(&sel, lo, hi) {
                let source = src_res.map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                let can_fuse = !self.collect_stats
                    && !source.has_derived()
                    && (spec.op.keeps_name()
                        || (source.exact_single_metric_name().is_some()
                            && !source.catalog().catalog_has_metadata_labels()));
                if can_fuse {
                    let batch = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
                        self.eval_fused_morsel_topk(
                            &*source,
                            &spec,
                            op == AggOp::Topk,
                            topk_k,
                            grouping,
                            without,
                            agg_pos,
                            grid,
                            hi,
                            pinned_ts,
                        )?
                    } else {
                        self.eval_fused_morsel_agg(
                            &*source,
                            &spec,
                            op,
                            param_scalar.unwrap_or(f64::NAN),
                            grouping,
                            without,
                            inner.pos(),
                            grid,
                            hi,
                            pinned_ts,
                        )?
                    };
                    return Ok(Some(EvalBatchOut::Batch(batch)));
                }
            }
        }

        // 2. Composable `SeriesBatch -> SeriesBatch` aggregation (nested aggs, joins, label_replace, MemDb, etc.)!
        let Some(EvalBatchOut::Batch(child)) = self.eval_expr_batch(inner, grid)? else {
            return Ok(None);
        };
        if op == AggOp::CountValues {
            return self
                .eval_batch_count_values(child, param_str, grouping, without)
                .map(|b| Some(EvalBatchOut::Batch(b)));
        }
        if child.is_empty() {
            return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
        }
        if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            return self
                .eval_batch_topk(child, op == AggOp::Topk, topk_k, grouping, without, agg_pos)
                .map(|b| Some(EvalBatchOut::Batch(b)));
        }
        self.eval_batch_hash_agg(
            child,
            op,
            param_scalar.unwrap_or(f64::NAN),
            grouping,
            without,
            inner.pos(),
        )
        .map(|b| Some(EvalBatchOut::Batch(b)))
    }

    /// Fused Super-Morsel Streaming `HashAggregate` directly over `MorselSource`!
    /// Never materializes all input series simultaneously — bounded O(super_morsel + groups) RAM!
    #[allow(clippy::too_many_arguments)]
    fn eval_fused_morsel_agg(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        op: AggOp,
        q_param: f64,
        grouping: &[String],
        without: bool,
        expr_pos: usize,
        grid: StepGrid,
        hi: i64,
        pinned_ts: Option<i64>,
    ) -> Result<SeriesBatch, EvalError> {
        let total = source.total_series();
        self.series_touched += total;
        if total == 0 {
            self.db.record_columnar_scan(0, hi, true, false);
            return Ok(SeriesBatch::empty(grid));
        }

        let steps = grid.count;
        let req = build_morsel_req(self, spec, grid, pinned_ts);
        let (chunk_size, parallel) =
            morsel_schedule(total, steps, spec.op, self.db.active_concurrency());
        let catalog = source.catalog();

        let mut sorted_by: Vec<&str> = if without {
            Vec::new()
        } else {
            let mut v: Vec<&str> = grouping.iter().map(String::as_str).collect();
            v.sort_unstable();
            v.dedup();
            v
        };
        if !without {
            // Prometheus `by (...)` keeps `__name__` ONLY if the child kept `__name__`!
            if !spec.op.keeps_name() {
                sorted_by.retain(|&n| !matches!(n, "__name__" | "__type__" | "__unit__"));
            }
        }

        let fast_float_op = matches!(
            op,
            AggOp::Sum | AggOp::Avg | AggOp::Min | AggOp::Max | AggOp::Count | AggOp::Group
        );
        let associative_op = matches!(op, AggOp::Min | AggOp::Max | AggOp::Count | AggOp::Group);

        // Choose Super-Morsel size by live sample-slot budget (~32 MiB ceiling) so peak RAM
        // stays bounded even for 1M–10M series × 721 steps while maximizing batch parallelism!
        let slots_per_morsel = chunk_size.saturating_mul(steps).max(1);
        let morsels_per_super = if associative_op {
            // Associative ops fold INSIDE each Rayon worker thread -> zero raw morsel retention!
            64
        } else {
            (4_000_000 / slots_per_morsel).clamp(2, 32)
        };

        let all_ranges: Vec<std::ops::Range<usize>> = (0..total)
            .step_by(chunk_size)
            .map(|s| s..(s + chunk_size).min(total))
            .collect();

        let mut group_map = GlobalGroupMap::new();
        let mut fast_groups: Vec<FastFloatGroup> = Vec::new();
        let mut gen_groups: Vec<Vec<StepAcc>> = Vec::new();
        let mut use_general = !fast_float_op;

        let mut total_active = 0usize;
        let mut any_used_spans = false;
        let mut any_fell_back = false;
        let mut warned_counter = false;
        let base_samples = self.samples_used;

        // Associative fast path (`Min`, `Max`, `Count`, `Group`): fold INSIDE each Rayon morsel worker!
        if associative_op {
            struct LocalAssocOut {
                groups: Vec<FastFloatGroup>,
                key_arena: KeyArena,
                hist_morsel: Option<(MorselEval, MorselGrouped)>,
                active_count: usize,
                non_counter_names: Vec<String>,
                annos: Annotations,
                stats: crate::value::MorselStats,
            }

            let eval_assoc_morsel =
                |r: &std::ops::Range<usize>| -> Result<LocalAssocOut, EvalError> {
                    let morsel = source
                        .eval_window_morsel(r.clone(), &req)
                        .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                    let active_count = morsel.active_ids.len();
                    if active_count == 0 {
                        return Ok(LocalAssocOut {
                            groups: Vec::new(),
                            key_arena: KeyArena::default(),
                            hist_morsel: None,
                            active_count: 0,
                            non_counter_names: Vec::new(),
                            annos: morsel.annotations,
                            stats: morsel.stats,
                        });
                    }
                    let non_counter_names = if spec.op.is_counter_rate()
                        && morsel.stats.used_float_spans
                        && source.exact_single_metric_name().is_none()
                    {
                        catalog.collect_non_counter_names(&morsel.active_ids)
                    } else {
                        Vec::new()
                    };
                    let grouped = group_morsel_storage_ids(
                        &morsel.active_ids,
                        grouping,
                        &sorted_by,
                        without,
                        catalog,
                    )?;
                    if morsel.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
                        let stats = morsel.stats.clone();
                        return Ok(LocalAssocOut {
                            groups: Vec::new(),
                            key_arena: KeyArena::default(),
                            hist_morsel: Some((morsel, grouped)),
                            active_count,
                            non_counter_names,
                            annos: Annotations::default(),
                            stats,
                        });
                    }
                    let ng = grouped.group_arena.len();
                    let mut local_groups: Vec<FastFloatGroup> = (0..ng)
                        .map(|gi| FastFloatGroup::new(gi as u32, steps))
                        .collect();
                    let safe = morsel.all_safe_finite;
                    for (si, &lg) in grouped.series_group.iter().enumerate() {
                        let g = &mut local_groups[lg as usize];
                        if let Some((start, row)) = morsel.values.contiguous_row(si) {
                            g.fold_contiguous_slice(op, start, row, safe);
                        } else {
                            morsel.values.for_each_present(si, |sidx, v| {
                                g.fold_sparse_step(op, sidx as usize, v, safe);
                            });
                        }
                    }
                    Ok(LocalAssocOut {
                        groups: local_groups,
                        key_arena: grouped.group_arena,
                        hist_morsel: None,
                        active_count,
                        non_counter_names,
                        annos: morsel.annotations,
                        stats: morsel.stats,
                    })
                };

            for super_slice in all_ranges.chunks(morsels_per_super) {
                self.check()?;
                let outputs: Vec<LocalAssocOut> = if parallel {
                    super_slice
                        .par_iter()
                        .map(eval_assoc_morsel)
                        .collect::<Result<Vec<_>, _>>()?
                } else {
                    super_slice
                        .iter()
                        .map(eval_assoc_morsel)
                        .collect::<Result<Vec<_>, _>>()?
                };

                // Merge in strict ascending morsel order (0-ULP deterministic!).
                for item in outputs {
                    total_active += item.active_count;
                    any_used_spans |= item.stats.used_float_spans;
                    any_fell_back |= item.stats.fell_back;
                    self.total_queryable += item.stats.total_queryable;
                    self.samples_read += item.stats.samples_read;
                    self.peak_samples = self
                        .peak_samples
                        .max(base_samples.saturating_add(item.stats.max_win_samples));
                    self.annos.merge(item.annos);
                    if spec.op.is_counter_rate()
                        && item.stats.used_float_spans
                        && item.active_count > 0
                    {
                        if let Some(name) = source.exact_single_metric_name() {
                            if !warned_counter {
                                maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                                warned_counter = true;
                            }
                        } else {
                            for name in &item.non_counter_names {
                                maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                            }
                        }
                    }

                    if let Some((mut morsel, grouped)) = item.hist_morsel {
                        self.annos.merge(std::mem::take(&mut morsel.annotations));
                        if !use_general {
                            promote_fast_to_general(&mut fast_groups, &mut gen_groups, op);
                            use_general = true;
                        }
                        fold_morsel_general(
                            &morsel,
                            &grouped,
                            op,
                            steps,
                            expr_pos,
                            catalog,
                            &mut group_map,
                            &mut gen_groups,
                            &mut self.annos,
                        );
                    } else if !use_general {
                        for lg in &item.groups {
                            let kb = item.key_arena.get(lg.key_idx);
                            let (gi, is_new) = group_map.get_or_insert(kb);
                            if is_new {
                                fast_groups.push(FastFloatGroup::new(gi as u32, steps));
                            }
                            fast_groups[gi].merge_associative(op, lg);
                        }
                    } else {
                        for lg in &item.groups {
                            let kb = item.key_arena.get(lg.key_idx);
                            let (gi, is_new) = group_map.get_or_insert(kb);
                            if is_new {
                                gen_groups.push((0..steps).map(|_| StepAcc::default()).collect());
                            }
                            merge_fast_into_general(op, &mut gen_groups[gi], lg);
                        }
                    }
                }
            }
        } else {
            // Exact ordered Super-Morsel pipeline for `Sum`, `Avg`, `Stddev`, `Stdvar`, `Quantile`:
            // Phase 1 (Parallel Rayon): scan + window + integer group extraction per morsel.
            // Phase 2 (Parallel Group-Partitioned or Step-Tiled): fold morsels `0..M` in exact
            // ascending `SeriesId` order -> 100% BIT-EXACT 0-ULP!
            struct PreparedMorsel {
                morsel: MorselEval,
                grouped: MorselGrouped,
                non_counter_names: Vec<String>,
            }

            let prep_morsel = |r: &std::ops::Range<usize>| -> Result<PreparedMorsel, EvalError> {
                let morsel = source
                    .eval_window_morsel(r.clone(), &req)
                    .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                let non_counter_names = if spec.op.is_counter_rate()
                    && morsel.stats.used_float_spans
                    && !morsel.active_ids.is_empty()
                    && source.exact_single_metric_name().is_none()
                {
                    catalog.collect_non_counter_names(&morsel.active_ids)
                } else {
                    Vec::new()
                };
                let grouped = group_morsel_storage_ids(
                    &morsel.active_ids,
                    grouping,
                    &sorted_by,
                    without,
                    catalog,
                )?;
                Ok(PreparedMorsel {
                    morsel,
                    grouped,
                    non_counter_names,
                })
            };

            for super_slice in all_ranges.chunks(morsels_per_super) {
                self.check()?;
                let mut prepared: Vec<PreparedMorsel> = if parallel {
                    super_slice
                        .par_iter()
                        .map(prep_morsel)
                        .collect::<Result<Vec<_>, _>>()?
                } else {
                    super_slice
                        .iter()
                        .map(prep_morsel)
                        .collect::<Result<Vec<_>, _>>()?
                };

                // Register distinct group keys from this Super-Morsel into `group_map`
                // and collect `local_gid -> global_gid` mappings!
                let mut super_active = 0usize;
                let mut any_hist_in_super = false;
                let mut gid_maps: Vec<Vec<usize>> = Vec::with_capacity(prepared.len());

                for pm in &mut prepared {
                    let act = pm.morsel.active_ids.len();
                    total_active += act;
                    super_active += act;
                    any_used_spans |= pm.morsel.stats.used_float_spans;
                    any_fell_back |= pm.morsel.stats.fell_back;
                    self.total_queryable += pm.morsel.stats.total_queryable;
                    self.samples_read += pm.morsel.stats.samples_read;
                    self.peak_samples = self
                        .peak_samples
                        .max(base_samples.saturating_add(pm.morsel.stats.max_win_samples));
                    self.annos.merge(std::mem::take(&mut pm.morsel.annotations));
                    if spec.op.is_counter_rate() && pm.morsel.stats.used_float_spans && act > 0 {
                        if let Some(name) = source.exact_single_metric_name() {
                            if !warned_counter {
                                maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                                warned_counter = true;
                            }
                        } else {
                            for name in &pm.non_counter_names {
                                maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                            }
                        }
                    }
                    if pm.morsel.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
                        any_hist_in_super = true;
                    }
                    let ng_local = pm.grouped.group_arena.len();
                    let mut map = Vec::with_capacity(ng_local);
                    for lgi in 0..ng_local {
                        let kb = pm.grouped.group_arena.get(lgi as u32);
                        let (gi, is_new) = group_map.get_or_insert(kb);
                        if is_new {
                            if use_general {
                                gen_groups.push((0..steps).map(|_| StepAcc::default()).collect());
                            } else {
                                fast_groups.push(FastFloatGroup::new(gi as u32, steps));
                            }
                        }
                        map.push(gi);
                    }
                    gid_maps.push(map);
                }

                if super_active == 0 {
                    continue;
                }

                if any_hist_in_super && !use_general {
                    promote_fast_to_general(&mut fast_groups, &mut gen_groups, op);
                    use_general = true;
                }

                if !use_general {
                    // Pure-float `Sum` / `Avg` deterministic ordered fold!
                    let ng = fast_groups.len();
                    if parallel && ng >= 2 && super_active.saturating_mul(steps) >= 8_192 {
                        // Parallel group-partitioned fold: build per-group index lists across morsels
                        // in strict ascending `(morsel_idx, local_si)` order, then fold each group in parallel!
                        let mut by_group: Vec<Vec<(u32, u32)>> = vec![Vec::new(); ng];
                        for (mi, (pm, gmap)) in prepared.iter().zip(&gid_maps).enumerate() {
                            for (si, &lg) in pm.grouped.series_group.iter().enumerate() {
                                by_group[gmap[lg as usize]].push((mi as u32, si as u32));
                            }
                        }
                        fast_groups
                            .par_iter_mut()
                            .zip(by_group.par_iter())
                            .for_each(|(g, entries)| {
                                for &(mi, si) in entries {
                                    let morsel = &prepared[mi as usize].morsel;
                                    let safe = morsel.all_safe_finite;
                                    if let Some((start, row)) =
                                        morsel.values.contiguous_row(si as usize)
                                    {
                                        g.fold_contiguous_slice(op, start, row, safe);
                                    } else {
                                        morsel.values.for_each_present(si as usize, |sidx, v| {
                                            g.fold_sparse_step(op, sidx as usize, v, safe);
                                        });
                                    }
                                }
                            });
                    } else if parallel
                        && ng == 1
                        && steps >= 16
                        && super_active.saturating_mul(steps) >= 16_384
                        && prepared.iter().all(|pm| pm.morsel.all_safe_finite)
                        && !fast_groups[0].had_unsafe
                    {
                        // Single global group (`sum(rate(...))` over many steps): parallel step-tiled fold
                        // in strict ascending `SeriesId` order -> 100% BIT-EXACT 0-ULP!
                        let g = &mut fast_groups[0];
                        if g.counts.is_empty() {
                            g.counts.resize(steps, g.uniform);
                        }
                        let tile = (steps / 8).clamp(8, 64);
                        g.slots
                            .par_chunks_mut(tile)
                            .zip(g.counts.par_chunks_mut(tile))
                            .enumerate()
                            .for_each(|(ti, (sl_tile, cnt_tile))| {
                                let lo_s = ti * tile;
                                let hi_s = lo_s + sl_tile.len();
                                for pm in &prepared {
                                    let vals = &pm.morsel.values;
                                    let n = pm.morsel.active_ids.len();
                                    match vals {
                                        BatchValues::Dense {
                                            vals: flat,
                                            present,
                                            steps: s_cnt,
                                        } if present.is_empty() => {
                                            let all_nz = cnt_tile.iter().all(|&c| c > 0);
                                            if all_nz && sl_tile.len() >= 8 {
                                                for si in 0..n {
                                                    let base = si * *s_cnt;
                                                    zm_core::kernel::steps::accumulate(
                                                        sl_tile,
                                                        &flat[base + lo_s..base + hi_s],
                                                    );
                                                }
                                                for c in cnt_tile.iter_mut() {
                                                    *c += n as u32;
                                                }
                                            } else {
                                                for si in 0..n {
                                                    let base = si * *s_cnt;
                                                    let row = &flat[base + lo_s..base + hi_s];
                                                    for ((sl, c), &v) in sl_tile
                                                        .iter_mut()
                                                        .zip(cnt_tile.iter_mut())
                                                        .zip(row)
                                                    {
                                                        *c += 1;
                                                        if *c == 1 {
                                                            sl.value = v;
                                                        } else {
                                                            zm_core::kernel::steps::add(
                                                                &mut sl.value,
                                                                &mut sl.correction,
                                                                v,
                                                            );
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        _ => {
                                            for si in 0..n {
                                                vals.for_each_present(si, |sidx, v| {
                                                    let s = sidx as usize;
                                                    if s >= lo_s && s < hi_s {
                                                        let k = s - lo_s;
                                                        cnt_tile[k] += 1;
                                                        if cnt_tile[k] == 1 {
                                                            sl_tile[k].value = v;
                                                        } else {
                                                            zm_core::kernel::steps::add(
                                                                &mut sl_tile[k].value,
                                                                &mut sl_tile[k].correction,
                                                                v,
                                                            );
                                                        }
                                                    }
                                                });
                                            }
                                        }
                                    }
                                }
                            });
                    } else {
                        for (pm, gmap) in prepared.iter().zip(&gid_maps) {
                            let safe = pm.morsel.all_safe_finite;
                            for (si, &lg) in pm.grouped.series_group.iter().enumerate() {
                                let g = &mut fast_groups[gmap[lg as usize]];
                                if let Some((start, row)) = pm.morsel.values.contiguous_row(si) {
                                    g.fold_contiguous_slice(op, start, row, safe);
                                } else {
                                    pm.morsel.values.for_each_present(si, |sidx, v| {
                                        g.fold_sparse_step(op, sidx as usize, v, safe);
                                    });
                                }
                            }
                        }
                    }
                } else {
                    // General `StepAcc` path (`Stddev`, `Stdvar`, `Quantile`, or histograms present).
                    let ng = gen_groups.len();
                    if parallel && !any_hist_in_super && ng >= 4 && super_active >= 2048 {
                        let mut by_group: Vec<Vec<(u32, u32)>> = vec![Vec::new(); ng];
                        for (mi, (pm, gmap)) in prepared.iter().zip(&gid_maps).enumerate() {
                            for (si, &lg) in pm.grouped.series_group.iter().enumerate() {
                                by_group[gmap[lg as usize]].push((mi as u32, si as u32));
                            }
                        }
                        gen_groups.par_iter_mut().zip(by_group.par_iter()).for_each(
                            |(g_steps, entries)| {
                                for &(mi, si) in entries {
                                    prepared[mi as usize].morsel.values.for_each_present(
                                        si as usize,
                                        |sidx, v| {
                                            g_steps[sidx as usize].push_float(op, v);
                                        },
                                    );
                                }
                            },
                        );
                    } else {
                        for pm in &prepared {
                            fold_morsel_general(
                                &pm.morsel,
                                &pm.grouped,
                                op,
                                steps,
                                expr_pos,
                                catalog,
                                &mut group_map,
                                &mut gen_groups,
                                &mut self.annos,
                            );
                        }
                    }
                }
                // `prepared` drops here — freeing Super-Morsel raw buffers immediately!
            }
        }

        self.db.record_columnar_scan(
            total_active,
            hi,
            any_used_spans && !any_fell_back,
            any_fell_back,
        );

        // Finalize groups into compact `SeriesBatch` (ZERO `Labels` allocated!).
        if !use_general {
            let mut out_keys = Vec::with_capacity(fast_groups.len());
            let mut out_rows = Vec::with_capacity(fast_groups.len());
            for mut g in fast_groups {
                let row = g.finish_row(op);
                if !row.is_empty() {
                    out_keys.push(SeriesKey::Derived(g.key_idx));
                    out_rows.push(row);
                }
            }
            let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
            let out_pts = values.total_points();
            self.samples_used = base_samples.saturating_add(out_pts);
            self.peak_samples = self.peak_samples.max(self.samples_used);
            check_sample_limit(self.peak_samples)?;
            Ok(SeriesBatch {
                grid,
                keys: out_keys,
                arena: group_map.arena,
                values,
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: all_safe,
            })
        } else {
            self.finalize_general_groups(grid, op, q_param, expr_pos, group_map.arena, gen_groups)
        }
    }

    /// Fused Streaming `O(N log K)` `TopK`/`BottomK` directly over `MorselSource`!
    /// Keeps ONLY a size-`K` binary heap per `(group, step)` inside each Rayon worker,
    /// materializing canonical keys ONLY for the `<= K` winning series!
    #[allow(clippy::too_many_arguments)]
    fn eval_fused_morsel_topk(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        descending: bool,
        k: usize,
        grouping: &[String],
        without: bool,
        agg_pos: usize,
        grid: StepGrid,
        hi: i64,
        pinned_ts: Option<i64>,
    ) -> Result<SeriesBatch, EvalError> {
        let total = source.total_series();
        self.series_touched += total;
        if total == 0 {
            self.db.record_columnar_scan(0, hi, true, false);
            return Ok(SeriesBatch::empty(grid));
        }

        let steps = grid.count;
        let req = build_morsel_req(self, spec, grid, pinned_ts);
        let (chunk_size, parallel) =
            morsel_schedule(total, steps, spec.op, self.db.active_concurrency());
        let catalog = source.catalog();
        let drop_name = !spec.op.keeps_name();

        let sorted_by: Vec<&str> = if without {
            Vec::new()
        } else {
            let mut v: Vec<&str> = grouping.iter().map(String::as_str).collect();
            v.sort_unstable();
            v.dedup();
            if drop_name {
                v.retain(|&n| !matches!(n, "__name__" | "__type__" | "__unit__"));
            }
            v
        };

        let all_ranges: Vec<std::ops::Range<usize>> = (0..total)
            .step_by(chunk_size)
            .map(|s| s..(s + chunk_size).min(total))
            .collect();

        struct LocalTopK {
            key_arena: KeyArena,
            /// `group_idx -> per-step bounded size-K heap`
            heaps: Vec<Vec<BinaryHeap<HeapCandidate>>>,
            active_count: usize,
            non_counter_names: Vec<String>,
            annos: Annotations,
            stats: crate::value::MorselStats,
        }

        let eval_morsel_topk = |r: &std::ops::Range<usize>| -> Result<LocalTopK, EvalError> {
            let morsel = source
                .eval_window_morsel(r.clone(), &req)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let active_count = morsel.active_ids.len();
            let mut annos = morsel.annotations;
            if active_count == 0 {
                return Ok(LocalTopK {
                    key_arena: KeyArena::default(),
                    heaps: Vec::new(),
                    active_count: 0,
                    non_counter_names: Vec::new(),
                    annos,
                    stats: morsel.stats,
                });
            }
            if morsel.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
                annos.info_at(
                    format!(
                        "PromQL info: ignored histogram in {} aggregation",
                        if descending { "topk" } else { "bottomk" }
                    ),
                    agg_pos,
                );
            }
            let non_counter_names = if spec.op.is_counter_rate()
                && morsel.stats.used_float_spans
                && source.exact_single_metric_name().is_none()
            {
                catalog.collect_non_counter_names(&morsel.active_ids)
            } else {
                Vec::new()
            };
            let grouped = group_morsel_storage_ids(
                &morsel.active_ids,
                grouping,
                &sorted_by,
                without,
                catalog,
            )?;
            let ng = grouped.group_arena.len();
            let mut heaps: Vec<Vec<BinaryHeap<HeapCandidate>>> = (0..ng)
                .map(|_| {
                    (0..steps)
                        .map(|_| BinaryHeap::with_capacity(k.min(64) + 1))
                        .collect()
                })
                .collect();
            let mut key_scratch = Vec::with_capacity(128);
            for (si, (&id, &lg)) in morsel
                .active_ids
                .iter()
                .zip(&grouped.series_group)
                .enumerate()
            {
                let sk = SeriesKey::Storage { id, drop_name };
                let g_heaps = &mut heaps[lg as usize];
                morsel.values.for_each_present(si, |sidx, v| {
                    push_bounded_topk(&mut g_heaps[sidx as usize], k, v, sk, descending, || {
                        key_scratch.clear();
                        catalog.canonical_key(id, drop_name, &mut key_scratch);
                        key_scratch.clone()
                    });
                });
            }
            Ok(LocalTopK {
                key_arena: grouped.group_arena,
                heaps,
                active_count,
                non_counter_names,
                annos,
                stats: morsel.stats,
            })
        };

        let locals: Vec<LocalTopK> = if parallel {
            all_ranges
                .par_iter()
                .map(eval_morsel_topk)
                .collect::<Result<Vec<_>, _>>()?
        } else {
            all_ranges
                .iter()
                .map(eval_morsel_topk)
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut group_map = GlobalGroupMap::new();
        let mut global_heaps: Vec<Vec<BinaryHeap<HeapCandidate>>> = Vec::new();
        let mut total_active = 0usize;
        let mut any_used_spans = false;
        let mut any_fell_back = false;
        let mut warned_counter = false;
        let base_samples = self.samples_used;

        for item in locals {
            total_active += item.active_count;
            any_used_spans |= item.stats.used_float_spans;
            any_fell_back |= item.stats.fell_back;
            self.total_queryable += item.stats.total_queryable;
            self.samples_read += item.stats.samples_read;
            self.peak_samples = self
                .peak_samples
                .max(base_samples.saturating_add(item.stats.max_win_samples));
            self.annos.merge(item.annos);
            if spec.op.is_counter_rate() && item.stats.used_float_spans && item.active_count > 0 {
                if let Some(name) = source.exact_single_metric_name() {
                    if !warned_counter {
                        maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                        warned_counter = true;
                    }
                } else {
                    for name in &item.non_counter_names {
                        maybe_warn_not_counter_name(name, spec.arg_pos, &mut self.annos);
                    }
                }
            }
            for (lgi, mut g_heaps) in item.heaps.into_iter().enumerate() {
                let kb = item.key_arena.get(lgi as u32);
                let (gi, is_new) = group_map.get_or_insert(kb);
                if is_new {
                    global_heaps.push(g_heaps);
                } else {
                    let dst_g = &mut global_heaps[gi];
                    for (step, src_h) in g_heaps.drain(..).enumerate() {
                        let dst_h = &mut dst_g[step];
                        for cand in src_h {
                            let val = cand.val;
                            let sk = cand.series_key;
                            let kb_owned = cand.key_bytes;
                            push_bounded_topk(dst_h, k, val, sk, descending, || kb_owned);
                        }
                    }
                }
            }
        }

        self.db.record_columnar_scan(
            total_active,
            hi,
            any_used_spans && !any_fell_back,
            any_fell_back,
        );

        self.finalize_topk_heaps(grid, descending, global_heaps)
    }

    /// Composable `SeriesBatch -> SeriesBatch` `HashAggregate` (nested aggs, post-join, `MemDb`, etc.)!
    fn eval_batch_hash_agg(
        &mut self,
        child: SeriesBatch,
        op: AggOp,
        q_param: f64,
        grouping: &[String],
        without: bool,
        expr_pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = child.grid;
        let steps = grid.count;
        let catalog = self.db.catalog_view();
        let n = child.len();

        // Group every series in `child` into `group_map` using compact keys (ZERO `Labels` allocs!).
        let mut group_map = GlobalGroupMap::new();
        let mut series_group = vec![0usize; n];

        if !without && grouping.is_empty() {
            let (gi, _) = group_map.get_or_insert(&[]);
            series_group.fill(gi);
        } else {
            let mut sorted_by: Vec<&str> = grouping.iter().map(String::as_str).collect();
            sorted_by.sort_unstable();
            sorted_by.dedup();

            // Collect Storage keys so we lock catalog ONCE.
            let mut st_keep_pos = Vec::new();
            let mut st_keep_ids = Vec::new();
            let mut st_drop_pos = Vec::new();
            let mut st_drop_ids = Vec::new();
            let mut buf = Vec::with_capacity(128);

            for (si, &sk) in child.keys.iter().enumerate() {
                match sk {
                    SeriesKey::Derived(idx) => {
                        buf.clear();
                        canonical_project(
                            child.arena.get(idx),
                            grouping,
                            without,
                            without,
                            &mut buf,
                        );
                        series_group[si] = group_map.get_or_insert(&buf).0;
                    }
                    SeriesKey::Storage { id, drop_name } => {
                        if drop_name {
                            st_drop_pos.push(si);
                            st_drop_ids.push(id);
                        } else {
                            st_keep_pos.push(si);
                            st_keep_ids.push(id);
                        }
                    }
                }
            }
            if let Some(cat) = catalog {
                for (ids, positions, drop_name) in [
                    (&st_keep_ids, &st_keep_pos, false),
                    (&st_drop_ids, &st_drop_pos, true),
                ] {
                    if ids.is_empty() {
                        continue;
                    }
                    let mut by_cols = sorted_by.clone();
                    if !without && drop_name {
                        by_cols.retain(|&nm| !matches!(nm, "__name__" | "__type__" | "__unit__"));
                    }
                    let grouped = group_morsel_storage_ids(ids, grouping, &by_cols, without, cat)?;
                    let local_to_global: Vec<usize> = (0..grouped.group_arena.len())
                        .map(|lgi| {
                            group_map
                                .get_or_insert(grouped.group_arena.get(lgi as u32))
                                .0
                        })
                        .collect();
                    for (&si, &lg) in positions.iter().zip(&grouped.series_group) {
                        series_group[si] = local_to_global[lg as usize];
                    }
                }
            }
        }

        let ng = group_map.arena.len();
        let fast_float_op = child.is_pure_float()
            && matches!(
                op,
                AggOp::Sum | AggOp::Avg | AggOp::Min | AggOp::Max | AggOp::Count | AggOp::Group
            );

        if fast_float_op {
            let mut fast_groups: Vec<FastFloatGroup> = (0..ng)
                .map(|gi| FastFloatGroup::new(gi as u32, steps))
                .collect();
            let safe = child.all_safe_finite;
            let use_par = ng >= 2 && n.saturating_mul(steps) >= 8_192;
            if use_par {
                let mut by_group: Vec<Vec<usize>> = vec![Vec::new(); ng];
                for (si, &gi) in series_group.iter().enumerate() {
                    by_group[gi].push(si);
                }
                fast_groups
                    .par_iter_mut()
                    .zip(by_group.par_iter())
                    .for_each(|(g, members)| {
                        for &si in members {
                            if let Some((start, row)) = child.values.contiguous_row(si) {
                                g.fold_contiguous_slice(op, start, row, safe);
                            } else {
                                child.values.for_each_present(si, |sidx, v| {
                                    g.fold_sparse_step(op, sidx as usize, v, safe);
                                });
                            }
                        }
                    });
            } else {
                for (si, &gi) in series_group.iter().enumerate() {
                    let g = &mut fast_groups[gi];
                    if let Some((start, row)) = child.values.contiguous_row(si) {
                        g.fold_contiguous_slice(op, start, row, safe);
                    } else {
                        child.values.for_each_present(si, |sidx, v| {
                            g.fold_sparse_step(op, sidx as usize, v, safe);
                        });
                    }
                }
            }
            let mut out_keys = Vec::with_capacity(fast_groups.len());
            let mut out_rows = Vec::with_capacity(fast_groups.len());
            for mut g in fast_groups {
                let row = g.finish_row(op);
                if !row.is_empty() {
                    out_keys.push(SeriesKey::Derived(g.key_idx));
                    out_rows.push(row);
                }
            }
            let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
            let out_pts = values.total_points();
            self.peak_samples = self
                .peak_samples
                .max(self.samples_used.saturating_add(out_pts));
            check_sample_limit(self.peak_samples)?;
            self.samples_used = out_pts;
            return Ok(SeriesBatch {
                grid,
                keys: out_keys,
                arena: group_map.arena,
                values,
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: all_safe,
            });
        }

        // General `StepAcc` path (Stddev, Stdvar, Quantile, or Native Histograms).
        let mut gen_groups: Vec<Vec<StepAcc>> = (0..ng)
            .map(|_| (0..steps).map(|_| StepAcc::default()).collect())
            .collect();
        for (si, &gi) in series_group.iter().enumerate() {
            let g_steps = &mut gen_groups[gi];
            child.values.for_each_present(si, |sidx, v| {
                g_steps[sidx as usize].push_float(op, v);
            });
        }
        if let Some(ov) = &child.histograms {
            let mut key_buf = Vec::new();
            for (si, hpts) in ov {
                let gi = series_group[*si];
                let mname =
                    canonical_label(child.key_bytes(*si, catalog, &mut key_buf), "__name__")
                        .to_owned();
                let g_steps = &mut gen_groups[gi];
                for &(sidx, ref hp) in hpts {
                    g_steps[sidx as usize].push_hist(
                        op,
                        &hp.hist,
                        &mname,
                        expr_pos,
                        &mut self.annos,
                    );
                }
            }
        }
        self.finalize_general_groups(grid, op, q_param, expr_pos, group_map.arena, gen_groups)
    }

    /// Composable `O(N log K)` bounded binary heap `TopK`/`BottomK` over `SeriesBatch`!
    fn eval_batch_topk(
        &mut self,
        child: SeriesBatch,
        descending: bool,
        k: usize,
        grouping: &[String],
        without: bool,
        agg_pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = child.grid;
        let steps = grid.count;
        let catalog = self.db.catalog_view();
        if child.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
            self.annos.info_at(
                format!(
                    "PromQL info: ignored histogram in {} aggregation",
                    if descending { "topk" } else { "bottomk" }
                ),
                agg_pos,
            );
        }

        let n = child.len();
        let mut group_map = GlobalGroupMap::new();
        let mut series_group = vec![0usize; n];
        if !without && grouping.is_empty() {
            let (gi, _) = group_map.get_or_insert(&[]);
            series_group.fill(gi);
        } else {
            let (resolved, key_map) = child.resolve_all_canonical_keys(catalog);
            let mut buf = Vec::with_capacity(128);
            for si in 0..n {
                buf.clear();
                canonical_project(
                    resolved.get(key_map[si]),
                    grouping,
                    without,
                    without,
                    &mut buf,
                );
                series_group[si] = group_map.get_or_insert(&buf).0;
            }
        }

        let ng = group_map.arena.len();
        let mut heaps: Vec<Vec<BinaryHeap<HeapCandidate>>> = (0..ng)
            .map(|_| {
                (0..steps)
                    .map(|_| BinaryHeap::with_capacity(k.min(64) + 1))
                    .collect()
            })
            .collect();
        let mut key_scratch = Vec::with_capacity(128);

        for (si, &gi) in series_group.iter().enumerate() {
            let sk = child.keys[si];
            let g_heaps = &mut heaps[gi];
            child.values.for_each_present(si, |sidx, v| {
                push_bounded_topk(&mut g_heaps[sidx as usize], k, v, sk, descending, || {
                    child.key_bytes(si, catalog, &mut key_scratch).to_vec()
                });
            });
        }

        self.finalize_topk_heaps(grid, descending, heaps)
    }

    fn finalize_topk_heaps(
        &mut self,
        grid: StepGrid,
        descending: bool,
        heaps: Vec<Vec<BinaryHeap<HeapCandidate>>>,
    ) -> Result<SeriesBatch, EvalError> {
        let steps = grid.count;
        if steps == 1 {
            // Instant query: preserve exact Prometheus topk/bottomk descending/ascending sort order!
            let mut out_arena = KeyArena::with_capacity(64, 4096);
            let mut out_keys = Vec::new();
            let mut out_vals = Vec::new();
            let mut all_safe = true;
            for mut g_heaps in heaps {
                let mut winners: Vec<HeapCandidate> = g_heaps.pop().unwrap().into_vec();
                // Sort best-to-worst (reverse of max-heap worst-at-root order).
                winners.sort_by(|a, b| {
                    match HeapCandidate::is_better_val(a.val, b.val, descending) {
                        Some(true) => Ordering::Less,
                        Some(false) => Ordering::Greater,
                        None => compare_canonical_keys(&a.key_bytes, &b.key_bytes),
                    }
                });
                for w in winners {
                    let kidx = out_arena.push(&w.key_bytes);
                    out_keys.push(SeriesKey::Derived(kidx));
                    if !w.val.is_finite() || w.val.abs() >= 1e290 {
                        all_safe = false;
                    }
                    out_vals.push(w.val);
                }
            }
            let out_pts = out_vals.len();
            self.peak_samples = self
                .peak_samples
                .max(self.samples_used.saturating_add(out_pts));
            check_sample_limit(self.peak_samples)?;
            self.samples_used = out_pts;
            return Ok(SeriesBatch {
                grid,
                keys: out_keys,
                arena: out_arena,
                values: BatchValues::Dense {
                    vals: out_vals,
                    present: Vec::new(),
                    steps: 1,
                },
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: all_safe,
            });
        }

        // Range query: collect winning series across steps keyed by canonical bytes!
        let mut out_map = GlobalGroupMap::new();
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::new();
        for g_heaps in heaps {
            for (step, heap) in g_heaps.into_iter().enumerate() {
                for w in heap {
                    let (si, is_new) = out_map.get_or_insert(&w.key_bytes);
                    if is_new {
                        out_rows.push(Vec::with_capacity(steps.min(64)));
                    }
                    out_rows[si].push((step as u32, w.val));
                }
            }
        }
        for row in &mut out_rows {
            row.sort_unstable_by_key(|&(s, _)| s);
        }
        let out_keys: Vec<SeriesKey> = (0..out_rows.len())
            .map(|i| SeriesKey::Derived(i as u32))
            .collect();
        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let out_pts = values.total_points();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_map.arena,
            values,
            histograms: None,
            keys_guaranteed_unique: true,
            all_safe_finite: all_safe,
        })
    }

    fn eval_batch_count_values(
        &mut self,
        child: SeriesBatch,
        param_str: Option<(&str, &[u8])>,
        grouping: &[String],
        without: bool,
    ) -> Result<SeriesBatch, EvalError> {
        let (lbl_name, lbl_raw) = param_str.unwrap_or(("", b""));
        if lbl_name.is_empty() || std::str::from_utf8(lbl_raw).is_err() {
            return Err(EvalError::Execution(format!(
                "invalid label name {}",
                go_quote_bytes(lbl_raw)
            )));
        }
        let grid = child.grid;
        let steps = grid.count;
        if child.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }
        let catalog = self.db.catalog_view();
        let (resolved, key_map) = child.resolve_all_canonical_keys(catalog);

        let mut keep_by: Vec<String> = Vec::new();
        if !without {
            keep_by.reserve(grouping.len() + 1);
            keep_by.extend_from_slice(grouping);
            if !keep_by.iter().any(|g| g == lbl_name) {
                keep_by.push(lbl_name.to_owned());
            }
        }

        let mut out_map = GlobalGroupMap::new();
        let mut counts: Vec<Vec<u32>> = Vec::new();
        let mut tmp_set = Vec::with_capacity(128);
        let mut tmp_proj = Vec::with_capacity(128);

        for (si, &kidx) in key_map.iter().enumerate().take(child.len()) {
            let kb = resolved.get(kidx);
            child.values.for_each_present(si, |sidx, v| {
                let formatted = format_float_fixed_go(v);
                tmp_set.clear();
                canonical_set_label(kb, lbl_name, &formatted, &mut tmp_set);
                tmp_proj.clear();
                if without {
                    canonical_project(&tmp_set, grouping, true, true, &mut tmp_proj);
                } else {
                    canonical_project(&tmp_set, &keep_by, false, false, &mut tmp_proj);
                }
                let (gi, is_new) = out_map.get_or_insert(&tmp_proj);
                if is_new {
                    counts.push(vec![0u32; steps]);
                }
                counts[gi][sidx as usize] += 1;
            });
        }
        if let Some(ov) = &child.histograms {
            for (si, hpts) in ov {
                let kb = resolved.get(key_map[*si]);
                for &(sidx, ref hp) in hpts {
                    let formatted = hp.hist.prometheus_string();
                    tmp_set.clear();
                    canonical_set_label(kb, lbl_name, &formatted, &mut tmp_set);
                    tmp_proj.clear();
                    if without {
                        canonical_project(&tmp_set, grouping, true, true, &mut tmp_proj);
                    } else {
                        canonical_project(&tmp_set, &keep_by, false, false, &mut tmp_proj);
                    }
                    let (gi, is_new) = out_map.get_or_insert(&tmp_proj);
                    if is_new {
                        counts.push(vec![0u32; steps]);
                    }
                    counts[gi][sidx as usize] += 1;
                }
            }
        }

        let mut out_keys = Vec::with_capacity(counts.len());
        let mut out_rows = Vec::with_capacity(counts.len());
        for (gi, row_cnts) in counts.into_iter().enumerate() {
            let mut row = Vec::new();
            for (s, c) in row_cnts.into_iter().enumerate() {
                if c > 0 {
                    row.push((s as u32, c as f64));
                }
            }
            if !row.is_empty() {
                out_keys.push(SeriesKey::Derived(gi as u32));
                out_rows.push(row);
            }
        }
        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let out_pts = values.total_points();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_map.arena,
            values,
            histograms: None,
            keys_guaranteed_unique: true,
            all_safe_finite: all_safe,
        })
    }

    fn finalize_general_groups(
        &mut self,
        grid: StepGrid,
        op: AggOp,
        q_param: f64,
        expr_pos: usize,
        arena: KeyArena,
        mut gen_groups: Vec<Vec<StepAcc>>,
    ) -> Result<SeriesBatch, EvalError> {
        let steps = grid.count;
        let mut out_keys = Vec::with_capacity(gen_groups.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(gen_groups.len());
        let mut out_hists: HistOverlay = Vec::new();

        for (gi, g_steps) in gen_groups.iter_mut().enumerate() {
            let mut f_row = Vec::new();
            let mut h_row = Vec::new();
            for (s, acc) in g_steps.iter_mut().enumerate() {
                if let Some(res) = acc.finish(op, q_param, expr_pos, &mut self.annos) {
                    match res {
                        FinishedVal::Float(v) => f_row.push((s as u32, v)),
                        FinishedVal::Hist(h) => h_row.push((
                            s as u32,
                            HPoint {
                                ts: grid.ts(s),
                                hist: h,
                                st: 0,
                                reset_from_prior: false,
                            },
                        )),
                    }
                }
            }
            if !f_row.is_empty() || !h_row.is_empty() {
                let out_si = out_keys.len();
                out_keys.push(SeriesKey::Derived(gi as u32));
                out_rows.push(f_row);
                if !h_row.is_empty() {
                    out_hists.push((out_si, h_row));
                }
            }
        }
        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let out = SeriesBatch {
            grid,
            keys: out_keys,
            arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: true,
            all_safe_finite: all_safe,
        };
        let out_pts = out.sample_count();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(out)
    }
}

fn promote_fast_to_general(
    fast_groups: &mut Vec<FastFloatGroup>,
    gen_groups: &mut Vec<Vec<StepAcc>>,
    op: AggOp,
) {
    gen_groups.clear();
    gen_groups.reserve(fast_groups.len());
    for g in fast_groups.drain(..) {
        let mut g_mut = g;
        g_mut.promote_to_fallback(op);
        gen_groups.push(g_mut.fallback);
    }
}

fn merge_fast_into_general(op: AggOp, dst: &mut [StepAcc], src: &FastFloatGroup) {
    if src.had_unsafe {
        for (d, s) in dst.iter_mut().zip(&src.fallback) {
            if s.count == 0 {
                continue;
            }
            match op {
                AggOp::Count | AggOp::Group => {
                    d.count += s.count;
                    d.has_float |= s.has_float;
                }
                AggOp::Min if s.has_float => {
                    if !d.has_float || d.slot.value.is_nan() || s.slot.value < d.slot.value {
                        d.slot.value = s.slot.value;
                    }
                    d.has_float = true;
                    d.count += s.count;
                }
                AggOp::Max if s.has_float => {
                    if !d.has_float || d.slot.value.is_nan() || s.slot.value > d.slot.value {
                        d.slot.value = s.slot.value;
                    }
                    d.has_float = true;
                    d.count += s.count;
                }
                _ => {}
            }
        }
        return;
    }
    for (step, d) in dst.iter_mut().enumerate() {
        let n = if src.counts.is_empty() {
            src.uniform
        } else {
            src.counts[step]
        };
        if n == 0 {
            continue;
        }
        let v = src.slots[step].value;
        match op {
            AggOp::Count | AggOp::Group => {
                d.count += n;
                d.has_float = true;
            }
            AggOp::Min => {
                if !d.has_float || d.slot.value.is_nan() || v < d.slot.value {
                    d.slot.value = v;
                }
                d.has_float = true;
                d.count += n;
            }
            AggOp::Max => {
                if !d.has_float || d.slot.value.is_nan() || v > d.slot.value {
                    d.slot.value = v;
                }
                d.has_float = true;
                d.count += n;
            }
            _ => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn fold_morsel_general(
    morsel: &MorselEval,
    grouped: &MorselGrouped,
    op: AggOp,
    steps: usize,
    expr_pos: usize,
    catalog: &dyn CatalogView,
    group_map: &mut GlobalGroupMap,
    gen_groups: &mut Vec<Vec<StepAcc>>,
    annos: &mut Annotations,
) {
    let ng_local = grouped.group_arena.len();
    let mut gmap = Vec::with_capacity(ng_local);
    for lgi in 0..ng_local {
        let kb = grouped.group_arena.get(lgi as u32);
        let (gi, is_new) = group_map.get_or_insert(kb);
        if is_new {
            gen_groups.push((0..steps).map(|_| StepAcc::default()).collect());
        }
        gmap.push(gi);
    }
    for (si, &lg) in grouped.series_group.iter().enumerate() {
        let g_steps = &mut gen_groups[gmap[lg as usize]];
        morsel.values.for_each_present(si, |sidx, v| {
            g_steps[sidx as usize].push_float(op, v);
        });
    }
    if let Some(ov) = &morsel.histograms {
        for (si, hpts) in ov {
            let lg = grouped.series_group[*si];
            let gi = gmap[lg as usize];
            let id = morsel.active_ids[*si];
            let mname = catalog.label_of(id, "__name__");
            let g_steps = &mut gen_groups[gi];
            for &(sidx, ref hp) in hpts {
                g_steps[sidx as usize].push_hist(op, &hp.hist, &mname, expr_pos, annos);
            }
        }
    }
}

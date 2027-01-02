//! Unified streaming morsel & batch `HashAggregate`, `O(N log K)` `TopK`/`BottomK`, and `count_values`.
use super::{
    EvalError, Evaluator,
    batch::{
        EvalBatchOut, KeyInterner, RowAcc, SeriesBatch, check_sample_limit, group_storage_ids,
        hist_overlay_samples, sorted_by_cols, warn_quantile_source,
    },
    map_select_error,
    scan::{
        ScanSpec, build_morsel_req, extract_scan_spec, morsel_schedule, warn_morsel_non_counters,
    },
    unwrap_parens,
};
use crate::{
    aggregators::{AvgAcc, WelfordAcc, calc_quantile, kahan_add, validate_k_param},
    ast::{AggOp, Expr},
    format::{compare_canonical_keys, push_float_fixed_go},
    histogram::{FloatHistogram, HistAccumulator},
    matcher::CompiledSelector,
    value::{
        Annotations, BatchValues, HPoint, HistOverlay, KeyArena, MorselEval, MorselSource,
        NORMAL_NAN_BITS, ScalarSource, SeriesKey, StepGrid, canonical_label, canonical_set_label,
        cmp_prom_float, go_quote_bytes,
    },
};
use hashbrown::HashMap;
use rayon::prelude::*;
use std::cmp::Ordering;
use zm_core::kernel::{promql::WelfordSlot, steps::Slot};

const WAVE_MEM_CAP_BYTES: usize = 64 << 20;
const WAVE_BYTES_PER_POINT: usize = 12;
const WAVE_MIN_PARALLEL_CHUNK: usize = 512;

struct ScopedMorsel<'a> {
    source: &'a dyn MorselSource,
    eval: Option<MorselEval>,
}
impl<'a> ScopedMorsel<'a> {
    fn new(source: &'a dyn MorselSource, eval: MorselEval) -> Self {
        Self {
            source,
            eval: Some(eval),
        }
    }
    #[inline]
    fn get(&self) -> &MorselEval {
        self.eval.as_ref().unwrap()
    }
    #[inline]
    fn get_mut(&mut self) -> &mut MorselEval {
        self.eval.as_mut().unwrap()
    }
}
impl Drop for ScopedMorsel<'_> {
    fn drop(&mut self) {
        if let Some(eval) = self.eval.take() {
            let bytes = eval.charged_bytes;
            drop(eval);
            self.source.release_morsel_bytes(bytes);
        }
    }
}

/// Compute `(chunk_size, per_super)` for fused morsel aggregation:
/// - Derives a safe wave point budget from `query_memory_bytes / 4` (capped at 64 MiB).
/// - When `parallel`, ensures `per_super >= threads` by smoothly shrinking `chunk_size`
///   (down to `WAVE_MIN_PARALLEL_CHUNK = 512`) if `threads * base_chunk * steps` exceeds
///   the wave point budget, while capping each wave at `threads` morsels so wave working-set
///   memory stays bounded and releases promptly between waves.
/// - Under tight memory budgets where even `threads * 512 * steps` exceeds the wave budget,
///   strictly honors the wave memory budget so peak wave memory stays bounded.
pub(super) fn fused_morsel_wave_plan(
    total: usize,
    steps: usize,
    base_chunk: usize,
    parallel: bool,
    threads: usize,
    query_memory_bytes: usize,
) -> (usize, usize) {
    let total = total.max(1);
    let steps = steps.max(1);
    let base_chunk = base_chunk.clamp(1, total);
    let wave_bytes = (query_memory_bytes / 4).min(WAVE_MEM_CAP_BYTES);
    let wave_pts = (wave_bytes / WAVE_BYTES_PER_POINT).max(1);
    let max_series_in_wave = (wave_pts / steps).max(1);

    if !parallel {
        let chunk = base_chunk.min(max_series_in_wave).max(1);
        return (chunk, 1);
    }

    let t = threads.max(2);
    let mut chunk = base_chunk;
    let max_chunk_for_t = max_series_in_wave / t;
    if chunk > max_chunk_for_t {
        if max_chunk_for_t >= WAVE_MIN_PARALLEL_CHUNK {
            chunk = max_chunk_for_t;
        } else if max_series_in_wave >= WAVE_MIN_PARALLEL_CHUNK {
            chunk = WAVE_MIN_PARALLEL_CHUNK.min(base_chunk);
        } else {
            chunk = max_series_in_wave.min(base_chunk).max(1);
        }
    }
    let morsel_pts = chunk.saturating_mul(steps).max(1);
    let fit = (wave_pts / morsel_pts).max(1);
    let total_morsels = total.div_ceil(chunk);
    let per_super = if fit >= t {
        t.min(total_morsels.max(t))
    } else {
        fit.min(total_morsels).max(1)
    };
    (chunk, per_super)
}

/// Shrink Wave-1 chunk size to 64 series on large parallel scans so high-footprint
/// series (e.g. wide native histograms or dense windows) are probed safely before
/// empirical per-series wave adaptation runs.
#[inline]
fn first_wave_probe_chunk(
    cur_chunk: usize,
    cur_per_super: usize,
    total: usize,
    parallel: bool,
) -> usize {
    if parallel && total > cur_per_super.saturating_mul(256) && cur_chunk > 64 {
        64
    } else {
        cur_chunk
    }
}

/// Adapt `(cur_chunk, cur_per_super)` to the empirically observed per-series byte
/// footprint (`wave_bytes / wave_series`) after a wave's morsels have been dropped
/// and refunded.
fn adapt_morsel_wave(
    wave_bytes: usize,
    wave_series: usize,
    steps: usize,
    base_chunk: usize,
    parallel: bool,
    threads: usize,
    rem_mem: usize,
) -> Option<(usize, usize)> {
    if wave_bytes == 0 || wave_series == 0 {
        return None;
    }
    let base_chunk = base_chunk.max(1);
    let target_wave = (rem_mem / 3).clamp(64 << 10, WAVE_MEM_CAP_BYTES);
    let bps = (wave_bytes / wave_series)
        .max(steps.saturating_mul(8))
        .max(1);
    let max_series_wave = (target_wave / bps).max(1);
    let plan = if parallel {
        let t = threads.max(2);
        if max_series_wave >= t.saturating_mul(64) {
            let lo = 64.min(base_chunk);
            ((max_series_wave / t).clamp(lo, base_chunk), t)
        } else {
            let chunk = max_series_wave.min(base_chunk).max(1);
            let per_super = (max_series_wave / chunk).clamp(1, t);
            (chunk, per_super)
        }
    } else {
        (max_series_wave.min(base_chunk).max(1), 1)
    };
    Some(plan)
}

#[inline]
fn fold_slot(op: AggOp, sl: &mut Slot, c: &mut u32, v: f64) {
    *c += 1;
    if *c == 1 {
        sl.value = v;
    } else if matches!(op, AggOp::Sum | AggOp::Avg) {
        zm_core::kernel::steps::add(&mut sl.value, &mut sl.correction, v);
    } else if (op == AggOp::Min && v < sl.value) || (op == AggOp::Max && v > sl.value) {
        sl.value = v;
    }
}

#[derive(Default)]
struct StepAcc {
    count: u32,
    slot: Slot,
    avg: AvgAcc,
    welford: WelfordAcc,
    has_float: bool,
    has_hist: bool,
    invalid_hist: bool,
    hist_schema_custom: Option<bool>,
    vals: Vec<f64>,
    hist: Option<HistAccumulator>,
}

enum FinishedVal {
    Float(f64),
    Hist(FloatHistogram),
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
            AggOp::Sum if self.count == 1 => {
                self.slot = Slot {
                    value: v,
                    correction: 0.0,
                }
            }
            AggOp::Sum => kahan_add(&mut self.slot.value, &mut self.slot.correction, v),
            AggOp::Avg => self.avg.push(v),
            AggOp::Min if self.count == 1 || self.slot.value.is_nan() || v < self.slot.value => {
                self.slot.value = v
            }
            AggOp::Max if self.count == 1 || self.slot.value.is_nan() || v > self.slot.value => {
                self.slot.value = v
            }
            AggOp::Stddev | AggOp::Stdvar => self.welford.push(v),
            AggOp::Quantile => self.vals.push(v),
            _ => {}
        }
    }

    fn push_hist(
        &mut self,
        op: AggOp,
        h: &FloatHistogram,
        mname: impl FnOnce() -> String,
        pos: usize,
        annos: &mut Annotations,
    ) {
        if !matches!(op, AggOp::Sum | AggOp::Avg) {
            if matches!(op, AggOp::Count | AggOp::Group) {
                self.count += 1;
            } else {
                annos.info_at(
                    format!(
                        "PromQL info: ignored histogram in {} aggregation",
                        op.as_str()
                    ),
                    pos,
                );
            }
            return;
        }
        self.count += 1;
        self.has_hist = true;
        if self.invalid_hist {
            return;
        }
        let is_custom = h.is_custom();
        if self.hist_schema_custom.is_some_and(|p| p != is_custom)
            || (!self.has_float && self.hist.as_mut().is_some_and(|acc| acc.add(h).is_err()))
        {
            let name = mname();
            let qn = go_quote_bytes(name.as_bytes());
            let msg = format!(
                "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {qn}"
            );
            annos.warn_at(msg, pos);
            (self.hist, self.invalid_hist) = (None, true);
            return;
        }
        self.hist_schema_custom = Some(is_custom);
        if !self.has_float && self.hist.is_none() {
            self.hist = Some(HistAccumulator::new(h.clone(), op == AggOp::Avg));
        }
    }

    fn finish(
        &mut self,
        op: AggOp,
        q: f64,
        pos: usize,
        annos: &mut Annotations,
    ) -> Option<FinishedVal> {
        use FinishedVal::*;
        if self.count == 0 {
            return None;
        }
        match op {
            AggOp::Sum | AggOp::Avg => {
                if self.has_float && self.has_hist {
                    annos.warn_at("PromQL warning: encountered a mix of histograms and floats for aggregation", pos);
                    return None;
                }
                if self.invalid_hist {
                    return None;
                }
                if self.has_hist {
                    let acc = self.hist.take()?;
                    if acc.counter_reset_collision() {
                        annos.warn_at("PromQL warning: conflicting counter resets during histogram aggregation", pos);
                    }
                    if acc.reconciled() {
                        annos.info_at("PromQL info: mismatched custom buckets were reconciled during aggregation", pos);
                    }
                    return Some(Hist(acc.finish()));
                }
                Some(Float(if op == AggOp::Sum {
                    self.slot.value + self.slot.correction
                } else {
                    self.avg.finish()
                }))
            }
            AggOp::Min | AggOp::Max => self.has_float.then_some(Float(self.slot.value)),
            AggOp::Count => Some(Float(self.count as f64)),
            AggOp::Group => Some(Float(1.0)),
            AggOp::Stdvar | AggOp::Stddev => self
                .has_float
                .then(|| Float(self.welford.finish(op == AggOp::Stddev))),
            AggOp::Quantile => self
                .has_float
                .then(|| Float(calc_quantile(q, &mut self.vals))),
            _ => None,
        }
    }
}

struct FastFloatGroup {
    slots: Vec<Slot>,
    counts: Vec<u32>,
    uniform: u32,
}
impl FastFloatGroup {
    fn new(steps: usize) -> Self {
        Self {
            slots: vec![Slot::default(); steps],
            counts: Vec::new(),
            uniform: 0,
        }
    }
    #[inline]
    fn step_count(&self, s: usize) -> u32 {
        if self.counts.is_empty() {
            self.uniform
        } else {
            self.counts[s]
        }
    }
    fn into_step_accs(self, op: AggOp) -> Vec<StepAcc> {
        (0..self.slots.len())
            .map(|s| {
                let n = self.step_count(s);
                let mut acc = StepAcc::default();
                if n > 0 {
                    let sl = self.slots[s];
                    (acc.count, acc.has_float, acc.slot) = (n, true, sl);
                    if op == AggOp::Avg {
                        acc.avg = AvgAcc {
                            sum: sl.value,
                            c: sl.correction,
                            inc: false,
                            count: n,
                        };
                    }
                }
                acc
            })
            .collect()
    }
    #[inline]
    fn fold_values(&mut self, op: AggOp, values: &BatchValues, si: usize) {
        if let Some(row) = values.dense_full_row(si)
            && self.counts.is_empty()
        {
            let prev = self.uniform;
            self.uniform += 1;
            if prev > 0 && matches!(op, AggOp::Sum | AggOp::Avg) && row.len() >= 8 {
                zm_core::kernel::steps::accumulate(&mut self.slots, row);
            } else if prev > 0 && matches!(op, AggOp::Min | AggOp::Max) && row.len() >= 8 {
                // Every slot already holds a value (`prev > 0`), so this is exactly the
                // `count > 1` arm of `fold_slot` (`v < cur` / `v > cur`). `FastFloatGroup` only
                // ever sees `all_safe_finite` slices (NaN-free), matching `StepAcc` as well.
                zm_core::kernel::steps::accumulate_extrema(&mut self.slots, row, op == AggOp::Max);
            } else if !matches!(op, AggOp::Count | AggOp::Group) {
                for (sl, &v) in self.slots.iter_mut().zip(row) {
                    let mut c = prev;
                    fold_slot(op, sl, &mut c, v);
                }
            }
            return;
        }
        if self.counts.is_empty() {
            self.counts.resize(self.slots.len(), self.uniform);
        }
        if let Some((start, row)) = values.contiguous_row(si)
            && matches!(op, AggOp::Sum | AggOp::Avg)
            && row.len() >= 8
            && self.counts[start..start + row.len()].iter().all(|&c| c > 0)
        {
            zm_core::kernel::steps::accumulate(&mut self.slots[start..start + row.len()], row);
            self.counts[start..start + row.len()]
                .iter_mut()
                .for_each(|c| *c += 1);
            return;
        }
        if let Some((start, row)) = values.contiguous_row(si)
            && matches!(op, AggOp::Min | AggOp::Max)
            && row.len() >= 8
            && self.counts[start..start + row.len()].iter().all(|&c| c > 0)
        {
            zm_core::kernel::steps::accumulate_extrema(
                &mut self.slots[start..start + row.len()],
                row,
                op == AggOp::Max,
            );
            self.counts[start..start + row.len()]
                .iter_mut()
                .for_each(|c| *c += 1);
            return;
        }
        values.for_each_present(si, |s, v| {
            fold_slot(
                op,
                &mut self.slots[s as usize],
                &mut self.counts[s as usize],
                v,
            )
        });
    }
    fn finish_row(&self, op: AggOp) -> Vec<(u32, f64)> {
        (0..self.slots.len())
            .filter_map(|s| {
                let n = self.step_count(s);
                (n > 0).then(|| {
                    let sl = self.slots[s];
                    let v = match op {
                        AggOp::Sum => sl.value + sl.correction,
                        AggOp::Avg => sl.value / (n as f64) + sl.correction / (n as f64),
                        AggOp::Count => n as f64,
                        AggOp::Group => 1.0,
                        _ => sl.value,
                    };
                    (s as u32, v)
                })
            })
            .collect()
    }
}

/// Pure-float `stddev` / `stdvar` per-group state: one [`WelfordSlot`] per step, bit-for-bit
/// equivalent to [`WelfordAcc`] (only fed `all_safe_finite` slices, so `non_finite` stays false).
struct FastWelfordGroup {
    slots: Vec<WelfordSlot>,
    counts: Vec<u32>,
    uniform: u32,
}
impl FastWelfordGroup {
    fn new(steps: usize) -> Self {
        Self {
            slots: vec![WelfordSlot::default(); steps],
            counts: Vec::new(),
            uniform: 0,
        }
    }
    #[inline]
    fn step_count(&self, s: usize) -> u32 {
        if self.counts.is_empty() {
            self.uniform
        } else {
            self.counts[s]
        }
    }
    /// Exactly `WelfordAcc::push` (`count == 1` resets the state to `(v, 0, 0, 0)`).
    #[inline]
    fn push_slot(sl: &mut WelfordSlot, c: &mut u32, v: f64) {
        *c += 1;
        if *c == 1 {
            *sl = WelfordSlot {
                mean: v,
                c_mean: 0.0,
                m2: 0.0,
                c_m2: 0.0,
            };
        } else {
            sl.push(v, *c as f64);
        }
    }
    #[inline]
    fn acc(&self, s: usize) -> WelfordAcc {
        let sl = self.slots[s];
        // For `all_safe_finite` (`|v| < 1e290`), `mean`/`c_mean` cannot overflow, while `d1 * d2`
        // can overflow monotonically to `+Inf` (leaving `c_m2 = NaN` in the rollback-free leaf).
        // Restore Neumaier's `(aux = +Inf, c_aux = 0.0)` invariant at readout with zero per-row tax.
        let (aux, c_aux) = if sl.m2 == f64::INFINITY && sl.c_m2.is_nan() {
            (f64::INFINITY, 0.0)
        } else {
            (sl.m2, sl.c_m2)
        };
        WelfordAcc {
            count: self.step_count(s),
            mean: sl.mean,
            c_mean: sl.c_mean,
            aux,
            c_aux,
            non_finite: false,
        }
    }
    fn into_step_accs(self) -> Vec<StepAcc> {
        (0..self.slots.len())
            .map(|s| {
                let welford = self.acc(s);
                let mut acc = StepAcc::default();
                if welford.count > 0 {
                    (acc.count, acc.has_float, acc.welford) = (welford.count, true, welford);
                }
                acc
            })
            .collect()
    }
    #[inline]
    fn fold_values(&mut self, values: &BatchValues, si: usize, safe_finite: bool) {
        if let Some(row) = values.dense_full_row(si)
            && self.counts.is_empty()
        {
            let prev = self.uniform;
            self.uniform += 1;
            if prev == 0 {
                for (sl, &v) in self.slots.iter_mut().zip(row) {
                    *sl = WelfordSlot {
                        mean: v,
                        c_mean: 0.0,
                        m2: 0.0,
                        c_m2: 0.0,
                    };
                }
            } else if safe_finite {
                zm_core::kernel::promql::dense_welford_finite(
                    &mut self.slots,
                    row,
                    (prev + 1) as f64,
                );
            } else {
                zm_core::kernel::promql::dense_welford(&mut self.slots, row, (prev + 1) as f64);
            }
            return;
        }
        if self.counts.is_empty() {
            self.counts.resize(self.slots.len(), self.uniform);
        }
        if let Some((start, row)) = values.contiguous_row(si)
            && row.len() >= 8
        {
            let end = start + row.len();
            let c0 = self.counts[start];
            if c0 > 0 && self.counts[start..end].iter().all(|&c| c == c0) {
                if safe_finite {
                    zm_core::kernel::promql::dense_welford_finite(
                        &mut self.slots[start..end],
                        row,
                        (c0 + 1) as f64,
                    );
                } else {
                    zm_core::kernel::promql::dense_welford(
                        &mut self.slots[start..end],
                        row,
                        (c0 + 1) as f64,
                    );
                }
                self.counts[start..end].iter_mut().for_each(|c| *c += 1);
                return;
            }
        }
        values.for_each_present(si, |s, v| {
            Self::push_slot(&mut self.slots[s as usize], &mut self.counts[s as usize], v)
        });
    }
    fn finish_row(&self, op: AggOp) -> Vec<(u32, f64)> {
        (0..self.slots.len())
            .filter_map(|s| {
                let acc = self.acc(s);
                (acc.count > 0).then(|| (s as u32, acc.finish(op == AggOp::Stddev)))
            })
            .collect()
    }
}

enum AggState {
    Fast(Vec<FastFloatGroup>),
    FastWelford(Vec<FastWelfordGroup>),
    Gen(Vec<Vec<StepAcc>>),
}
impl AggState {
    fn new(op: AggOp, pure_float: bool) -> Self {
        let fast = pure_float
            && matches!(
                op,
                AggOp::Sum | AggOp::Avg | AggOp::Min | AggOp::Max | AggOp::Count | AggOp::Group
            );
        if fast {
            Self::Fast(Vec::new())
        } else if pure_float && matches!(op, AggOp::Stdvar | AggOp::Stddev) {
            Self::FastWelford(Vec::new())
        } else {
            Self::Gen(Vec::new())
        }
    }
    #[inline]
    fn is_fast(&self) -> bool {
        matches!(self, Self::Fast(_) | Self::FastWelford(_))
    }
    fn ensure_len(&mut self, target: usize, steps: usize) {
        match self {
            Self::Fast(fg) => fg.resize_with(target.max(fg.len()), || FastFloatGroup::new(steps)),
            Self::FastWelford(fg) => {
                fg.resize_with(target.max(fg.len()), || FastWelfordGroup::new(steps))
            }
            Self::Gen(gg) => gg.resize_with(target.max(gg.len()), || {
                (0..steps).map(|_| StepAcc::default()).collect()
            }),
        }
    }
    fn promote_to_gen(&mut self, op: AggOp) {
        match self {
            Self::Fast(fg) => {
                *self = Self::Gen(fg.drain(..).map(|g| g.into_step_accs(op)).collect());
            }
            Self::FastWelford(fg) => {
                *self = Self::Gen(fg.drain(..).map(FastWelfordGroup::into_step_accs).collect());
            }
            Self::Gen(_) => {}
        }
    }
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Fast(fg) => fg
                .iter()
                .map(|g| {
                    size_of::<FastFloatGroup>()
                        + g.slots.len() * size_of::<Slot>()
                        + g.counts.len() * size_of::<u32>()
                })
                .sum(),
            Self::FastWelford(fg) => fg
                .iter()
                .map(|g| {
                    size_of::<FastWelfordGroup>()
                        + g.slots.len() * size_of::<WelfordSlot>()
                        + g.counts.len() * size_of::<u32>()
                })
                .sum(),
            Self::Gen(gg) => gg
                .iter()
                .map(|gs| {
                    size_of::<Vec<StepAcc>>()
                        + gs.iter()
                            .map(|a| {
                                size_of::<StepAcc>()
                                    + a.vals.len() * size_of::<f64>()
                                    + a.hist.as_ref().map_or(0, HistAccumulator::retained_bytes)
                            })
                            .sum::<usize>()
                })
                .sum(),
        }
    }
    fn fold_pure_float(
        &mut self,
        op: AggOp,
        steps: usize,
        parallel: bool,
        slices: &[(&BatchValues, &[usize], bool)],
    ) {
        if self.is_fast() && slices.iter().any(|&(_, _, safe)| !safe) {
            self.promote_to_gen(op);
        }
        let total_rows: usize = slices.iter().map(|(_, gm, _)| gm.len()).sum();
        let ng = match self {
            Self::Fast(v) => v.len(),
            Self::FastWelford(v) => v.len(),
            Self::Gen(v) => v.len(),
        };
        if parallel && ng >= 2 && total_rows.saturating_mul(steps) >= 4_096 {
            let mut by_g: Vec<Vec<(u32, u32)>> = vec![Vec::new(); ng];
            for (mi, (_, gm, _)) in slices.iter().enumerate() {
                gm.iter()
                    .enumerate()
                    .for_each(|(si, &gi)| by_g[gi].push((mi as u32, si as u32)));
            }
            match self {
                Self::Fast(fg) => fg.par_iter_mut().zip(&by_g).for_each(|(g, es)| {
                    es.iter().for_each(|&(mi, si)| {
                        g.fold_values(op, slices[mi as usize].0, si as usize)
                    });
                }),
                Self::FastWelford(fg) => fg.par_iter_mut().zip(&by_g).for_each(|(g, es)| {
                    es.iter().for_each(|&(mi, si)| {
                        let (vals, _, safe) = slices[mi as usize];
                        g.fold_values(vals, si as usize, safe);
                    });
                }),
                Self::Gen(gg) => gg.par_iter_mut().zip(&by_g).for_each(|(gs, es)| {
                    es.iter().for_each(|&(mi, si)| {
                        slices[mi as usize]
                            .0
                            .for_each_present(si as usize, |s, v| gs[s as usize].push_float(op, v))
                    });
                }),
            }
            return;
        }
        // Global ungrouped (`ng == 1`) multi-step range aggregations: parallelize across `steps`
        // when all slices are dense (exact deterministic SeriesId order per step!).
        if parallel && ng == 1 && steps >= 8 && total_rows.saturating_mul(steps) >= 8_192 {
            let all_dense = slices
                .iter()
                .all(|&(v, _, _)| matches!(v, BatchValues::Dense { .. }));
            if all_dense {
                match self {
                    Self::Gen(gg) => {
                        let gs = &mut gg[0];
                        gs.par_iter_mut().enumerate().for_each(|(s, acc)| {
                            if op == AggOp::Quantile {
                                acc.vals.reserve(total_rows);
                            }
                            for &(vals, gm, _) in slices {
                                if let BatchValues::Dense {
                                    vals: v,
                                    present,
                                    steps: st,
                                } = vals
                                {
                                    if present.is_empty() {
                                        for si in 0..gm.len() {
                                            acc.push_float(op, v[si * st + s]);
                                        }
                                    } else {
                                        for si in 0..gm.len() {
                                            let idx = si * st + s;
                                            if ((present[idx >> 6] >> (idx & 63)) & 1) != 0 {
                                                acc.push_float(op, v[idx]);
                                            }
                                        }
                                    }
                                }
                            }
                        });
                        return;
                    }
                    Self::Fast(fg) => {
                        let all_full = fg[0].counts.is_empty()
                            && slices.iter().all(|&(v, _, _)| {
                                matches!(v, BatchValues::Dense { present, .. } if present.is_empty())
                            });
                        if all_full && total_rows.saturating_mul(steps) >= 16_384 {
                            let prev = fg[0].uniform;
                            fg[0].uniform += total_rows as u32;
                            if !matches!(op, AggOp::Count | AggOp::Group) {
                                // Striped row-major parallelism: each rayon worker folds a
                                // contiguous even-sized step stripe across all rows in deterministic
                                // `SeriesId` order using the SIMD `accumulate` /
                                // `accumulate_extrema` leaves with full cache-line utilization.
                                let stripe = ((steps / rayon::current_num_threads().max(1))
                                    .clamp(16, 64)
                                    + 1)
                                    & !1;
                                let is_sum_avg = matches!(op, AggOp::Sum | AggOp::Avg);
                                let is_max = op == AggOp::Max;
                                fg[0].slots.par_chunks_mut(stripe).enumerate().for_each(
                                    |(ci, chunk)| {
                                        let s0 = ci * stripe;
                                        let len = chunk.len();
                                        let mut c = prev;
                                        for &(vals, gm, _) in slices {
                                            if let BatchValues::Dense {
                                                vals: v, steps: st, ..
                                            } = vals
                                            {
                                                for si in 0..gm.len() {
                                                    let row = &v[si * st + s0..si * st + s0 + len];
                                                    if c == 0 {
                                                        for (sl, &x) in chunk.iter_mut().zip(row) {
                                                            sl.value = x;
                                                            sl.correction = 0.0;
                                                        }
                                                    } else if is_sum_avg {
                                                        zm_core::kernel::steps::accumulate(
                                                            chunk, row,
                                                        );
                                                    } else {
                                                        zm_core::kernel::steps::accumulate_extrema(
                                                            chunk, row, is_max,
                                                        );
                                                    }
                                                    c += 1;
                                                }
                                            }
                                        }
                                    },
                                );
                            }
                            return;
                        }
                    }
                    Self::FastWelford(fg) => {
                        let all_full = fg[0].counts.is_empty()
                            && slices.iter().all(|&(v, _, _)| {
                                matches!(v, BatchValues::Dense { present, .. } if present.is_empty())
                            });
                        if all_full && total_rows.saturating_mul(steps) >= 16_384 {
                            let prev = fg[0].uniform;
                            fg[0].uniform += total_rows as u32;
                            // Striped row-major parallelism with zero-copy `dense_welford_finite`
                            // (all slices here are guaranteed `all_safe_finite` by the check above).
                            let stripe =
                                ((steps / rayon::current_num_threads().max(1)).clamp(16, 64) + 1)
                                    & !1;
                            fg[0].slots.par_chunks_mut(stripe).enumerate().for_each(
                                |(ci, chunk)| {
                                    let s0 = ci * stripe;
                                    let len = chunk.len();
                                    let mut c = prev;
                                    for &(vals, gm, _) in slices {
                                        if let BatchValues::Dense {
                                            vals: v, steps: st, ..
                                        } = vals
                                        {
                                            for si in 0..gm.len() {
                                                let row = &v[si * st + s0..si * st + s0 + len];
                                                c += 1;
                                                if c == 1 {
                                                    for (sl, &x) in chunk.iter_mut().zip(row) {
                                                        *sl = WelfordSlot {
                                                            mean: x,
                                                            c_mean: 0.0,
                                                            m2: 0.0,
                                                            c_m2: 0.0,
                                                        };
                                                    }
                                                } else {
                                                    zm_core::kernel::promql::dense_welford_finite(
                                                        chunk, row, c as f64,
                                                    );
                                                }
                                            }
                                        }
                                    }
                                },
                            );
                            return;
                        }
                    }
                }
            }
        }
        for &(vals, gm, safe) in slices {
            for (si, &gi) in gm.iter().enumerate() {
                match self {
                    Self::Fast(fg) => fg[gi].fold_values(op, vals, si),
                    Self::FastWelford(fg) => fg[gi].fold_values(vals, si, safe),
                    Self::Gen(gg) => {
                        vals.for_each_present(si, |s, v| gg[gi][s as usize].push_float(op, v))
                    }
                }
            }
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn fold_mixed_slices(
        &mut self,
        op: AggOp,
        steps: usize,
        parallel: bool,
        slices: &[(&BatchValues, Option<&HistOverlay>, &[usize])],
        pos: usize,
        annos: &mut Annotations,
        name_of: impl Fn(usize, usize) -> String + Sync,
    ) {
        let Self::Gen(gg) = self else { return };
        let ng = gg.len();
        // Flat O(1) lookup from local `si` to `HistOverlay` entry index (`u32::MAX` if none).
        let mut h_idx: Vec<Vec<u32>> = Vec::with_capacity(slices.len());
        let mut total_hists = 0usize;
        let mut total_rows = 0usize;
        for &(_, hists, gm) in slices {
            total_rows += gm.len();
            let mut map = vec![u32::MAX; gm.len()];
            if let Some(ov) = hists {
                for (hi, &(si, ref pts)) in ov.iter().enumerate() {
                    if si < map.len() {
                        map[si] = hi as u32;
                    }
                    total_hists += pts.len();
                }
            }
            h_idx.push(map);
        }
        if parallel && ng >= 2 && (total_hists >= 32 || total_rows.saturating_mul(steps) >= 2_048) {
            let mut by_g: Vec<Vec<(u32, u32)>> = vec![Vec::new(); ng];
            for (mi, &(_, _, gm)) in slices.iter().enumerate() {
                gm.iter()
                    .enumerate()
                    .for_each(|(si, &gi)| by_g[gi].push((mi as u32, si as u32)));
            }
            let local_annos: Vec<Annotations> = gg
                .par_iter_mut()
                .zip(&by_g)
                .map(|(gs, es)| {
                    let mut a = Annotations::default();
                    for &(mi_u, si_u) in es {
                        let (mi, si) = (mi_u as usize, si_u as usize);
                        let (values, hists, _) = slices[mi];
                        values.for_each_present(si, |s, v| gs[s as usize].push_float(op, v));
                        let hi = h_idx[mi][si];
                        if hi != u32::MAX
                            && let Some(ov) = hists
                        {
                            for &(s, ref hp) in &ov[hi as usize].1 {
                                gs[s as usize].push_hist(
                                    op,
                                    &hp.hist,
                                    || name_of(mi, si),
                                    pos,
                                    &mut a,
                                );
                            }
                        }
                    }
                    a
                })
                .collect();
            for a in local_annos {
                annos.merge(a);
            }
            return;
        }
        if parallel && ng == 1 && steps >= 4 && total_hists >= 64 {
            let mut floats_by_s: Vec<Vec<f64>> = vec![Vec::new(); steps];
            let mut hists_by_s: Vec<Vec<(usize, usize, &FloatHistogram)>> = vec![Vec::new(); steps];
            for (mi, &(values, hists, gm)) in slices.iter().enumerate() {
                for (si, &hi) in h_idx[mi].iter().enumerate().take(gm.len()) {
                    values.for_each_present(si, |s, v| floats_by_s[s as usize].push(v));
                    if hi != u32::MAX
                        && let Some(ov) = hists
                    {
                        for &(s, ref hp) in &ov[hi as usize].1 {
                            hists_by_s[s as usize].push((mi, si, &hp.hist));
                        }
                    }
                }
            }
            let local_annos: Vec<Annotations> = gg[0]
                .par_iter_mut()
                .enumerate()
                .map(|(s, acc)| {
                    let mut a = Annotations::default();
                    for &v in &floats_by_s[s] {
                        acc.push_float(op, v);
                    }
                    for &(mi, si, h) in &hists_by_s[s] {
                        acc.push_hist(op, h, || name_of(mi, si), pos, &mut a);
                    }
                    a
                })
                .collect();
            for a in local_annos {
                annos.merge(a);
            }
            return;
        }
        for (mi, &(values, hists, gm)) in slices.iter().enumerate() {
            for (si, &gi) in gm.iter().enumerate() {
                values.for_each_present(si, |s, v| gg[gi][s as usize].push_float(op, v));
                let hi = h_idx[mi][si];
                if hi != u32::MAX
                    && let Some(ov) = hists
                {
                    for &(s, ref hp) in &ov[hi as usize].1 {
                        gg[gi][s as usize].push_hist(op, &hp.hist, || name_of(mi, si), pos, annos);
                    }
                }
            }
        }
    }
    fn finish(
        self,
        grid: StepGrid,
        agg: &AggSpec<'_>,
        arena: KeyArena,
        out_annos: &mut Annotations,
    ) -> SeriesBatch {
        let (op, steps) = (agg.op, grid.count);
        match self {
            Self::Fast(fg) => {
                let mut acc = RowAcc::with_cap(fg.len());
                fg.into_iter().enumerate().for_each(|(gi, g)| {
                    acc.push_f(SeriesKey::Derived(gi as u32), g.finish_row(op))
                });
                acc.finish(grid, arena, true)
            }
            Self::FastWelford(fg) => {
                let mut acc = RowAcc::with_cap(fg.len());
                fg.into_iter().enumerate().for_each(|(gi, g)| {
                    acc.push_f(SeriesKey::Derived(gi as u32), g.finish_row(op))
                });
                acc.finish(grid, arena, true)
            }
            Self::Gen(mut gg) => {
                let ng = gg.len();
                if ng == 1 && steps >= 8 {
                    let step_done: Vec<(Option<FinishedVal>, Annotations)> = gg[0]
                        .par_iter_mut()
                        .enumerate()
                        .map(|(s, acc)| {
                            let mut a = Annotations::default();
                            let v = acc.finish(op, agg.q.at(s), agg.pos, &mut a);
                            (v, a)
                        })
                        .collect();
                    let mut fr = Vec::new();
                    let mut hr = Vec::new();
                    for (s, (v, a)) in step_done.into_iter().enumerate() {
                        out_annos.merge(a);
                        match v {
                            Some(FinishedVal::Float(fv)) => fr.push((s as u32, fv)),
                            Some(FinishedVal::Hist(hist)) => {
                                hr.push((s as u32, HPoint::at(grid.ts(s), hist)))
                            }
                            None => {}
                        }
                    }
                    let mut acc = RowAcc::with_cap(1);
                    acc.push(SeriesKey::Derived(0), fr, hr);
                    return acc.finish(grid, arena, true);
                }
                let par_steps_inside = ng < 8 && steps >= 8 && op == AggOp::Quantile;
                let fin = |(gi, gs): (usize, &mut Vec<StepAcc>)| {
                    let mut a = Annotations::default();
                    let mut fr = Vec::new();
                    let mut hr = Vec::new();
                    if par_steps_inside {
                        let step_done: Vec<(Option<FinishedVal>, Annotations)> = gs
                            .par_iter_mut()
                            .enumerate()
                            .map(|(s, acc)| {
                                let mut la = Annotations::default();
                                let v = acc.finish(op, agg.q.at(s), agg.pos, &mut la);
                                (v, la)
                            })
                            .collect();
                        for (s, (v, la)) in step_done.into_iter().enumerate() {
                            a.merge(la);
                            match v {
                                Some(FinishedVal::Float(fv)) => fr.push((s as u32, fv)),
                                Some(FinishedVal::Hist(hist)) => {
                                    hr.push((s as u32, HPoint::at(grid.ts(s), hist)))
                                }
                                None => {}
                            }
                        }
                    } else {
                        for (s, acc) in gs.iter_mut().enumerate() {
                            match acc.finish(op, agg.q.at(s), agg.pos, &mut a) {
                                Some(FinishedVal::Float(v)) => fr.push((s as u32, v)),
                                Some(FinishedVal::Hist(hist)) => {
                                    hr.push((s as u32, HPoint::at(grid.ts(s), hist)))
                                }
                                None => {}
                            }
                        }
                    }
                    (gi, fr, hr, a)
                };
                let par = (op == AggOp::Quantile && ng >= 2 && ng * steps >= 256)
                    || (ng >= 4 && ng * steps >= 1_024)
                    || (ng >= 2 && gg[0].first().is_some_and(|a| a.has_hist));
                let done: Vec<_> = if par {
                    gg.par_iter_mut().enumerate().map(fin).collect()
                } else {
                    gg.iter_mut().enumerate().map(fin).collect()
                };
                let mut acc = RowAcc::with_cap(ng);
                for (gi, fr, hr, a) in done {
                    out_annos.merge(a);
                    acc.push(SeriesKey::Derived(gi as u32), fr, hr);
                }
                acc.finish(grid, arena, true)
            }
        }
    }
}

#[inline]
fn topk_cmp(
    a: (f64, u32),
    b: (f64, u32),
    desc: bool,
    key_of: &mut impl FnMut(u32, &mut Vec<u8>),
    ka: &mut Vec<u8>,
    kb: &mut Vec<u8>,
) -> Ordering {
    cmp_prom_float(a.0, b.0, desc).then_with(|| {
        if a.1 == b.1 {
            return Ordering::Equal;
        }
        ka.clear();
        kb.clear();
        key_of(a.1, ka);
        key_of(b.1, kb);
        compare_canonical_keys(ka, kb)
    })
}

/// Push `(val, id)` into a bounded binary max-heap where `heap[0]` is the worst retained element.
/// Canonical keys are resolved ONLY on exact float value ties.
#[inline]
fn topk_heap_push(
    heap: &mut Vec<(f64, u32)>,
    k: usize,
    cand: (f64, u32),
    desc: bool,
    key_of: &mut impl FnMut(u32, &mut Vec<u8>),
    ka: &mut Vec<u8>,
    kb: &mut Vec<u8>,
) {
    if k == 0 {
        return;
    }
    if heap.len() < k {
        let mut i = heap.len();
        heap.push(cand);
        while i > 0 {
            let p = (i - 1) >> 1;
            if topk_cmp(heap[i], heap[p], desc, key_of, ka, kb) == Ordering::Greater {
                heap.swap(i, p);
                i = p;
            } else {
                break;
            }
        }
        return;
    }
    let worst = heap[0];
    let better = match cmp_prom_float(cand.0, worst.0, desc) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => {
            if cand.1 == worst.1 {
                false
            } else {
                ka.clear();
                kb.clear();
                key_of(cand.1, ka);
                key_of(worst.1, kb);
                compare_canonical_keys(ka, kb) == Ordering::Less
            }
        }
    };
    if !better {
        return;
    }
    heap[0] = cand;
    let mut i = 0;
    let n = heap.len();
    loop {
        let l = (i << 1) + 1;
        if l >= n {
            break;
        }
        let r = l + 1;
        let mut worse = l;
        if r < n && topk_cmp(heap[r], heap[l], desc, key_of, ka, kb) == Ordering::Greater {
            worse = r;
        }
        if topk_cmp(heap[worse], heap[i], desc, key_of, ka, kb) == Ordering::Greater {
            heap.swap(i, worse);
            i = worse;
        } else {
            break;
        }
    }
}

struct AggSpec<'a> {
    op: AggOp,
    q: ScalarSource<'a>,
    grouping: &'a [String],
    without: bool,
    pos: usize,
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
    ) -> Result<EvalBatchOut, EvalError> {
        let param_pos = param.map_or(agg_pos, Expr::pos);
        let (mut param_str, mut param_eval) = (None, None);
        if let Some(ep) = param.map(unwrap_parens) {
            if let Expr::StringLiteral(s, raw, _) = ep {
                param_str = Some((s.as_str(), raw.as_slice()));
            } else {
                param_eval = Some(self.eval_expr_batch(ep, grid)?);
            }
        }
        let scalar_src = param_eval
            .as_ref()
            .map(|o| {
                o.as_scalar_source().ok_or_else(|| {
                    EvalError::Execution("expected scalar parameter in aggregation".into())
                })
            })
            .transpose()?;
        let q_src = scalar_src.unwrap_or(ScalarSource::Const(f64::NAN));
        if op == AggOp::Quantile {
            warn_quantile_source(q_src, param_pos, &mut self.annos);
        }
        let agg = AggSpec {
            op,
            q: q_src,
            grouping,
            without,
            pos: inner.pos(),
        };

        // B6: Only fuse `topk`/`bottomk` when `ks` are valid and at least one step has `k > 0`;
        // `topk(0, <err>)`, `bottomk(-1, <err>)`, and `topk(NaN, <err>)` fall through to evaluate `inner` first.
        let topk_ks: Option<Vec<usize>> = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            let k_src = scalar_src.unwrap_or(ScalarSource::Const(0.0));
            (0..grid.count)
                .map(|s| validate_k_param(k_src.at(s)).ok().map(|o| o.unwrap_or(0)))
                .collect::<Option<Vec<_>>>()
                .filter(|ks| ks.iter().any(|&k| k > 0))
        } else {
            None
        };

        if (op != AggOp::CountValues
            && (!matches!(op, AggOp::Topk | AggOp::Bottomk) || topk_ks.is_some()))
            && let Some(spec) = extract_scan_spec(inner, self.lookback_ms)?
            && !spec.is_absent_over_time
        {
            let (scan_op, step_params) = self.resolve_scan_op(&spec, grid)?;
            let req = build_morsel_req(self, &spec, grid, scan_op, step_params);
            let (lo, hi) = req.time_bounds();
            let sel = CompiledSelector::from_matchers(spec.vs.matchers.clone())
                .map_err(|e| EvalError::BadData(e.to_string()))?;
            if let Some(src_res) = self.db.open_morsel_source(&sel, lo, hi) {
                let source = src_res.map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                let can_fuse = !source.has_derived()
                    && (scan_op.keeps_name()
                        || (source.exact_single_metric_name().is_some()
                            && !source.catalog().catalog_has_metadata_labels()));
                if can_fuse {
                    if let Some(ks) = topk_ks {
                        return self
                            .eval_fused_morsel_topk(
                                &*source,
                                &spec,
                                &req,
                                op == AggOp::Topk,
                                &ks,
                                grouping,
                                without,
                                agg_pos,
                                hi,
                            )
                            .map(EvalBatchOut::Batch);
                    }
                    return self
                        .eval_fused_morsel_agg(&*source, &spec, &req, &agg, hi)
                        .map(EvalBatchOut::Batch);
                }
            }
        }

        // B6: Evaluate `inner` BEFORE short-circuiting `topk(0, <err>)` / `bottomk(-1, <err>)`.
        let EvalBatchOut::Batch(child) = self.eval_expr_batch(inner, grid)? else {
            return Err(EvalError::Execution(
                "expected vector in aggregation".into(),
            ));
        };
        if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            let k_src = scalar_src.unwrap_or(ScalarSource::Const(0.0));
            let ks: Vec<usize> = (0..grid.count)
                .map(|s| {
                    validate_k_param(k_src.at(s))
                        .map_err(|e| EvalError::Execution(e.to_string()))
                        .map(|o| o.unwrap_or(0))
                })
                .collect::<Result<_, _>>()?;
            if child.is_empty() || ks.iter().all(|&k| k == 0) {
                return Ok(EvalBatchOut::Batch(SeriesBatch::empty(grid)));
            }
            return self
                .eval_batch_topk(child, op == AggOp::Topk, &ks, grouping, without, agg_pos)
                .map(EvalBatchOut::Batch);
        }
        if op == AggOp::CountValues {
            return self
                .eval_batch_count_values(child, param_str, grouping, without)
                .map(EvalBatchOut::Batch);
        }
        if child.is_empty() {
            return Ok(EvalBatchOut::Batch(SeriesBatch::empty(grid)));
        }
        let catalog = self.db.catalog_view();
        let (gm, sg) = child.project_keys(grouping, without, catalog)?;
        let mut state = AggState::new(op, child.is_pure_float());
        state.ensure_len(gm.arena.len(), grid.count);
        if child.is_pure_float() {
            state.fold_pure_float(
                op,
                grid.count,
                true,
                &[(&child.values, &sg, child.all_safe_finite)],
            );
        } else {
            state.fold_mixed_slices(
                op,
                grid.count,
                true,
                &[(&child.values, child.histograms.as_ref(), &sg)],
                agg.pos,
                &mut self.annos,
                |_, si| {
                    let mut kbuf = Vec::new();
                    canonical_label(child.key_bytes(si, catalog, &mut kbuf), "__name__").to_owned()
                },
            );
        }
        Ok(EvalBatchOut::Batch(state.finish(
            grid,
            &agg,
            gm.arena,
            &mut self.annos,
        )))
    }

    fn eval_fused_morsel_agg(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        req: &crate::value::WindowMorselReq,
        agg: &AggSpec<'_>,
        hi: i64,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, steps, total) = (req.grid, req.grid.count, source.total_series());
        if total == 0 {
            self.db.record_columnar_scan(0, hi, true, false);
            return Ok(SeriesBatch::empty(grid));
        }
        let threads = rayon::current_num_threads();
        let (base_chunk, parallel) =
            morsel_schedule(total, steps, req.op, self.db.active_concurrency());
        let (mut cur_chunk, mut cur_per_super) = fused_morsel_wave_plan(
            total,
            steps,
            base_chunk,
            parallel,
            threads,
            self.db.query_memory_bytes(),
        );
        let catalog = source.catalog();
        let exact_name = source.exact_single_metric_name();
        let sorted_by = sorted_by_cols(agg.grouping, agg.without, !req.op.keeps_name());
        let prep = |r: &std::ops::Range<usize>| -> Result<(ScopedMorsel<'_>, KeyArena, Vec<u32>, Vec<String>), EvalError> {
            let ev = source
                .eval_window_morsel(r.clone(), req)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let m = ScopedMorsel::new(source, ev);
            let nc = if spec.op.is_counter_rate()
                && m.get().stats.used_float_spans
                && !m.get().active_ids.is_empty()
                && exact_name.is_none()
            {
                catalog.collect_non_counter_names(&m.get().active_ids)
            } else {
                Vec::new()
            };
            let (ga, sg) = group_storage_ids(
                &m.get().active_ids,
                agg.grouping,
                &sorted_by,
                agg.without,
                catalog,
            )?;
            Ok((m, ga, sg, nc))
        };

        let mut gm = KeyInterner::with_capacity(32, 1024);
        let mut state = AggState::new(agg.op, true);
        let (mut total_active, mut any_spans, mut any_fb, mut warned) =
            (0usize, false, false, false);
        let base_samples = self.counts.samples_used;
        let mut charged_retained = 0usize;
        let mut cursor = 0usize;
        let mut first_wave = true;

        while cursor < total {
            self.check()?;
            let wave_chunk = if first_wave {
                first_wave_probe_chunk(cur_chunk, cur_per_super, total, parallel)
            } else {
                cur_chunk
            };
            let wave_end = cursor
                .saturating_add(wave_chunk.saturating_mul(cur_per_super))
                .min(total);
            let wave_ranges: Vec<_> = (cursor..wave_end)
                .step_by(wave_chunk)
                .map(|s| s..(s + wave_chunk).min(wave_end))
                .collect();
            let wave_series = wave_end - cursor;
            cursor = wave_end;

            let wave_bytes = {
                let mut prepared: Vec<_> = if parallel && wave_ranges.len() > 1 {
                    wave_ranges.par_iter().map(prep).collect::<Result<_, _>>()?
                } else {
                    wave_ranges.iter().map(prep).collect::<Result<_, _>>()?
                };
                let (mut super_active, mut any_hist, mut wave_charged) = (0usize, false, 0usize);
                let mut wave_live = base_samples;
                let mut global_sgs = Vec::with_capacity(prepared.len());
                for (sm, ga, sg, nc) in &mut prepared {
                    let m = sm.get_mut();
                    total_active += m.active_ids.len();
                    super_active += m.active_ids.len();
                    wave_charged = wave_charged.saturating_add(m.charged_bytes);
                    any_spans |= m.stats.used_float_spans;
                    any_fb |= m.stats.fell_back;
                    self.counts.series_touched += m.stats.series_touched;
                    self.counts.total_queryable += m.stats.total_queryable;
                    self.counts.samples_read += m.stats.samples_read;
                    let cur_peak =
                        wave_live.saturating_add(m.stats.peak_samples.max(m.stats.max_win_samples));
                    self.counts.peak_samples = self.counts.peak_samples.max(cur_peak);
                    check_sample_limit(cur_peak)?;
                    wave_live = wave_live.saturating_add(
                        m.values
                            .total_points()
                            .saturating_add(hist_overlay_samples(&m.histograms)),
                    );
                    self.annos.merge(std::mem::take(&mut m.annotations));
                    warn_morsel_non_counters(
                        source,
                        spec.op,
                        spec.arg_pos,
                        m.stats.used_float_spans,
                        &m.active_ids,
                        Some(nc),
                        &mut warned,
                        &mut self.annos,
                    );
                    any_hist |= m.histograms.as_ref().is_some_and(|h| !h.is_empty());
                    let l2g: Vec<_> = (0..ga.len())
                        .map(|g| gm.get_or_insert(ga.get(g as u32)))
                        .collect();
                    global_sgs.push(sg.iter().map(|&lg| l2g[lg as usize]).collect::<Vec<_>>());
                }
                if super_active > 0 {
                    if any_hist {
                        state.promote_to_gen(agg.op);
                    }
                    state.ensure_len(gm.arena.len(), steps);
                    let ret_before = state.retained_bytes().saturating_add(gm.retained_bytes());
                    if ret_before > charged_retained {
                        source
                            .charge_extra_bytes(ret_before - charged_retained)
                            .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                        charged_retained = ret_before;
                    }
                    if !any_hist {
                        let slices: Vec<_> = prepared
                            .iter()
                            .zip(&global_sgs)
                            .map(|((sm, _, _, _), gs)| {
                                let m = sm.get();
                                (&m.values, gs.as_slice(), m.all_safe_finite)
                            })
                            .collect();
                        state.fold_pure_float(agg.op, steps, parallel, &slices);
                    } else {
                        let slices: Vec<_> = prepared
                            .iter()
                            .zip(&global_sgs)
                            .map(|((sm, _, _, _), gs)| {
                                let m = sm.get();
                                (&m.values, m.histograms.as_ref(), gs.as_slice())
                            })
                            .collect();
                        state.fold_mixed_slices(
                            agg.op,
                            steps,
                            parallel,
                            &slices,
                            agg.pos,
                            &mut self.annos,
                            |mi, si| {
                                exact_name.map(str::to_owned).unwrap_or_else(|| {
                                    catalog
                                        .label_of(prepared[mi].0.get().active_ids[si], "__name__")
                                })
                            },
                        );
                    }
                    let ret_after = state.retained_bytes().saturating_add(gm.retained_bytes());
                    if ret_after > charged_retained {
                        source
                            .charge_extra_bytes(ret_after - charged_retained)
                            .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                        charged_retained = ret_after;
                    }
                }
                wave_charged
            };

            // Adapt subsequent wave sizes to the empirically observed per-series byte footprint
            // (e.g. wide native histograms vs compact float spans) after the wave has been released.
            if first_wave || wave_bytes > WAVE_MEM_CAP_BYTES {
                first_wave = false;
                if let Some((next_chunk, next_per_super)) = adapt_morsel_wave(
                    wave_bytes,
                    wave_series,
                    steps,
                    base_chunk,
                    parallel,
                    threads,
                    self.db.query_memory_bytes(),
                ) {
                    cur_chunk = next_chunk;
                    cur_per_super = next_per_super;
                }
            }
        }
        self.db
            .record_columnar_scan(total_active, hi, any_spans && !any_fb, any_fb);
        Ok(state.finish(grid, agg, gm.arena, &mut self.annos))
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_fused_morsel_topk(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        req: &crate::value::WindowMorselReq,
        desc: bool,
        ks: &[usize],
        grouping: &[String],
        without: bool,
        agg_pos: usize,
        hi: i64,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, steps, total) = (req.grid, req.grid.count, source.total_series());
        if total == 0 {
            self.db.record_columnar_scan(0, hi, true, false);
            return Ok(SeriesBatch::empty(grid));
        }
        let threads = rayon::current_num_threads();
        let (base_chunk, parallel) =
            morsel_schedule(total, steps, req.op, self.db.active_concurrency());
        let (mut cur_chunk, mut cur_per_super) = fused_morsel_wave_plan(
            total,
            steps,
            base_chunk,
            parallel,
            threads,
            self.db.query_memory_bytes(),
        );
        let catalog = source.catalog();
        let exact_name = source.exact_single_metric_name();
        let drop_name = !req.op.keeps_name();
        let sorted_by = sorted_by_cols(grouping, without, drop_name);

        struct MorselTopK {
            ga: KeyArena,
            heaps: Vec<Vec<Vec<(f64, u32)>>>,
            active_len: usize,
            active_ids_for_warn: Vec<u32>,
            nc: Vec<String>,
            stats: crate::value::MorselStats,
            annos: Annotations,
            has_hist: bool,
            charged_bytes: usize,
        }
        let prep = |r: &std::ops::Range<usize>| -> Result<MorselTopK, EvalError> {
            let ev = source
                .eval_window_morsel(r.clone(), req)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let mut sm = ScopedMorsel::new(source, ev);
            let m = sm.get_mut();
            let has_hist = m.histograms.as_ref().is_some_and(|h| !h.is_empty());
            let nc = if spec.op.is_counter_rate()
                && m.stats.used_float_spans
                && !m.active_ids.is_empty()
                && exact_name.is_none()
            {
                catalog.collect_non_counter_names(&m.active_ids)
            } else {
                Vec::new()
            };
            let (ga, sg) =
                group_storage_ids(&m.active_ids, grouping, &sorted_by, without, catalog)?;
            let mut heaps: Vec<Vec<Vec<(f64, u32)>>> = (0..ga.len())
                .map(|_| {
                    (0..steps)
                        .map(|s| Vec::with_capacity(ks[s].min(64)))
                        .collect()
                })
                .collect();
            let mut ka = Vec::with_capacity(128);
            let mut kb = Vec::with_capacity(128);
            let mut key_of = |id: u32, buf: &mut Vec<u8>| catalog.canonical_key(id, drop_name, buf);
            for (si, &lgi) in sg.iter().enumerate() {
                let id = m.active_ids[si];
                let g_heaps = &mut heaps[lgi as usize];
                m.values.for_each_present(si, |sidx, val| {
                    let s = sidx as usize;
                    let k = ks[s];
                    if k > 0 {
                        topk_heap_push(
                            &mut g_heaps[s],
                            k,
                            (val, id),
                            desc,
                            &mut key_of,
                            &mut ka,
                            &mut kb,
                        );
                    }
                });
            }
            let active_len = m.active_ids.len();
            let active_ids_for_warn = if spec.op.is_counter_rate()
                && m.stats.used_float_spans
                && exact_name.is_some()
                && !m.active_ids.is_empty()
            {
                vec![m.active_ids[0]]
            } else {
                Vec::new()
            };
            let stats = m.stats.clone();
            let annos = std::mem::take(&mut m.annotations);
            let charged_bytes = m.charged_bytes;
            drop(sm);
            Ok(MorselTopK {
                ga,
                heaps,
                active_len,
                active_ids_for_warn,
                nc,
                stats,
                annos,
                has_hist,
                charged_bytes,
            })
        };

        let mut gm = KeyInterner::with_capacity(32, 1024);
        let mut global_heaps: Vec<Vec<Vec<(f64, u32)>>> = Vec::new();
        let (mut total_active, mut any_spans, mut any_fb, mut any_hist, mut warned) =
            (0usize, false, false, false, false);
        let base_samples = self.counts.samples_used;
        let mut charged_retained = 0usize;
        let mut ka = Vec::with_capacity(128);
        let mut kb = Vec::with_capacity(128);
        let mut key_of = |id: u32, buf: &mut Vec<u8>| catalog.canonical_key(id, drop_name, buf);
        let mut cursor = 0usize;
        let mut first_wave = true;

        while cursor < total {
            self.check()?;
            let wave_chunk = if first_wave {
                first_wave_probe_chunk(cur_chunk, cur_per_super, total, parallel)
            } else {
                cur_chunk
            };
            let wave_end = cursor
                .saturating_add(wave_chunk.saturating_mul(cur_per_super))
                .min(total);
            let wave_ranges: Vec<_> = (cursor..wave_end)
                .step_by(wave_chunk)
                .map(|s| s..(s + wave_chunk).min(wave_end))
                .collect();
            let wave_series = wave_end - cursor;
            cursor = wave_end;

            let prepared: Vec<MorselTopK> = if parallel && wave_ranges.len() > 1 {
                wave_ranges.par_iter().map(prep).collect::<Result<_, _>>()?
            } else {
                wave_ranges.iter().map(prep).collect::<Result<_, _>>()?
            };
            let wave_bytes = prepared
                .iter()
                .fold(0usize, |acc, p| acc.saturating_add(p.charged_bytes));
            for part in prepared {
                total_active += part.active_len;
                any_spans |= part.stats.used_float_spans;
                any_fb |= part.stats.fell_back;
                any_hist |= part.has_hist;
                self.counts.series_touched += part.stats.series_touched;
                self.counts.total_queryable += part.stats.total_queryable;
                self.counts.samples_read += part.stats.samples_read;
                let cur_peak = base_samples
                    .saturating_add(part.stats.peak_samples.max(part.stats.max_win_samples));
                self.counts.peak_samples = self.counts.peak_samples.max(cur_peak);
                check_sample_limit(cur_peak)?;
                self.annos.merge(part.annos);
                warn_morsel_non_counters(
                    source,
                    spec.op,
                    spec.arg_pos,
                    part.stats.used_float_spans,
                    &part.active_ids_for_warn,
                    Some(&part.nc),
                    &mut warned,
                    &mut self.annos,
                );
                let l2g: Vec<usize> = (0..part.ga.len())
                    .map(|g| gm.get_or_insert(part.ga.get(g as u32)))
                    .collect();
                if global_heaps.len() < gm.arena.len() {
                    global_heaps.resize_with(gm.arena.len(), || {
                        (0..steps)
                            .map(|s| Vec::with_capacity(ks[s].min(64)))
                            .collect()
                    });
                }
                for (lgi, g_heaps) in part.heaps.into_iter().enumerate() {
                    let dst_g = &mut global_heaps[l2g[lgi]];
                    for (s, lheap) in g_heaps.into_iter().enumerate() {
                        let k = ks[s];
                        if k == 0 || lheap.is_empty() {
                            continue;
                        }
                        let dst = &mut dst_g[s];
                        for cand in lheap {
                            topk_heap_push(dst, k, cand, desc, &mut key_of, &mut ka, &mut kb);
                        }
                    }
                }
            }
            let heap_bytes: usize = global_heaps
                .iter()
                .map(|g| {
                    size_of::<Vec<Vec<(f64, u32)>>>()
                        + g.iter()
                            .map(|h| {
                                size_of::<Vec<(f64, u32)>>() + h.len() * size_of::<(f64, u32)>()
                            })
                            .sum::<usize>()
                })
                .sum();
            let ret = heap_bytes.saturating_add(gm.retained_bytes());
            if ret > charged_retained {
                source
                    .charge_extra_bytes(ret - charged_retained)
                    .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
                charged_retained = ret;
            }
            // Adapt subsequent wave sizes to the empirically observed per-series byte footprint
            // (e.g. wide native histograms vs compact float spans) after the wave has been released.
            if first_wave || wave_bytes > WAVE_MEM_CAP_BYTES {
                first_wave = false;
                if let Some((next_chunk, next_per_super)) = adapt_morsel_wave(
                    wave_bytes,
                    wave_series,
                    steps,
                    base_chunk,
                    parallel,
                    threads,
                    self.db.query_memory_bytes(),
                ) {
                    cur_chunk = next_chunk;
                    cur_per_super = next_per_super;
                }
            }
        }
        if any_hist {
            let name = if desc { "topk" } else { "bottomk" };
            self.annos.info_at(
                format!("PromQL info: ignored histogram in {name} aggregation"),
                agg_pos,
            );
        }
        self.db
            .record_columnar_scan(total_active, hi, any_spans && !any_fb, any_fb);

        let mut id_to_row = HashMap::<u32, usize>::with_capacity(64);
        let mut out_keys = Vec::<SeriesKey>::with_capacity(64);
        let mut out_rows = Vec::<Vec<(u32, f64)>>::with_capacity(64);
        for g_heaps in global_heaps {
            for (step, mut ws) in g_heaps.into_iter().enumerate() {
                if steps == 1 {
                    ws.sort_by(|&a, &b| topk_cmp(a, b, desc, &mut key_of, &mut ka, &mut kb));
                }
                for (val, id) in ws {
                    let row_i = *id_to_row.entry(id).or_insert_with(|| {
                        let idx = out_rows.len();
                        out_keys.push(SeriesKey::Storage { id, drop_name });
                        out_rows.push(Vec::with_capacity(steps.min(64)));
                        idx
                    });
                    out_rows[row_i].push((step as u32, val));
                }
            }
        }
        if steps > 1 {
            out_rows
                .iter_mut()
                .for_each(|r| r.sort_unstable_by_key(|&(s, _)| s));
        }
        Ok(SeriesBatch::from_rows(
            grid,
            out_keys,
            KeyArena::default(),
            &out_rows,
            Vec::new(),
            true,
        ))
    }

    fn eval_batch_topk(
        &mut self,
        child: SeriesBatch,
        desc: bool,
        ks: &[usize],
        grouping: &[String],
        without: bool,
        agg_pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, steps, catalog) = (child.grid, child.grid.count, self.db.catalog_view());
        if child.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
            let name = if desc { "topk" } else { "bottomk" };
            self.annos.info_at(
                format!("PromQL info: ignored histogram in {name} aggregation"),
                agg_pos,
            );
        }
        let (gm, sg) = child.project_keys(grouping, without, catalog)?;
        let ng = gm.arena.len();
        let heaps: Vec<Vec<Vec<(f64, u32)>>> = if ng >= 2
            && child.len().saturating_mul(steps) >= 4_096
        {
            let mut by_g: Vec<Vec<u32>> = vec![Vec::new(); ng];
            sg.iter()
                .enumerate()
                .for_each(|(si, &gi)| by_g[gi].push(si as u32));
            by_g.par_iter()
                .map(|es| {
                    let mut g_heaps: Vec<Vec<(f64, u32)>> = (0..steps)
                        .map(|s| Vec::with_capacity(ks[s].min(64)))
                        .collect();
                    let mut ka = Vec::with_capacity(128);
                    let mut kb = Vec::with_capacity(128);
                    let mut key_of = |si: u32, buf: &mut Vec<u8>| match child.keys[si as usize] {
                        SeriesKey::Derived(idx) => buf.extend_from_slice(child.arena.get(idx)),
                        SeriesKey::Storage { id, drop_name } => {
                            if let Some(cat) = catalog {
                                cat.canonical_key(id, drop_name, buf);
                            }
                        }
                    };
                    for &si_u in es {
                        child.values.for_each_present(si_u as usize, |sidx, val| {
                            let s = sidx as usize;
                            let k = ks[s];
                            if k > 0 {
                                topk_heap_push(
                                    &mut g_heaps[s],
                                    k,
                                    (val, si_u),
                                    desc,
                                    &mut key_of,
                                    &mut ka,
                                    &mut kb,
                                );
                            }
                        });
                    }
                    g_heaps
                })
                .collect()
        } else if ng == 1
            && steps >= 4
            && child.len() >= 1_024
            && matches!(child.values, BatchValues::Dense { .. })
        {
            let g_heaps: Vec<Vec<(f64, u32)>> = (0..steps)
                .into_par_iter()
                .map(|s| {
                    let k = ks[s];
                    let mut h = Vec::with_capacity(k.min(64));
                    if k == 0 {
                        return h;
                    }
                    let mut ka = Vec::with_capacity(128);
                    let mut kb = Vec::with_capacity(128);
                    let mut key_of = |si: u32, buf: &mut Vec<u8>| match child.keys[si as usize] {
                        SeriesKey::Derived(idx) => buf.extend_from_slice(child.arena.get(idx)),
                        SeriesKey::Storage { id, drop_name } => {
                            if let Some(cat) = catalog {
                                cat.canonical_key(id, drop_name, buf);
                            }
                        }
                    };
                    if let BatchValues::Dense {
                        vals,
                        present,
                        steps: st,
                    } = &child.values
                    {
                        for si in 0..child.len() {
                            let idx = si * st + s;
                            if present.is_empty() || ((present[idx >> 6] >> (idx & 63)) & 1) != 0 {
                                topk_heap_push(
                                    &mut h,
                                    k,
                                    (vals[idx], si as u32),
                                    desc,
                                    &mut key_of,
                                    &mut ka,
                                    &mut kb,
                                );
                            }
                        }
                    }
                    h
                })
                .collect();
            vec![g_heaps]
        } else {
            let mut heaps: Vec<Vec<Vec<(f64, u32)>>> = (0..ng)
                .map(|_| {
                    (0..steps)
                        .map(|s| Vec::with_capacity(ks[s].min(64)))
                        .collect()
                })
                .collect();
            let mut ka = Vec::with_capacity(128);
            let mut kb = Vec::with_capacity(128);
            let mut key_of = |si: u32, buf: &mut Vec<u8>| match child.keys[si as usize] {
                SeriesKey::Derived(idx) => buf.extend_from_slice(child.arena.get(idx)),
                SeriesKey::Storage { id, drop_name } => {
                    if let Some(cat) = catalog {
                        cat.canonical_key(id, drop_name, buf);
                    }
                }
            };
            for (si, &gi) in sg.iter().enumerate() {
                child.values.for_each_present(si, |sidx, val| {
                    let s = sidx as usize;
                    let k = ks[s];
                    if k > 0 {
                        topk_heap_push(
                            &mut heaps[gi][s],
                            k,
                            (val, si as u32),
                            desc,
                            &mut key_of,
                            &mut ka,
                            &mut kb,
                        );
                    }
                });
            }
            heaps
        };

        let mut out_map = KeyInterner::with_capacity(32, 1024);
        let mut out_rows = Vec::<Vec<(u32, f64)>>::new();
        let mut ka = Vec::with_capacity(128);
        let mut kb = Vec::with_capacity(128);
        let mut key_of = |si: u32, buf: &mut Vec<u8>| match child.keys[si as usize] {
            SeriesKey::Derived(idx) => buf.extend_from_slice(child.arena.get(idx)),
            SeriesKey::Storage { id, drop_name } => {
                if let Some(cat) = catalog {
                    cat.canonical_key(id, drop_name, buf);
                }
            }
        };
        for g_heaps in heaps {
            for (step, mut ws) in g_heaps.into_iter().enumerate() {
                if steps == 1 {
                    ws.sort_by(|&a, &b| topk_cmp(a, b, desc, &mut key_of, &mut ka, &mut kb));
                }
                for (val, si_u) in ws {
                    ka.clear();
                    let kbytes = child.key_bytes(si_u as usize, catalog, &mut ka);
                    let (si, is_new) = out_map.intern(kbytes);
                    if is_new {
                        out_rows.push(Vec::with_capacity(steps.min(64)));
                    }
                    out_rows[si].push((step as u32, val));
                }
            }
        }
        if steps > 1 {
            out_rows
                .iter_mut()
                .for_each(|r| r.sort_unstable_by_key(|&(s, _)| s));
        }
        let keys = (0..out_rows.len())
            .map(|i| SeriesKey::Derived(i as u32))
            .collect();
        Ok(SeriesBatch::from_rows(
            grid,
            keys,
            out_map.arena,
            &out_rows,
            Vec::new(),
            true,
        ))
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
        let (grid, steps) = (child.grid, child.grid.count);
        if child.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }
        let emit_val = !without || !grouping.iter().any(|g| g == lbl_name);
        let base_grouping: Vec<String> = if without {
            let mut v = grouping.to_vec();
            if emit_val && !v.iter().any(|g| g == lbl_name) {
                v.push(lbl_name.to_owned());
            }
            v
        } else {
            grouping
                .iter()
                .filter(|g| g.as_str() != lbl_name)
                .cloned()
                .collect()
        };
        let (base_map, series_base) =
            child.project_keys(&base_grouping, without, self.db.catalog_view())?;
        let (out_map, out_counts) = if !emit_val {
            let mut cnts = vec![vec![0u32; steps]; base_map.arena.len()];
            for (si, &bgi) in series_base.iter().enumerate() {
                child
                    .values
                    .for_each_present(si, |s, _| cnts[bgi][s as usize] += 1);
            }
            if let Some(ov) = &child.histograms {
                for (si, pts) in ov {
                    pts.iter()
                        .for_each(|&(s, _)| cnts[series_base[*si]][s as usize] += 1);
                }
            }
            (base_map, cnts)
        } else {
            let mut fv_counts = HashMap::<(u32, u64), Vec<u32>>::with_capacity(64);
            for (si, &bgi) in series_base.iter().enumerate() {
                child.values.for_each_present(si, |s, v| {
                    let bits = if v.is_nan() {
                        NORMAL_NAN_BITS
                    } else {
                        v.to_bits()
                    };
                    fv_counts
                        .entry((bgi as u32, bits))
                        .or_insert_with(|| vec![0u32; steps])[s as usize] += 1;
                });
            }
            let mut out_map = KeyInterner::with_capacity(32, 1024);
            let mut out_counts = Vec::<Vec<u32>>::new();
            let mut tmp_key = Vec::with_capacity(128);
            let mut val_buf = Vec::with_capacity(32);
            for ((bgi, bits), row_cnts) in fv_counts {
                val_buf.clear();
                push_float_fixed_go(&mut val_buf, f64::from_bits(bits));
                tmp_key.clear();
                canonical_set_label(
                    base_map.arena.get(bgi),
                    lbl_name,
                    std::str::from_utf8(&val_buf).unwrap_or(""),
                    &mut tmp_key,
                );
                let (gi, is_new) = out_map.intern(&tmp_key);
                if is_new {
                    out_counts.push(row_cnts);
                } else {
                    out_counts[gi]
                        .iter_mut()
                        .zip(row_cnts)
                        .for_each(|(d, s)| *d += s);
                }
            }
            if let Some(ov) = &child.histograms {
                for (si, pts) in ov {
                    let base_kb = base_map.arena.get(series_base[*si] as u32);
                    for &(s, ref hp) in pts {
                        tmp_key.clear();
                        canonical_set_label(
                            base_kb,
                            lbl_name,
                            &hp.hist.prometheus_string(),
                            &mut tmp_key,
                        );
                        let (gi, is_new) = out_map.intern(&tmp_key);
                        if is_new {
                            out_counts.push(vec![0u32; steps]);
                        }
                        out_counts[gi][s as usize] += 1;
                    }
                }
            }
            (out_map, out_counts)
        };
        let mut acc = RowAcc::with_cap(out_counts.len());
        for (gi, cnts) in out_counts.into_iter().enumerate() {
            let row = cnts
                .into_iter()
                .enumerate()
                .filter(|&(_, c)| c > 0)
                .map(|(s, c)| (s as u32, c as f64))
                .collect();
            acc.push_f(SeriesKey::Derived(gi as u32), row);
        }
        Ok(acc.finish(grid, out_map.arena, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{eval::scan::morsel_schedule_for_threads, value::WindowOp};

    const PALETTE: [f64; 16] = [
        -0.0, 0.0, 1.0, -1.0, 1e16, -1e16, 3.5, 1e-300, -1e-300, 1e289, -1e289, 0.1, 7.0, -2.25,
        1e8, 4.0,
    ];

    fn val(seed: &mut u64) -> f64 {
        *seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let r = *seed >> 33;
        if r.is_multiple_of(3) {
            PALETTE[(r >> 4) as usize % PALETTE.len()]
        } else {
            ((r % 10_007) as f64 * 0.37).sin() * 1e3 + (r % 5) as f64
        }
    }

    /// Dense full, dense bitmap, and sparse (contiguous / gapped / empty) batches.
    fn shapes(rows: usize, steps: usize, seed: &mut u64, poison: &[f64]) -> Vec<BatchValues> {
        let mut out = Vec::new();
        let mut full: Vec<f64> = (0..rows * steps).map(|_| val(seed)).collect();
        for (i, &p) in poison.iter().enumerate() {
            let idx = (i * 7919) % full.len();
            full[idx] = p;
        }
        out.push(BatchValues::Dense {
            vals: full.clone(),
            present: Vec::new(),
            steps,
        });
        let mut present = vec![0u64; (rows * steps).div_ceil(64)];
        for i in 0..rows * steps {
            if !(i * 31 + i / steps).is_multiple_of(5) {
                present[i >> 6] |= 1 << (i & 63);
            }
        }
        out.push(BatchValues::Dense {
            vals: full.iter().map(|v| v * 0.5).collect(),
            present,
            steps,
        });
        let (mut offsets, mut step_idx, mut vals) = (vec![0u32], Vec::new(), Vec::new());
        for si in 0..rows {
            let idx: Vec<u32> = match si % 4 {
                0 => (3..steps as u32 - 2).collect(),
                1 => (0..steps as u32).filter(|s| s % 3 != 1).collect(),
                2 => Vec::new(),
                _ => (0..steps as u32).collect(),
            };
            for s in idx {
                step_idx.push(s);
                vals.push(full[si * steps + s as usize] - 1.0);
            }
            offsets.push(step_idx.len() as u32);
        }
        out.push(BatchValues::Sparse {
            offsets,
            step_idx,
            vals,
        });
        out
    }

    fn results(state: &mut AggState, op: AggOp) -> Vec<Vec<(u32, u64)>> {
        let bits = |r: Vec<(u32, f64)>| r.into_iter().map(|(s, v)| (s, v.to_bits())).collect();
        match state {
            AggState::Fast(fg) => fg.iter().map(|g| bits(g.finish_row(op))).collect(),
            AggState::FastWelford(fg) => fg.iter().map(|g| bits(g.finish_row(op))).collect(),
            AggState::Gen(gg) => gg
                .iter_mut()
                .map(|gs| {
                    let mut a = Annotations::default();
                    gs.iter_mut()
                        .enumerate()
                        .filter_map(|(s, acc)| match acc.finish(op, 0.5, 0, &mut a) {
                            Some(FinishedVal::Float(v)) => Some((s as u32, v.to_bits())),
                            _ => None,
                        })
                        .collect()
                })
                .collect(),
        }
    }

    #[test]
    fn fast_extrema_and_welford_match_step_acc_bit_for_bit() {
        let mut seed = 0x5eed_u64;
        for op in [AggOp::Min, AggOp::Max, AggOp::Stddev, AggOp::Stdvar] {
            for (rows, steps, ng) in [(3, 5, 1), (40, 9, 3), (450, 40, 1), (450, 40, 7)] {
                let batches: Vec<_> = (0..3)
                    .flat_map(|_| shapes(rows, steps, &mut seed, &[]))
                    .collect();
                let gms: Vec<Vec<usize>> = (0..batches.len())
                    .map(|b| (0..rows).map(|si| (si * 13 + b) % ng).collect())
                    .collect();
                // Ordering 1: dense-first (exercises uniform SIMD paths); ordering 2: sparse-first.
                for order in [false, true] {
                    let idx: Vec<usize> = if order {
                        (0..batches.len()).rev().collect()
                    } else {
                        (0..batches.len()).collect()
                    };
                    let mut want = AggState::Gen(Vec::new());
                    want.ensure_len(ng, steps);
                    for &b in &idx {
                        want.fold_pure_float(op, steps, false, &[(&batches[b], &gms[b], true)]);
                    }
                    let want = results(&mut want, op);
                    for parallel in [false, true] {
                        let mut got = AggState::new(op, true);
                        assert!(got.is_fast());
                        got.ensure_len(ng, steps);
                        for &b in &idx {
                            got.fold_pure_float(
                                op,
                                steps,
                                parallel,
                                &[(&batches[b], &gms[b], true)],
                            );
                        }
                        // Whole-wave folding (single call, many slices) hits the parallel paths.
                        let mut wave = AggState::new(op, true);
                        wave.ensure_len(ng, steps);
                        let sl: Vec<_> = idx
                            .iter()
                            .map(|&b| (&batches[b], gms[b].as_slice(), true))
                            .collect();
                        wave.fold_pure_float(op, steps, parallel, &sl);
                        let ctx = format!(
                            "{op:?} rows={rows} steps={steps} ng={ng} order={order} par={parallel}"
                        );
                        assert_eq!(results(&mut got, op), want, "{ctx}");
                        assert_eq!(results(&mut wave, op), want, "wave {ctx}");
                        assert!(got.retained_bytes() > 0);
                    }
                }
            }
        }
    }

    #[test]
    fn fast_extrema_and_welford_promote_to_gen_on_non_finite_slices() {
        let mut seed = 0xfeed_u64;
        let poison = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 1e300];
        for op in [AggOp::Min, AggOp::Max, AggOp::Stddev, AggOp::Stdvar] {
            let (rows, steps, ng) = (30, 24, 2);
            let safe = shapes(rows, steps, &mut seed, &[]);
            let unsafe_b = shapes(rows, steps, &mut seed, &poison);
            let gm: Vec<usize> = (0..rows).map(|si| si % ng).collect();
            let mut want = AggState::Gen(Vec::new());
            let mut got = AggState::new(op, true);
            want.ensure_len(ng, steps);
            got.ensure_len(ng, steps);
            for b in safe.iter().chain(&safe) {
                want.fold_pure_float(op, steps, false, &[(b, &gm, true)]);
                got.fold_pure_float(op, steps, false, &[(b, &gm, true)]);
            }
            assert!(got.is_fast());
            for b in &unsafe_b {
                want.fold_pure_float(op, steps, false, &[(b, &gm, false)]);
                got.fold_pure_float(op, steps, false, &[(b, &gm, false)]);
            }
            assert!(matches!(got, AggState::Gen(_)));
            assert_eq!(results(&mut got, op), results(&mut want, op), "{op:?}");
        }
    }

    #[test]
    fn fast_welford_cancellation_signed_zero_and_overflow_edges() {
        let steps = 16;
        let rows: Vec<Vec<f64>> = vec![
            vec![1e16; steps],
            vec![1.0; steps],
            vec![-1e16; steps],
            (0..steps)
                .map(|s| if s % 2 == 0 { -0.0 } else { 0.0 })
                .collect(),
            (0..steps)
                .map(|s| if s < 8 { 1e289 } else { -1e289 })
                .collect(),
            (0..steps).map(|s| -(s as f64) * 1e-300).collect(),
        ];
        for op in [AggOp::Min, AggOp::Max, AggOp::Stddev, AggOp::Stdvar] {
            let gm = vec![0usize];
            let mut want = AggState::Gen(Vec::new());
            let mut got = AggState::new(op, true);
            want.ensure_len(1, steps);
            got.ensure_len(1, steps);
            for r in &rows {
                let b = BatchValues::Dense {
                    vals: r.clone(),
                    present: Vec::new(),
                    steps,
                };
                want.fold_pure_float(op, steps, false, &[(&b, &gm, true)]);
                got.fold_pure_float(op, steps, false, &[(&b, &gm, true)]);
                assert_eq!(results(&mut got, op), results(&mut want, op), "{op:?}");
            }
            if matches!(op, AggOp::Min | AggOp::Max) {
                // Signed-zero ties keep the first-seen zero, exactly like `StepAcc`.
                for (first, second) in [(-0.0f64, 0.0f64), (0.0, -0.0)] {
                    let mut z = AggState::new(op, true);
                    z.ensure_len(1, steps);
                    for v in [first, second, first, second] {
                        let b = BatchValues::Dense {
                            vals: vec![v; steps],
                            present: Vec::new(),
                            steps,
                        };
                        z.fold_pure_float(op, steps, false, &[(&b, &gm, true)]);
                    }
                    let r = results(&mut z, op);
                    assert!(r[0].iter().all(|&(_, b)| b == first.to_bits()), "{op:?}");
                }
            }
        }
    }

    #[test]
    fn fused_wave_plan_saturates_all_cores_with_bounded_memory_on_800k_x_61() {
        let query_mem = 256 << 20;
        let max_wave_bytes = (query_mem / 4).min(WAVE_MEM_CAP_BYTES);
        for threads in [4usize, 17, 32, 64] {
            let (base_chunk, parallel) =
                morsel_schedule_for_threads(800_000, 61, WindowOp::CountOverTime, 1, threads);
            assert!(parallel);
            let (chunk, per_super) =
                fused_morsel_wave_plan(800_000, 61, base_chunk, parallel, threads, query_mem);
            assert!(
                per_super >= threads,
                "threads={threads}: per_super={per_super} < threads (chunk={chunk})"
            );
            assert!(
                chunk >= WAVE_MIN_PARALLEL_CHUNK,
                "threads={threads}: chunk={chunk} below floor"
            );
            let wave_bytes = per_super * chunk * 61 * WAVE_BYTES_PER_POINT;
            assert!(
                wave_bytes <= max_wave_bytes,
                "threads={threads}: wave_bytes={wave_bytes} > cap={max_wave_bytes}"
            );
        }
    }

    #[test]
    fn fused_wave_plan_shrinks_strictly_under_tight_memory_budgets() {
        // 1 MiB query memory (matching prop_b3_p7): wave budget = 256 KiB.
        let tight = 1 << 20;
        let (chunk, per_super) = fused_morsel_wave_plan(2_500, 120, 256, true, 17, tight);
        let wave_bytes = per_super * chunk * 120 * WAVE_BYTES_PER_POINT;
        assert!(
            wave_bytes <= tight / 4,
            "1 MiB budget exceeded: chunk={chunk} per_super={per_super} bytes={wave_bytes}"
        );
        assert_eq!(per_super, 1);

        // 8 MiB query memory: wave budget = 2 MiB; shrinks chunk to floor and caps per_super.
        let mid = 8 << 20;
        let (chunk_m, per_super_m) = fused_morsel_wave_plan(800_000, 61, 4_297, true, 17, mid);
        let wave_bytes_m = per_super_m * chunk_m * 61 * WAVE_BYTES_PER_POINT;
        assert!(
            wave_bytes_m <= mid / 4,
            "8 MiB budget exceeded: chunk={chunk_m} per_super={per_super_m} bytes={wave_bytes_m}"
        );
        assert!(per_super_m < 17);

        // 32 MiB query memory: wave budget = 8 MiB; shrinks chunk smoothly and keeps per_super == 17.
        let med = 32 << 20;
        let (chunk_d, per_super_d) = fused_morsel_wave_plan(800_000, 61, 4_297, true, 17, med);
        let wave_bytes_d = per_super_d * chunk_d * 61 * WAVE_BYTES_PER_POINT;
        assert_eq!(per_super_d, 17);
        assert!((WAVE_MIN_PARALLEL_CHUNK..4_297).contains(&chunk_d));
        assert!(wave_bytes_d <= med / 4);

        // Serial mode always uses per_super == 1 and stays within wave budget.
        let (chunk_s, per_super_s) = fused_morsel_wave_plan(10_000, 120, 10_000, false, 17, tight);
        assert_eq!(per_super_s, 1);
        assert!(chunk_s * 120 * WAVE_BYTES_PER_POINT <= tight / 4);
    }

    #[test]
    fn first_wave_probe_and_adapt_morsel_wave_scale_smoothly() {
        // Wave-1 probe shrinks to 64 only on large parallel scans with cur_chunk > 64.
        assert_eq!(first_wave_probe_chunk(1024, 8, 16_384, true), 64);
        assert_eq!(first_wave_probe_chunk(64, 8, 16_384, true), 64);
        assert_eq!(first_wave_probe_chunk(32, 8, 16_384, true), 32);
        assert_eq!(first_wave_probe_chunk(1024, 8, 2_048, true), 1024);
        assert_eq!(first_wave_probe_chunk(1024, 8, 16_384, false), 1024);

        // Zero wave bytes or zero wave series yields None (no adaptation).
        assert_eq!(adapt_morsel_wave(0, 512, 1, 1024, true, 8, 8 << 20), None);
        assert_eq!(adapt_morsel_wave(4096, 0, 1, 1024, true, 8, 8 << 20), None);

        // Wide native histograms (4 KiB/series) under 16 MiB budget on 8 threads:
        // target_wave = 16 MiB / 3 ~= 5.33 MiB -> max_series_wave = 1365 >= 8 * 64 -> chunk=170, per_super=8.
        let (chunk_hist, per_hist) =
            adapt_morsel_wave(512 * (4 << 10), 512, 1, 2048, true, 8, 16 << 20).unwrap();
        assert_eq!(per_hist, 8);
        assert!((64..2048).contains(&chunk_hist));
        assert!(chunk_hist * per_hist * (4 << 10) <= (16 << 20) / 3);

        // Very dense windows (16 KiB/series) under 8 MiB budget on 8 threads:
        // target_wave = 8 MiB / 3 ~= 2.66 MiB -> max_series_wave = 170 < 8 * 64 -> shrinks to 1 morsel.
        let (chunk_dense, per_dense) =
            adapt_morsel_wave(512 * (16 << 10), 512, 4, 1024, true, 8, 8 << 20).unwrap();
        assert_eq!(per_dense, 1);
        assert!(chunk_dense < 200);
        assert!(chunk_dense * per_dense * (16 << 10) <= (8 << 20) / 3);

        // Extreme footprint (128 KiB/series) under 1 MiB budget shrinks to a handful of series.
        let (chunk_huge, per_huge) =
            adapt_morsel_wave(64 * (128 << 10), 64, 1, 1024, true, 8, 1 << 20).unwrap();
        assert_eq!(per_huge, 1);
        assert!((1..=3).contains(&chunk_huge));

        // Compact float spans (64 B/series) under 256 MiB budget scale back up to full (base_chunk, threads).
        let (chunk_fast, per_fast) =
            adapt_morsel_wave(512 * 64, 512, 1, 2048, true, 8, 256 << 20).unwrap();
        assert_eq!((chunk_fast, per_fast), (2048, 8));

        // Serial mode always returns per_super == 1 and stays within target_wave.
        let (chunk_ser, per_ser) =
            adapt_morsel_wave(64 * (16 << 10), 64, 1, 4096, false, 8, 4 << 20).unwrap();
        assert_eq!(per_ser, 1);
        assert!(chunk_ser * (16 << 10) <= (4 << 20) / 3);

        // Tiny base_chunk (< 64) never panics in clamp.
        let (chunk_tiny, per_tiny) =
            adapt_morsel_wave(32 * 64, 32, 1, 16, true, 8, 64 << 20).unwrap();
        assert_eq!((chunk_tiny, per_tiny), (16, 8));
    }

    #[test]
    fn eval_fused_morsel_topk_adapts_under_tight_memory_budget() {
        use crate::{
            eval::{EvalCounters, Evaluator},
            parser::parse_expr,
            value::{
                CatalogView, ExtractedLabels, Labels, MorselStats, Queryable, SelectedSeries,
                WindowMorselReq, canonical_from_labels, canonical_project,
            },
        };
        use std::{
            ops::Range,
            sync::atomic::{AtomicUsize, Ordering::Relaxed},
            time::{Duration, Instant},
        };

        struct MockCatalog {
            num_groups: u32,
        }
        impl MockCatalog {
            fn labels_for(&self, id: u32) -> Labels {
                Labels::from_pairs(vec![
                    ("__name__".into(), "m".into()),
                    ("grp".into(), format!("g{}", id % self.num_groups)),
                    ("id".into(), format!("s{id:05}")),
                ])
            }
        }
        impl CatalogView for MockCatalog {
            fn project_batch(
                &self,
                ids: &[u32],
                grouping: &[String],
                wo: bool,
                plain: bool,
                drop_name: bool,
                out: &mut KeyArena,
            ) -> anyhow::Result<(usize, bool)> {
                let mut total = 0usize;
                let (mut raw, mut proj) = (Vec::with_capacity(64), Vec::with_capacity(64));
                for &id in ids {
                    raw.clear();
                    canonical_from_labels(&self.labels_for(id), &mut raw);
                    if plain && !drop_name {
                        total += raw.len();
                        out.push(&raw);
                    } else {
                        proj.clear();
                        canonical_project(
                            &raw,
                            grouping,
                            wo || plain,
                            !plain || drop_name,
                            &mut proj,
                        );
                        total += proj.len();
                        out.push(&proj);
                    }
                }
                Ok((total, false))
            }
            fn extract_labels_batch(&self, ids: &[u32], names: &[&str], out: &mut ExtractedLabels) {
                out.reset(names.len(), ids.len());
                let mut dict = HashMap::<String, u32>::new();
                for (row, &id) in ids.iter().enumerate() {
                    for (col, &name) in names.iter().enumerate() {
                        let val = self.label_of(id, name);
                        if !val.is_empty() {
                            let lv = *dict
                                .entry(val)
                                .or_insert_with_key(|v| out.push_value(v.as_bytes()));
                            out.set(row, col, lv);
                        }
                    }
                }
            }
            fn collect_non_counter_names(&self, ids: &[u32]) -> Vec<String> {
                if ids.is_empty() {
                    Vec::new()
                } else {
                    vec!["m".into()]
                }
            }
            fn canonical_key(&self, id: u32, drop_name: bool, out: &mut Vec<u8>) {
                let labels = self.labels_for(id);
                if drop_name {
                    canonical_from_labels(&labels.drop_name(), out);
                } else {
                    canonical_from_labels(&labels, out);
                }
            }
            fn label_of(&self, id: u32, name: &str) -> String {
                match name {
                    "__name__" => "m".into(),
                    "grp" => format!("g{}", id % self.num_groups),
                    "id" => format!("s{id:05}"),
                    _ => String::new(),
                }
            }
            fn catalog_has_metadata_labels(&self) -> bool {
                false
            }
            fn has_any_metadata_labels(&self, _ids: &[u32]) -> bool {
                false
            }
        }

        // Deterministic values with intentional ties so canonical-key tie-breaking is exercised.
        fn value_for(id: u32, step: usize) -> f64 {
            let mixed =
                ((id as u64).wrapping_mul(2654435761) ^ ((step as u64) * 1013904223)) % 10_000;
            // Create deliberate top/bottom ties across nearby ids in each group.
            if id == 12_000 || id == 12_004 {
                99_999.0 + step as f64
            } else if id == 100 || id == 104 {
                -99_999.0 - step as f64
            } else {
                (mixed as f64) * 0.5 - 2_500.0 + (step as f64) * 10.0
            }
        }

        struct MockBudgetDb {
            catalog: MockCatalog,
            total: usize,
            bytes_per_series: usize,
            memory_limit: usize,
            live_bytes: AtomicUsize,
            peak_live_bytes: AtomicUsize,
            first_morsel_len: AtomicUsize,
            max_morsel_len: AtomicUsize,
            morsel_calls: AtomicUsize,
        }
        impl MockBudgetDb {
            fn new(
                total: usize,
                num_groups: u32,
                bytes_per_series: usize,
                memory_limit: usize,
            ) -> Self {
                Self {
                    catalog: MockCatalog { num_groups },
                    total,
                    bytes_per_series,
                    memory_limit,
                    live_bytes: AtomicUsize::new(0),
                    peak_live_bytes: AtomicUsize::new(0),
                    first_morsel_len: AtomicUsize::new(0),
                    max_morsel_len: AtomicUsize::new(0),
                    morsel_calls: AtomicUsize::new(0),
                }
            }
            fn charge(&self, bytes: usize) -> anyhow::Result<()> {
                if bytes == 0 {
                    return Ok(());
                }
                let mut cur = self.live_bytes.load(Relaxed);
                loop {
                    let next = cur.saturating_add(bytes);
                    if next > self.memory_limit {
                        anyhow::bail!(
                            "SelectionLimit::Memory: query memory limit exceeded ({next} > {})",
                            self.memory_limit
                        );
                    }
                    match self
                        .live_bytes
                        .compare_exchange_weak(cur, next, Relaxed, Relaxed)
                    {
                        Ok(_) => {
                            self.peak_live_bytes.fetch_max(next, Relaxed);
                            return Ok(());
                        }
                        Err(actual) => cur = actual,
                    }
                }
            }
            fn refund(&self, bytes: usize) {
                if bytes > 0 {
                    self.live_bytes.fetch_sub(bytes, Relaxed);
                }
            }
        }
        struct MockMorselSource<'a> {
            db: &'a MockBudgetDb,
        }
        impl MorselSource for MockMorselSource<'_> {
            fn total_series(&self) -> usize {
                self.db.total
            }
            fn has_derived(&self) -> bool {
                false
            }
            fn exact_single_metric_name(&self) -> Option<&str> {
                Some("m")
            }
            fn eval_window_morsel(
                &self,
                r: Range<usize>,
                req: &WindowMorselReq,
            ) -> anyhow::Result<MorselEval> {
                let len = r.end - r.start;
                if r.start == 0 {
                    self.db.first_morsel_len.store(len, Relaxed);
                }
                self.db.max_morsel_len.fetch_max(len, Relaxed);
                self.db.morsel_calls.fetch_add(1, Relaxed);
                let charged = len.saturating_mul(self.db.bytes_per_series);
                self.db.charge(charged)?;

                let steps = req.grid.count;
                let mut active_ids = Vec::with_capacity(len);
                let mut vals = Vec::with_capacity(len * steps);
                for id in r.start as u32..r.end as u32 {
                    active_ids.push(id);
                    for s in 0..steps {
                        vals.push(value_for(id, s));
                    }
                }
                Ok(MorselEval {
                    active_ids,
                    values: BatchValues::Dense {
                        vals,
                        present: Vec::new(),
                        steps,
                    },
                    histograms: None,
                    all_safe_finite: true,
                    annotations: Annotations::default(),
                    stats: MorselStats {
                        total_queryable: len * steps,
                        samples_read: len * steps,
                        max_win_samples: steps,
                        series_touched: len,
                        peak_samples: len * steps,
                        used_float_spans: true,
                        fell_back: false,
                    },
                    charged_bytes: charged,
                })
            }
            fn catalog(&self) -> &dyn CatalogView {
                &self.db.catalog
            }
            fn derived_series(
                &self,
                _lo_ms: i64,
                _hi_ms: i64,
            ) -> anyhow::Result<Vec<SelectedSeries>> {
                Ok(Vec::new())
            }
            fn charge_extra_bytes(&self, bytes: usize) -> anyhow::Result<()> {
                self.db.charge(bytes)
            }
            fn release_morsel_bytes(&self, bytes: usize) {
                self.db.refund(bytes)
            }
        }
        impl Queryable for MockBudgetDb {
            fn select(
                &self,
                _lo: i64,
                _hi: i64,
                _sel: &CompiledSelector,
            ) -> anyhow::Result<Vec<SelectedSeries>> {
                anyhow::bail!("unexpected select() fallback; expected fused morsel topk")
            }
            fn is_cancelled(&self) -> bool {
                false
            }
            fn open_morsel_source(
                &self,
                _s: &CompiledSelector,
                _lo: i64,
                _hi: i64,
            ) -> Option<anyhow::Result<Box<dyn MorselSource + '_>>> {
                Some(Ok(Box::new(MockMorselSource { db: self })))
            }
            fn catalog_view(&self) -> Option<&dyn CatalogView> {
                Some(&self.catalog)
            }
            fn query_memory_bytes(&self) -> usize {
                self.memory_limit
                    .saturating_sub(self.live_bytes.load(Relaxed))
            }
        }

        // Brute-force reference oracle for `(step -> sorted Vec<(id, val)>)`.
        let reference =
            |total: usize, num_groups: u32, steps: usize, desc: bool, k: usize, grouped: bool| {
                let mut ka = Vec::new();
                let mut kb = Vec::new();
                let cat = MockCatalog { num_groups };
                let mut key_of = |id: u32, buf: &mut Vec<u8>| cat.canonical_key(id, false, buf);
                let mut expected: Vec<Vec<(u32, f64)>> = vec![Vec::new(); steps];
                let group_count = if grouped { num_groups as usize } else { 1 };
                for (step, exp_step) in expected.iter_mut().enumerate() {
                    let mut by_g: Vec<Vec<(f64, u32)>> = vec![Vec::new(); group_count];
                    for id in 0..total as u32 {
                        let gi = if grouped {
                            (id % num_groups) as usize
                        } else {
                            0
                        };
                        by_g[gi].push((value_for(id, step), id));
                    }
                    for mut g in by_g {
                        g.sort_by(|&a, &b| topk_cmp(a, b, desc, &mut key_of, &mut ka, &mut kb));
                        g.truncate(k);
                        for (v, id) in g {
                            exp_step.push((id, v));
                        }
                    }
                    exp_step.sort_unstable_by_key(|&(id, _)| id);
                }
                expected
            };

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(8)
            .build()
            .unwrap();
        pool.install(|| {
            let (total, num_groups) = (16_384usize, 4u32);
            let (bps, mem_limit) = (12 << 10, 8 << 20); // 12 KiB/series, 8 MiB tight cap

            // Prove that static wide waves WOULD fail with SelectionLimit::Memory:
            // static_chunk = 1024 -> even a single static morsel is 12 MiB > 8 MiB (and 8-wide wave is 96 MiB).
            let (base_chunk, parallel) = morsel_schedule(
                total,
                4,
                crate::value::WindowOp::VectorSelector {
                    lookback_ms: 300_000,
                },
                1,
            );
            assert!(parallel);
            let (static_chunk, static_per_super) =
                fused_morsel_wave_plan(total, 4, base_chunk, parallel, 8, mem_limit);
            assert_eq!((static_chunk, static_per_super), (1024, 8));
            assert!(static_chunk * bps > mem_limit);
            {
                let static_db = MockBudgetDb::new(total, num_groups, bps, mem_limit);
                let src = MockMorselSource { db: &static_db };
                let dummy_req = crate::value::WindowMorselReq {
                    op: crate::value::WindowOp::VectorSelector {
                        lookback_ms: 300_000,
                    },
                    grid: StepGrid::instant(1_000_000),
                    window_ms: 300_000,
                    offset_ms: 0,
                    pinned_ts: None,
                    lookback_ms: 300_000,
                    anchored: false,
                    smoothed: false,
                    use_start_timestamps: false,
                    stats_hint_mode: false,
                    collect_stats: false,
                    arg_pos: 0,
                    param_pos: 0,
                    step_params: None,
                };
                let err = src
                    .eval_window_morsel(0..static_chunk, &dummy_req)
                    .err()
                    .expect("static wide morsel must fail under tight memory budget");
                assert!(
                    err.to_string().contains("SelectionLimit::Memory"),
                    "unexpected error: {err}"
                );
            }

            // Now prove adaptive `eval_fused_morsel_topk` succeeds across all combinations:
            // topk & bottomk, single-step & multi-step, ungrouped & `by (grp)`.
            let cases = [
                ("topk(3, m)", true, 3usize, false, 1usize),
                ("bottomk(3, m)", false, 3, false, 1),
                ("topk(3, m)", true, 3, false, 4),
                ("bottomk(3, m)", false, 3, false, 4),
                ("topk by (grp) (2, m)", true, 2, true, 1),
                ("bottomk by (grp) (2, m)", false, 2, true, 1),
                ("topk by (grp) (2, m)", true, 2, true, 4),
                ("bottomk by (grp) (2, m)", false, 2, true, 4),
            ];
            for (expr_str, desc, k, grouped, steps) in cases {
                let db = MockBudgetDb::new(total, num_groups, bps, mem_limit);
                let grid = if steps == 1 {
                    StepGrid::instant(1_000_000)
                } else {
                    StepGrid::range(1_000_000, 1_000_000 + ((steps as i64) - 1) * 60_000, 60_000)
                };
                let expr = parse_expr(expr_str).unwrap();
                let Expr::Aggregate {
                    op,
                    expr: inner,
                    param,
                    grouping,
                    without,
                    pos,
                } = &expr
                else {
                    panic!("expected aggregate expr");
                };
                let mut ev = Evaluator {
                    db: &db,
                    start_ms: grid.start_ms,
                    end_ms: grid.end_ms,
                    lookback_ms: 300_000,
                    use_start_timestamps: false,
                    deadline: Instant::now() + Duration::from_secs(30),
                    counts: EvalCounters::default(),
                    stats_hint_mode: false,
                    collect_stats: true,
                    allow_cluster_sub_pushdown: false,
                    annos: Annotations::default(),
                };
                let EvalBatchOut::Batch(batch) = ev
                    .eval_batch_aggregate(*op, inner, param.as_deref(), grouping, *without, *pos, grid)
                    .unwrap_or_else(|e| panic!("{expr_str} (steps={steps}) failed: {e}"))
                else {
                    panic!("expected batch output");
                };

                assert_eq!(
                    db.first_morsel_len.load(Relaxed),
                    64,
                    "{expr_str} (steps={steps}): Wave-1 must probe at 64 series/morsel"
                );
                assert!(
                    db.max_morsel_len.load(Relaxed) < static_chunk,
                    "{expr_str} (steps={steps}): adapted morsel {} must stay below static {static_chunk}",
                    db.max_morsel_len.load(Relaxed)
                );
                assert!(
                    db.peak_live_bytes.load(Relaxed) <= mem_limit,
                    "{expr_str} (steps={steps}): peak memory {} exceeded {mem_limit}",
                    db.peak_live_bytes.load(Relaxed)
                );
                assert!(
                    db.live_bytes.load(Relaxed) < 64 << 10,
                    "{expr_str} (steps={steps}): transient morsel bytes leaked (live={})",
                    db.live_bytes.load(Relaxed)
                );
                assert_eq!(ev.counts.series_touched, total);

                // Verify bit-exact parity against brute-force reference oracle at every step.
                let expected = reference(total, num_groups, steps, desc, k, grouped);
                for (step, exp_step) in expected.iter().enumerate() {
                    let mut got: Vec<(u32, f64)> = batch
                        .keys
                        .iter()
                        .enumerate()
                        .filter_map(|(si, key)| {
                            let SeriesKey::Storage { id, .. } = *key else {
                                panic!("expected storage key");
                            };
                            batch.values.value_at(si, step).map(|v| (id, v))
                        })
                        .collect();
                    got.sort_unstable_by_key(|&(id, _)| id);
                    assert_eq!(
                        got.len(),
                        exp_step.len(),
                        "{expr_str} step={step}: count mismatch"
                    );
                    for (&(gid, gv), &(eid, ev_f)) in got.iter().zip(exp_step.iter()) {
                        assert_eq!(gid, eid, "{expr_str} step={step}: winning id mismatch");
                        assert_eq!(
                            gv.to_bits(),
                            ev_f.to_bits(),
                            "{expr_str} step={step}: value bit mismatch"
                        );
                    }
                }
            }

            // Also verify the parallel-adapted regime (cur_per_super == 8, 64 <= cur_chunk < static_chunk):
            // 32_768 series, 4 KiB/series, 16 MiB cap -> static 8*2048*4 KiB = 64 MiB > 16 MiB;
            // Wave 1 probes at 64 (2 MiB), Wave 2+ adapts to ~170 series/morsel * 8 threads (~5.3 MiB <= 16 MiB).
            let db_par = MockBudgetDb::new(32_768, num_groups, 4 << 10, 16 << 20);
            let grid = StepGrid::range(1_000_000, 1_180_000, 60_000);
            let expr = parse_expr("topk by (grp) (2, m)").unwrap();
            let Expr::Aggregate {
                op,
                expr: inner,
                param,
                grouping,
                without,
                pos,
            } = &expr
            else {
                panic!("expected aggregate expr");
            };
            let mut ev = Evaluator {
                db: &db_par,
                start_ms: grid.start_ms,
                end_ms: grid.end_ms,
                lookback_ms: 300_000,
                use_start_timestamps: false,
                deadline: Instant::now() + Duration::from_secs(30),
                counts: EvalCounters::default(),
                stats_hint_mode: false,
                collect_stats: false,
                allow_cluster_sub_pushdown: false,
                annos: Annotations::default(),
            };
            let EvalBatchOut::Batch(batch) = ev
                .eval_batch_aggregate(*op, inner, param.as_deref(), grouping, *without, *pos, grid)
                .expect("parallel-adapted fused topk must succeed")
            else {
                panic!("expected batch output");
            };
            assert_eq!(db_par.first_morsel_len.load(Relaxed), 64);
            assert!((100..512).contains(&db_par.max_morsel_len.load(Relaxed)));
            assert!(db_par.peak_live_bytes.load(Relaxed) <= 16 << 20);
            let expected = reference(32_768, num_groups, 4, true, 2, true);
            for (step, exp_step) in expected.iter().enumerate() {
                let mut got: Vec<(u32, f64)> = batch
                    .keys
                    .iter()
                    .enumerate()
                    .filter_map(|(si, key)| {
                        let SeriesKey::Storage { id, .. } = *key else {
                            panic!("expected storage key");
                        };
                        batch.values.value_at(si, step).map(|v| (id, v))
                    })
                    .collect();
                got.sort_unstable_by_key(|&(id, _)| id);
                assert_eq!(got.len(), exp_step.len());
                for (&(gid, gv), &(eid, ev_f)) in got.iter().zip(exp_step.iter()) {
                    assert_eq!(gid, eid);
                    assert_eq!(gv.to_bits(), ev_f.to_bits());
                }
            }
        });
    }
}

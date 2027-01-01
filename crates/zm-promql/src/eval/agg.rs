//! Unified streaming morsel & batch `HashAggregate`, `O(N log K)` `TopK`/`BottomK`, and `count_values`.
use super::{
    EvalError, Evaluator,
    batch::{
        EvalBatchOut, KeyInterner, RowAcc, SeriesBatch, group_storage_ids, hist_map_of,
        sorted_by_cols, warn_quantile_source,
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
        Annotations, BatchValues, HPoint, KeyArena, MorselEval, MorselSource, NORMAL_NAN_BITS,
        ScalarSource, SeriesKey, StepGrid, canonical_label, canonical_set_label, cmp_prom_float,
        go_quote_bytes,
    },
};
use hashbrown::HashMap;
use rayon::prelude::*;
use std::{cmp::Ordering, collections::BinaryHeap};
use zm_core::kernel::steps::Slot;

const WAVE_MEM_CAP_BYTES: usize = 64 << 20;
const WAVE_BYTES_PER_POINT: usize = 12;
const WAVE_MIN_PARALLEL_CHUNK: usize = 512;
const WAVE_MAX_PER_SUPER: usize = 256;

/// Compute `(chunk_size, per_super)` for fused morsel aggregation:
/// - Derives a safe wave point budget from `query_memory_bytes / 4` (capped at 64 MiB).
/// - When `parallel`, ensures `per_super >= threads` by smoothly shrinking `chunk_size`
///   (down to `WAVE_MIN_PARALLEL_CHUNK = 512`) if `threads * base_chunk * steps` exceeds
///   the wave point budget.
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
    let max_super = WAVE_MAX_PER_SUPER.max(t);
    let per_super = if fit >= t {
        let capped = fit.min(max_super);
        let mult = (capped / t).max(1) * t;
        mult.min(total_morsels.max(t))
    } else {
        fit.min(total_morsels).max(1)
    };
    (chunk, per_super)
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
        mname: &str,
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
            let qn = go_quote_bytes(mname.as_bytes());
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

enum AggState {
    Fast(Vec<FastFloatGroup>),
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
        } else {
            Self::Gen(Vec::new())
        }
    }
    fn ensure_len(&mut self, target: usize, steps: usize) {
        match self {
            Self::Fast(fg) => fg.resize_with(target.max(fg.len()), || FastFloatGroup::new(steps)),
            Self::Gen(gg) => gg.resize_with(target.max(gg.len()), || {
                (0..steps).map(|_| StepAcc::default()).collect()
            }),
        }
    }
    fn promote_to_gen(&mut self, op: AggOp) {
        if let Self::Fast(fg) = self {
            *self = Self::Gen(fg.drain(..).map(|g| g.into_step_accs(op)).collect());
        }
    }
    fn fold_pure_float(
        &mut self,
        op: AggOp,
        steps: usize,
        parallel: bool,
        slices: &[(&BatchValues, &[usize], bool)],
    ) {
        if matches!(self, Self::Fast(_)) && slices.iter().any(|&(_, _, safe)| !safe) {
            self.promote_to_gen(op);
        }
        let total_rows: usize = slices.iter().map(|(_, gm, _)| gm.len()).sum();
        let ng = match self {
            Self::Fast(v) => v.len(),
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
        for &(vals, gm, _) in slices {
            for (si, &gi) in gm.iter().enumerate() {
                match self {
                    Self::Fast(fg) => fg[gi].fold_values(op, vals, si),
                    Self::Gen(gg) => {
                        vals.for_each_present(si, |s, v| gg[gi][s as usize].push_float(op, v))
                    }
                }
            }
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn fold_mixed(
        &mut self,
        op: AggOp,
        values: &BatchValues,
        hists: &Option<crate::value::HistOverlay>,
        sg: &[usize],
        pos: usize,
        annos: &mut Annotations,
        mut name_of: impl FnMut(usize) -> String,
    ) {
        let Self::Gen(gg) = self else { return };
        let hm = hist_map_of(hists);
        for (si, &gi) in sg.iter().enumerate() {
            values.for_each_present(si, |s, v| gg[gi][s as usize].push_float(op, v));
            if let Some(&hi) = hm.get(&si)
                && let Some(ov) = hists
            {
                let mname = name_of(si);
                ov[hi].1.iter().for_each(|&(s, ref hp)| {
                    gg[gi][s as usize].push_hist(op, &hp.hist, &mname, pos, annos)
                });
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
            Self::Gen(mut gg) => {
                let ng = gg.len();
                let fin = |(gi, gs): (usize, &mut Vec<StepAcc>)| {
                    let mut a = Annotations::default();
                    let mut fr = Vec::new();
                    let mut hr = Vec::new();
                    for (s, acc) in gs.iter_mut().enumerate() {
                        match acc.finish(op, agg.q.at(s), agg.pos, &mut a) {
                            Some(FinishedVal::Float(v)) => fr.push((s as u32, v)),
                            Some(FinishedVal::Hist(hist)) => {
                                hr.push((s as u32, HPoint::at(grid.ts(s), hist)))
                            }
                            None => {}
                        }
                    }
                    (gi, fr, hr, a)
                };
                let par = (op == AggOp::Quantile && ng >= 2 && ng * steps >= 256)
                    || (ng >= 4 && ng * steps >= 1_024);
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

struct AggSpec<'a> {
    op: AggOp,
    q: ScalarSource<'a>,
    grouping: &'a [String],
    without: bool,
    pos: usize,
}

struct HeapCand {
    val: f64,
    key: Vec<u8>,
    desc: bool,
}
impl PartialEq for HeapCand {
    fn eq(&self, o: &Self) -> bool {
        self.val.to_bits() == o.val.to_bits() && self.key == o.key
    }
}
impl Eq for HeapCand {}
impl PartialOrd for HeapCand {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for HeapCand {
    fn cmp(&self, o: &Self) -> Ordering {
        cmp_prom_float(self.val, o.val, self.desc)
            .then_with(|| compare_canonical_keys(&self.key, &o.key))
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

        if !matches!(op, AggOp::CountValues | AggOp::Topk | AggOp::Bottomk)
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
                let can_fuse = !self.collect_stats
                    && !source.has_derived()
                    && (scan_op.keeps_name()
                        || (source.exact_single_metric_name().is_some()
                            && !source.catalog().catalog_has_metadata_labels()));
                if can_fuse {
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
            let mut kbuf = Vec::new();
            state.fold_mixed(
                op,
                &child.values,
                &child.histograms,
                &sg,
                agg.pos,
                &mut self.annos,
                |si| {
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
        self.counts.series_touched += total;
        if total == 0 {
            self.db.record_columnar_scan(0, hi, true, false);
            return Ok(SeriesBatch::empty(grid));
        }
        let (base_chunk, parallel) =
            morsel_schedule(total, steps, req.op, self.db.active_concurrency());
        let (chunk_size, per_super) = fused_morsel_wave_plan(
            total,
            steps,
            base_chunk,
            parallel,
            rayon::current_num_threads(),
            self.db.query_memory_bytes(),
        );
        let catalog = source.catalog();
        let sorted_by = sorted_by_cols(agg.grouping, agg.without, !req.op.keeps_name());
        let all_ranges: Vec<_> = (0..total)
            .step_by(chunk_size)
            .map(|s| s..(s + chunk_size).min(total))
            .collect();
        let prep = |r: &std::ops::Range<usize>| -> Result<(MorselEval, KeyArena, Vec<u32>, Vec<String>), EvalError> {
            let m = source.eval_window_morsel(r.clone(), req).map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let nc = if spec.op.is_counter_rate() && m.stats.used_float_spans && !m.active_ids.is_empty() && source.exact_single_metric_name().is_none() {
                catalog.collect_non_counter_names(&m.active_ids)
            } else {
                Vec::new()
            };
            let (ga, sg) = group_storage_ids(&m.active_ids, agg.grouping, &sorted_by, agg.without, catalog)?;
            Ok((m, ga, sg, nc))
        };

        let mut gm = KeyInterner::with_capacity(32, 1024);
        let mut state = AggState::new(agg.op, true);
        let (mut total_active, mut any_spans, mut any_fb, mut warned) =
            (0usize, false, false, false);
        let base_samples = self.counts.samples_used;

        for super_slice in all_ranges.chunks(per_super) {
            self.check()?;
            let mut prepared: Vec<_> = if parallel {
                super_slice.par_iter().map(prep).collect::<Result<_, _>>()?
            } else {
                super_slice.iter().map(prep).collect::<Result<_, _>>()?
            };
            let (mut super_active, mut any_hist) = (0usize, false);
            let mut global_sgs = Vec::with_capacity(prepared.len());
            for (m, ga, sg, nc) in &mut prepared {
                total_active += m.active_ids.len();
                super_active += m.active_ids.len();
                any_spans |= m.stats.used_float_spans;
                any_fb |= m.stats.fell_back;
                self.counts.total_queryable += m.stats.total_queryable;
                self.counts.samples_read += m.stats.samples_read;
                self.counts.peak_samples = self
                    .counts
                    .peak_samples
                    .max(base_samples.saturating_add(m.stats.max_win_samples));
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
            if super_active == 0 {
                continue;
            }
            if any_hist {
                state.promote_to_gen(agg.op);
            }
            state.ensure_len(gm.arena.len(), steps);
            if !any_hist {
                let slices: Vec<_> = prepared
                    .iter()
                    .zip(&global_sgs)
                    .map(|((m, _, _, _), gs)| (&m.values, gs.as_slice(), m.all_safe_finite))
                    .collect();
                state.fold_pure_float(agg.op, steps, parallel, &slices);
            } else {
                for ((m, _, _, _), gs) in prepared.iter().zip(&global_sgs) {
                    state.fold_mixed(
                        agg.op,
                        &m.values,
                        &m.histograms,
                        gs,
                        agg.pos,
                        &mut self.annos,
                        |si| catalog.label_of(m.active_ids[si], "__name__"),
                    );
                }
            }
        }
        self.db
            .record_columnar_scan(total_active, hi, any_spans && !any_fb, any_fb);
        Ok(state.finish(grid, agg, gm.arena, &mut self.annos))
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
        let mut heaps: Vec<Vec<BinaryHeap<HeapCand>>> = (0..gm.arena.len())
            .map(|_| {
                (0..steps)
                    .map(|s| BinaryHeap::with_capacity(ks[s].min(64) + 1))
                    .collect()
            })
            .collect();
        let mut scratch = Vec::with_capacity(128);
        for (si, &gi) in sg.iter().enumerate() {
            child.values.for_each_present(si, |sidx, val| {
                let (s, k) = (sidx as usize, ks[sidx as usize]);
                if k == 0 {
                    return;
                }
                let heap = &mut heaps[gi][s];
                let replace = heap.len() < k || {
                    let w = heap.peek().unwrap();
                    match cmp_prom_float(val, w.val, desc) {
                        Ordering::Less => true,
                        Ordering::Equal => {
                            compare_canonical_keys(
                                child.key_bytes(si, catalog, &mut scratch),
                                &w.key,
                            ) == Ordering::Less
                        }
                        Ordering::Greater => false,
                    }
                };
                if replace {
                    if heap.len() >= k {
                        heap.pop();
                    }
                    heap.push(HeapCand {
                        val,
                        key: child.key_bytes(si, catalog, &mut scratch).to_vec(),
                        desc,
                    });
                }
            });
        }
        let mut out_map = KeyInterner::with_capacity(32, 1024);
        let mut out_rows = Vec::<Vec<(u32, f64)>>::new();
        for g_heaps in heaps {
            for (step, heap) in g_heaps.into_iter().enumerate() {
                let mut ws = heap.into_vec();
                if steps == 1 {
                    ws.sort();
                }
                for w in ws {
                    let (si, is_new) = out_map.intern(&w.key);
                    if is_new {
                        out_rows.push(Vec::with_capacity(steps.min(64)));
                    }
                    out_rows[si].push((step as u32, w.val));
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
}

//! Unified `StepScan` physical operator, anchored/smoothed window bounds, and instant `MatrixSelector`.
use super::{
    EvalError, Evaluator,
    batch::{
        BatchPacker, EvalBatchOut, RowAcc, SeriesBatch, check_sample_limit, hist_overlay_samples,
    },
    map_select_error,
    pointwise::{batch_step_presence, build_absent_batch},
    unwrap_parens,
};
use crate::{
    ast::{Expr, MatrixSelector, UnaryOp, VectorSelector},
    functions::{
        BorrowedRangeScratch, SeriesWindowOut, eval_series_window_slice,
        maybe_warn_not_counter_name, pick_or_interpolate_edge,
    },
    histogram::CounterResetHint,
    matcher::CompiledSelector,
    options::SAMPLE_LIMIT,
    value::{
        Annotations, FPoint, HPoint, HistOverlay, KeyArena, MorselEval, MorselSource,
        SelectedSeries, Series, SeriesKey, StepGrid, WindowMorselReq, WindowOp,
        canonical_from_labels, is_stale_nan,
    },
};
use rayon::prelude::*;
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Instant,
};

pub(super) struct ScanSpec<'a> {
    pub vs: &'a VectorSelector,
    pub op: WindowOp,
    pub window_ms: i64,
    pub arg_pos: usize,
    pub param_pos: usize,
    pub param_expr: Option<&'a Expr>,
    pub raw_args: &'a [Expr],
    pub is_absent_over_time: bool,
}

pub fn matrix_window_bounds<T>(
    slice: &[T],
    ts_of: impl Fn(&T) -> i64,
    range_start: i64,
    eval_ts: i64,
    lookback_ms: i64,
    anchored: bool,
    smoothed: bool,
) -> (usize, usize) {
    let hi_le = slice.partition_point(|p| ts_of(p) <= eval_ts);
    if !(anchored || smoothed) {
        return (slice.partition_point(|p| ts_of(p) <= range_start), hi_le);
    }
    let min_i = slice.partition_point(|p| ts_of(p) <= range_start.saturating_sub(lookback_ms));
    let first = slice
        .partition_point(|p| ts_of(p) <= range_start)
        .saturating_sub(1)
        .max(min_i);
    let last = if smoothed {
        let max_i = slice.partition_point(|p| ts_of(p) <= eval_ts.saturating_add(lookback_ms));
        (slice.partition_point(|p| ts_of(p) < eval_ts) + 1).min(max_i)
    } else {
        hi_le
    };
    (first.min(last), last)
}

pub(super) fn unwrap_const_scalar(expr: &Expr) -> Option<f64> {
    match unwrap_parens(expr) {
        Expr::NumberLiteral(v, _) => Some(*v),
        Expr::Unary { op, expr, .. } => {
            unwrap_const_scalar(expr).map(|v| if *op == UnaryOp::Sub { -v } else { v })
        }
        _ => None,
    }
}

pub(super) fn extract_scan_spec<'a>(
    expr: &'a Expr,
    lookback_ms: i64,
) -> Result<Option<ScanSpec<'a>>, EvalError> {
    let simple = |vs: &'a VectorSelector, op, pos, raw_args: &'a [Expr]| ScanSpec {
        vs,
        op,
        window_ms: lookback_ms,
        arg_pos: pos,
        param_pos: pos,
        param_expr: None,
        raw_args,
        is_absent_over_time: false,
    };
    let Expr::Call { func, args, .. } = unwrap_parens(expr) else {
        return Ok(match unwrap_parens(expr) {
            Expr::VectorSelector(vs) => Some(simple(
                vs,
                WindowOp::VectorSelector { lookback_ms },
                vs.pos,
                &[],
            )),
            _ => None,
        });
    };
    if func == "timestamp" && args.len() == 1 {
        let Expr::VectorSelector(vs) = unwrap_parens(&args[0]) else {
            return Ok(None);
        };
        return Ok(Some(simple(
            vs,
            WindowOp::Timestamp { lookback_ms },
            args[0].pos(),
            args,
        )));
    }
    let (mut m_idx, mut s_idx) = (None, None);
    for (i, a) in args.iter().enumerate() {
        let slot = if matches!(unwrap_parens(a), Expr::MatrixSelector(_)) {
            &mut m_idx
        } else {
            &mut s_idx
        };
        if slot.replace(i).is_some() {
            return Ok(None);
        }
    }
    let Some(Expr::MatrixSelector(ms)) = m_idx.map(|i| unwrap_parens(&args[i])) else {
        return Ok(None);
    };
    let m_idx = m_idx.unwrap();
    if ms.vector.smoothed && !matches!(func.as_str(), "delta" | "increase" | "rate") {
        return Err(EvalError::Execution(format!(
            "smoothed modifier can only be used with: delta, increase, rate - not with {func}"
        )));
    }
    if ms.vector.anchored
        && !matches!(
            func.as_str(),
            "changes" | "delta" | "increase" | "rate" | "resets"
        )
    {
        return Err(EvalError::Execution(format!(
            "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {func}"
        )));
    }
    let is_absent = func == "absent_over_time";
    let cval = s_idx.and_then(|si| unwrap_const_scalar(&args[si]));
    let op = if is_absent {
        WindowOp::PresentOverTime
    } else if let Some(op) = WindowOp::from_matrix_func(func, cval) {
        op
    } else {
        return Ok(None);
    };
    let param_expr = (!is_absent)
        .then_some(s_idx)
        .flatten()
        .filter(|_| cval.is_none())
        .map(|si| &args[si]);
    let arg_pos = args[m_idx].pos();
    let param_pos = s_idx.map_or(arg_pos, |si| args[si].pos());
    Ok(Some(ScanSpec {
        vs: &ms.vector,
        op,
        window_ms: ms.range_ms,
        arg_pos,
        param_pos,
        param_expr,
        raw_args: args,
        is_absent_over_time: is_absent,
    }))
}

#[inline]
pub(super) fn build_morsel_req(
    eval: &Evaluator<'_>,
    spec: &ScanSpec<'_>,
    grid: StepGrid,
    op: WindowOp,
    step_params: Option<Vec<f64>>,
) -> WindowMorselReq {
    let vs = spec.vs;
    WindowMorselReq {
        op,
        grid,
        window_ms: spec.window_ms,
        offset_ms: vs.offset_ms,
        pinned_ts: eval.resolve_at_opt(vs.timestamp_ms, vs.start_or_end),
        lookback_ms: eval.lookback_ms,
        anchored: vs.anchored,
        smoothed: vs.smoothed,
        use_start_timestamps: eval.use_start_timestamps,
        stats_hint_mode: eval.stats_hint_mode,
        collect_stats: eval.collect_stats,
        arg_pos: spec.arg_pos,
        param_pos: spec.param_pos,
        step_params,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn warn_morsel_non_counters(
    source: &dyn MorselSource,
    op: WindowOp,
    arg_pos: usize,
    used_spans: bool,
    active_ids: &[u32],
    precomputed: Option<&[String]>,
    warned: &mut bool,
    annos: &mut Annotations,
) {
    if !(op.is_counter_rate() && used_spans && !active_ids.is_empty()) {
        return;
    }
    if let Some(name) = source.exact_single_metric_name() {
        if !*warned {
            maybe_warn_not_counter_name(name, arg_pos, annos);
            *warned = true;
        }
    } else if let Some(names) = precomputed {
        names
            .iter()
            .for_each(|n| maybe_warn_not_counter_name(n, arg_pos, annos));
    } else {
        source
            .catalog()
            .collect_non_counter_names(active_ids)
            .iter()
            .for_each(|n| maybe_warn_not_counter_name(n, arg_pos, annos));
    }
}

const MORSEL_TARGET_POINTS: usize = 262_144;
const MORSEL_HEAVY_TARGET_POINTS: usize = 65_536;
const MORSEL_MAX_SERIES: usize = 32_768;

#[inline]
pub(super) fn morsel_schedule(
    total: usize,
    steps: usize,
    op: WindowOp,
    active_conc: usize,
) -> (usize, bool) {
    morsel_schedule_for_threads(total, steps, op, active_conc, rayon::current_num_threads())
}

#[inline]
pub(super) fn morsel_schedule_for_threads(
    total: usize,
    steps: usize,
    op: WindowOp,
    active_conc: usize,
    threads: usize,
) -> (usize, bool) {
    let heavy = matches!(
        op,
        WindowOp::StddevOverTime
            | WindowOp::StdvarOverTime
            | WindowOp::QuantileOverTime(_)
            | WindowOp::Deriv
            | WindowOp::PredictLinear(_)
    );
    let steps = steps.max(1);
    let work = total.saturating_mul(steps);
    if !(active_conc <= 4
        && total >= 64
        && (total >= 2048 || work >= 8_192 || (heavy && work >= 2_048)))
    {
        return (total.max(1), false);
    }
    let t = threads.max(2);
    let min_chunk = if heavy { 64 } else { 256 };
    let target_pts = if heavy {
        MORSEL_HEAVY_TARGET_POINTS
    } else {
        MORSEL_TARGET_POINTS
    };
    let by_cores = total / t.saturating_mul(2);
    let by_steps = target_pts / steps;
    let chunk = by_cores.min(by_steps).clamp(min_chunk, MORSEL_MAX_SERIES);
    (chunk, total > chunk)
}

#[inline]
fn morsel_sample_count(m: &MorselEval) -> usize {
    m.values
        .total_points()
        .saturating_add(hist_overlay_samples(&m.histograms))
}

fn flatten_morsels(
    grid: StepGrid,
    mut morsels: Vec<MorselEval>,
    drop_name: bool,
    total_active: usize,
    total_pts: usize,
    any_hists: bool,
    annos: &mut Annotations,
) -> (
    Vec<SeriesKey>,
    Vec<u32>,
    crate::value::BatchValues,
    Option<HistOverlay>,
) {
    if morsels.len() == 1 {
        let m = morsels.pop().unwrap();
        annos.merge(m.annotations);
        let keys = m
            .active_ids
            .iter()
            .map(|&id| SeriesKey::Storage { id, drop_name })
            .collect();
        return (keys, m.active_ids, m.values, m.histograms);
    }
    let mut keys = Vec::with_capacity(total_active);
    let mut ids_flat = Vec::with_capacity(total_active);
    let mut hists_out = Vec::new();
    let mut packer = BatchPacker::new(grid.count, total_active, total_pts, !any_hists);
    for m in morsels {
        annos.merge(m.annotations);
        let base_si = keys.len();
        for (lsi, &id) in m.active_ids.iter().enumerate() {
            let si = keys.len();
            keys.push(SeriesKey::Storage { id, drop_name });
            ids_flat.push(id);
            m.values.for_each_present(lsi, |s, v| packer.put(si, s, v));
            packer.end_row();
        }
        if let Some(ov) = m.histograms {
            hists_out.extend(ov.into_iter().map(|(lsi, hpts)| (base_si + lsi, hpts)));
        }
    }
    let (values, _) = packer.finish();
    (
        keys,
        ids_flat,
        values,
        (!hists_out.is_empty()).then_some(hists_out),
    )
}

fn extend_direct_matrix(
    mat: &mut Vec<Series>,
    mint: i64,
    maxt: i64,
    lb_ms: i64,
    smoothed: bool,
    use_st: bool,
) -> Result<(), EvalError> {
    let lb = mint.saturating_sub(lb_ms);
    for s in mat.iter_mut() {
        if !s.histograms.is_empty() {
            let m = if smoothed { "smoothed" } else { "anchored" };
            return Err(EvalError::Execution(format!(
                "{m} modifier is not supported with histograms"
            )));
        }
        let f = &s.floats;
        if f.is_empty() {
            continue;
        }
        let li = if smoothed {
            f.partition_point(|p| p.ts < maxt).min(f.len() - 1)
        } else {
            f.len() - 1
        };
        let fi = f.partition_point(|p| p.ts <= mint).saturating_sub(1);
        if f[li].ts <= mint {
            s.floats.clear();
            continue;
        }
        let (left, _) = pick_or_interpolate_edge(f, fi, mint, lb, smoothed, false, use_st, false);
        let (right, _) = pick_or_interpolate_edge(f, li, maxt, lb, smoothed, false, use_st, true);
        let lo = fi + usize::from(f[fi].ts <= mint);
        let hi = li + usize::from(f[li].ts < maxt);
        let mut out = Vec::with_capacity(hi.saturating_sub(lo) + 2);
        out.push(FPoint {
            ts: mint,
            val: left,
            st: 0,
        });
        if lo < hi {
            out.extend_from_slice(&f[lo..hi]);
        }
        out.push(FPoint {
            ts: maxt,
            val: right,
            st: 0,
        });
        s.floats = out;
    }
    mat.retain(|s| !s.floats.is_empty() || !s.histograms.is_empty());
    Ok(())
}

impl<'a> Evaluator<'a> {
    pub(super) fn resolve_scan_op(
        &mut self,
        spec: &ScanSpec<'_>,
        grid: StepGrid,
    ) -> Result<(WindowOp, Option<Vec<f64>>), EvalError> {
        let Some(pexpr) = spec.param_expr else {
            return Ok((spec.op, None));
        };
        match self.eval_expr_batch(pexpr, grid)? {
            EvalBatchOut::ConstScalar(v) => Ok((
                match spec.op {
                    WindowOp::PredictLinear(_) => WindowOp::PredictLinear(v),
                    WindowOp::QuantileOverTime(_) => WindowOp::QuantileOverTime(v),
                    other => other,
                },
                None,
            )),
            EvalBatchOut::StepScalar(vs) => Ok((spec.op, Some(vs))),
            EvalBatchOut::Batch(_) => Err(EvalError::Execution(
                "expected scalar parameter in window function".into(),
            )),
        }
    }

    pub(super) fn eval_batch_step_scan(
        &mut self,
        spec: &ScanSpec<'_>,
        grid: StepGrid,
    ) -> Result<EvalBatchOut, EvalError> {
        self.check()?;
        let (op, step_params) = self.resolve_scan_op(spec, grid)?;
        let req = build_morsel_req(self, spec, grid, op, step_params);
        let (lo, hi) = req.time_bounds();
        let sel = CompiledSelector::from_matchers(spec.vs.matchers.clone())
            .map_err(|e| EvalError::BadData(e.to_string()))?;
        let batch = if let Some(src_res) = self.db.open_morsel_source(&sel, lo, hi) {
            let source = src_res.map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            self.eval_morsel_source_to_batch(&*source, spec, &req, lo, hi)?
        } else {
            let selected = self
                .db
                .select(lo, hi, &sel)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            self.counts.series_touched += selected.len();
            self.eval_selected_series_to_batch(&selected, spec, &req)?
        };
        if !spec.is_absent_over_time {
            return Ok(EvalBatchOut::Batch(batch));
        }
        Ok(EvalBatchOut::Batch(build_absent_batch(
            grid,
            &batch_step_presence(&batch),
            spec.raw_args.first(),
        )))
    }

    fn eval_morsel_source_to_batch(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        req: &WindowMorselReq,
        lo: i64,
        hi: i64,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, total) = (req.grid, source.total_series());
        let (chunk_size, parallel) =
            morsel_schedule(total, grid.count, req.op, self.db.active_concurrency());
        let ranges: Vec<_> = (0..total)
            .step_by(chunk_size)
            .map(|s| s..(s + chunk_size).min(total))
            .collect();
        let base_samples = self.counts.samples_used;
        let live_samples = AtomicUsize::new(base_samples);
        let limit_hit = AtomicBool::new(false);
        let run_one = |r: &std::ops::Range<usize>| -> Result<MorselEval, EvalError> {
            if limit_hit.load(Ordering::Relaxed) {
                check_sample_limit(SAMPLE_LIMIT + 1)?;
            }
            let m = source
                .eval_window_morsel(r.clone(), req)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let added = morsel_sample_count(&m);
            let after = live_samples
                .fetch_add(added, Ordering::Relaxed)
                .saturating_add(added);
            if after.saturating_add(m.stats.max_win_samples) > SAMPLE_LIMIT {
                limit_hit.store(true, Ordering::Relaxed);
                check_sample_limit(SAMPLE_LIMIT + 1)?;
            }
            Ok(m)
        };
        let wave_size = rayon::current_num_threads().max(16);
        let mut morsels = Vec::with_capacity(ranges.len());
        for wave in ranges.chunks(wave_size) {
            self.check()?;
            let mut bm: Vec<_> = if parallel {
                wave.par_iter().map(run_one).collect::<Result<_, _>>()?
            } else {
                wave.iter()
                    .map(|r| {
                        self.check()?;
                        run_one(r)
                    })
                    .collect::<Result<_, _>>()?
            };
            morsels.append(&mut bm);
        }

        let (mut total_active, mut total_pts, mut live) = (0usize, 0usize, base_samples);
        let (mut any_spans, mut any_fb, mut all_safe, mut any_hists, mut warned) =
            (false, false, true, false, false);
        for m in &morsels {
            total_active += m.active_ids.len();
            total_pts += m.values.total_points();
            any_spans |= m.stats.used_float_spans;
            any_fb |= m.stats.fell_back;
            all_safe &= m.all_safe_finite;
            any_hists |= m.histograms.as_ref().is_some_and(|h| !h.is_empty());
            self.counts.series_touched += m.stats.series_touched;
            self.counts.total_queryable += m.stats.total_queryable;
            self.counts.samples_read += m.stats.samples_read;
            let cur_peak = live.saturating_add(m.stats.peak_samples.max(m.stats.max_win_samples));
            self.counts.peak_samples = self.counts.peak_samples.max(cur_peak);
            check_sample_limit(cur_peak)?;
            live = live.saturating_add(morsel_sample_count(m));
            warn_morsel_non_counters(
                source,
                req.op,
                spec.arg_pos,
                m.stats.used_float_spans,
                &m.active_ids,
                None,
                &mut warned,
                &mut self.annos,
            );
        }
        let drop_name = !req.op.keeps_name();
        let (keys, ids_flat, values, histograms) = flatten_morsels(
            grid,
            morsels,
            drop_name,
            total_active,
            total_pts,
            any_hists,
            &mut self.annos,
        );
        self.db.record_columnar_scan(
            total_active,
            hi,
            any_spans && !any_fb && !source.has_derived(),
            any_fb,
        );
        let unique = !drop_name
            || (source.exact_single_metric_name().is_some()
                && !source.catalog().has_any_metadata_labels(&ids_flat));
        let mut batch = SeriesBatch {
            grid,
            keys,
            arena: KeyArena::default(),
            values,
            histograms,
            keys_guaranteed_unique: unique,
            all_safe_finite: all_safe,
        };
        if source.has_derived() {
            let derived = source
                .derived_series(lo, hi)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            if !derived.is_empty() {
                let db_batch = self.eval_selected_series_to_batch(&derived, spec, req)?;
                batch = concat_batches(batch, db_batch);
            }
        }
        if !batch.keys_guaranteed_unique && !spec.is_absent_over_time {
            batch.merge_same_key(Some(source.catalog()))?;
        }
        Ok(batch)
    }

    pub(super) fn eval_selected_series_to_batch(
        &mut self,
        selected: &[SelectedSeries],
        spec: &ScanSpec<'_>,
        req: &WindowMorselReq,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = req.grid;
        if selected.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }
        let (drop_name, db, deadline, base_samples) = (
            !req.op.keeps_name(),
            self.db,
            self.deadline,
            self.counts.samples_used,
        );
        let live_samples = AtomicUsize::new(base_samples);
        let out_sz = |o: &SeriesWindowOut| {
            o.f_out.len()
                + o.h_out
                    .iter()
                    .map(|(_, h)| h.hist.sample_size())
                    .sum::<usize>()
        };
        let eval_one =
            |(si, s): (usize, &SelectedSeries)| -> Result<(usize, SeriesWindowOut), EvalError> {
                let mut out = SeriesWindowOut::with_capacity(grid.count);
                let mut scratch = BorrowedRangeScratch::default();
                let mut check_fn = || -> anyhow::Result<()> {
                    anyhow::ensure!(!db.is_cancelled(), "query was canceled");
                    anyhow::ensure!(Instant::now() < deadline, "query timed out");
                    Ok(())
                };
                eval_series_window_slice(
                    &s.floats,
                    &s.histograms,
                    req,
                    &mut || s.metric.get("__name__").to_owned(),
                    &mut scratch,
                    &mut out,
                    &mut check_fn,
                )
                .map_err(|e| map_select_error(e, db.is_cancelled()))?;
                let added = out_sz(&out);
                let after = live_samples
                    .fetch_add(added, Ordering::Relaxed)
                    .saturating_add(added);
                check_sample_limit(after.saturating_add(out.max_win))?;
                Ok((si, out))
            };
        let outcomes: Vec<_> =
            if selected.len() >= 16 && selected.len().saturating_mul(grid.count) >= 2048 {
                selected
                    .par_iter()
                    .enumerate()
                    .map(eval_one)
                    .collect::<Result<_, _>>()?
            } else {
                selected
                    .iter()
                    .enumerate()
                    .map(eval_one)
                    .collect::<Result<_, _>>()?
            };
        let mut acc = RowAcc::with_cap(outcomes.len());
        let mut arena = KeyArena::with_capacity(outcomes.len(), outcomes.len() * 64);
        let mut kbuf = Vec::with_capacity(128);
        let mut accum = 0usize;
        for (si, out) in outcomes {
            let added = out_sz(&out);
            let peak = base_samples
                .saturating_add(accum)
                .saturating_add(out.max_win.max(added));
            self.counts.peak_samples = self.counts.peak_samples.max(peak);
            check_sample_limit(peak)?;
            self.counts.total_queryable += out.total_queryable;
            self.counts.samples_read += out.samples_read;
            self.annos.merge(out.annos);
            if added > 0 {
                accum = accum.saturating_add(added);
                let metric = if drop_name {
                    selected[si].metric.drop_name()
                } else {
                    selected[si].metric.clone()
                };
                kbuf.clear();
                canonical_from_labels(&metric, &mut kbuf);
                acc.push(SeriesKey::Derived(arena.push(&kbuf)), out.f_out, out.h_out);
            }
        }
        let mut batch = acc.finish(grid, arena, false);
        if !spec.is_absent_over_time {
            batch.merge_same_key(None)?;
        }
        Ok(batch)
    }

    pub(super) fn eval_direct_matrix_selector(
        &mut self,
        ms: &MatrixSelector,
        ts: i64,
    ) -> Result<Vec<Series>, EvalError> {
        let vs = &ms.vector;
        let eval_ts = self
            .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
            .saturating_sub(vs.offset_ms);
        let range_start = eval_ts.saturating_sub(ms.range_ms);
        let lo = range_start.saturating_sub(if vs.anchored || vs.smoothed {
            self.lookback_ms
        } else {
            0
        });
        let hi = if vs.smoothed {
            eval_ts.saturating_add(self.lookback_ms)
        } else {
            eval_ts
        };
        let sel = CompiledSelector::from_matchers(vs.matchers.clone())
            .map_err(|e| EvalError::BadData(e.to_string()))?;
        let selected = self
            .db
            .select(lo, hi, &sel)
            .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
        self.counts.series_touched += selected.len();

        let mut out = Vec::with_capacity(selected.len());
        let mut live = self.counts.samples_used;
        for s in selected {
            self.check()?;
            let (fl, fh) = matrix_window_bounds(
                &s.floats,
                |p| p.ts,
                range_start,
                eval_ts,
                self.lookback_ms,
                vs.anchored,
                vs.smoothed,
            );
            let floats: Vec<FPoint> = s.floats[fl..fh]
                .iter()
                .copied()
                .filter(|p| !is_stale_nan(p.val))
                .collect();
            let (hl, hh) = matrix_window_bounds(
                &s.histograms,
                |p| p.ts,
                range_start,
                eval_ts,
                self.lookback_ms,
                vs.anchored,
                vs.smoothed,
            );
            let histograms: Vec<HPoint> = s.histograms[hl..hh]
                .iter()
                .filter(|p| !p.hist.is_stale())
                .map(|p| {
                    let mut hp = p.clone();
                    if self.stats_hint_mode
                        && hp.reset_from_prior
                        && hp.hist.counter_reset_hint == CounterResetHint::Unknown
                    {
                        hp.hist.counter_reset_hint = CounterResetHint::CounterReset;
                    }
                    hp
                })
                .collect();
            let win = floats.len()
                + histograms
                    .iter()
                    .map(|h| h.hist.sample_size())
                    .sum::<usize>();
            if win > 0 {
                live = live.saturating_add(win);
                self.counts.peak_samples = self.counts.peak_samples.max(live);
                check_sample_limit(self.counts.peak_samples)?;
                self.counts.total_queryable += win;
                self.counts.samples_read += win;
                out.push(Series {
                    metric: s.metric,
                    floats,
                    histograms,
                });
            }
        }
        self.counts.samples_used = live;
        if vs.anchored || vs.smoothed {
            extend_direct_matrix(
                &mut out,
                range_start,
                eval_ts,
                self.lookback_ms,
                vs.smoothed,
                self.use_start_timestamps,
            )?;
        }
        Ok(out)
    }
}

fn concat_batches(mut a: SeriesBatch, b: SeriesBatch) -> SeriesBatch {
    if b.is_empty() {
        return a;
    }
    if a.is_empty() {
        return b;
    }
    let (grid, total, a_len, tp) = (
        a.grid,
        a.len() + b.len(),
        a.len(),
        a.values.total_points() + b.values.total_points(),
    );
    let mut keys = Vec::with_capacity(total);
    let mut arena = KeyArena::with_capacity(
        a.arena.len() + b.arena.len(),
        a.arena.byte_len() + b.arena.byte_len(),
    );
    let mut packer = BatchPacker::new(grid.count, total, tp, false);
    for src in [&a, &b] {
        for (si, &k) in src.keys.iter().enumerate() {
            keys.push(match k {
                SeriesKey::Storage { .. } => k,
                SeriesKey::Derived(i) => SeriesKey::Derived(arena.push(src.arena.get(i))),
            });
            src.values.for_each_present(si, |s, v| packer.put(0, s, v));
            packer.end_row();
        }
    }
    let (values, _) = packer.finish();
    let mut hists = a.histograms.take().unwrap_or_default();
    if let Some(bh) = b.histograms {
        hists.extend(bh.into_iter().map(|(si, pts)| (a_len + si, pts)));
    }
    SeriesBatch {
        grid,
        keys,
        arena,
        values,
        histograms: (!hists.is_empty()).then_some(hists),
        keys_guaranteed_unique: false,
        all_safe_finite: a.all_safe_finite && b.all_safe_finite,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn morsel_schedule_scales_smoothly_beyond_16_cores_without_step_cliffs() {
        let op = WindowOp::Rate;
        // Core scaling beyond 16 threads: 64 threads produces smaller chunks than 16 threads.
        let (c16, p16) = morsel_schedule_for_threads(800_000, 1, op, 1, 16);
        let (c32, p32) = morsel_schedule_for_threads(800_000, 1, op, 1, 32);
        let (c64, p64) = morsel_schedule_for_threads(800_000, 1, op, 1, 64);
        assert!(p16 && p32 && p64);
        assert!(c16 > c32 && c32 > c64, "c16={c16} c32={c32} c64={c64}");

        // Smooth monotonic non-increasing chunk size across steps (no 5..=40 / >40 cliffs).
        let mut prev = usize::MAX;
        for steps in [1, 4, 5, 10, 30, 40, 41, 61, 121, 241] {
            let (chunk, par) = morsel_schedule_for_threads(800_000, steps, op, 1, 17);
            assert!(par);
            assert!(
                chunk <= prev,
                "chunk increased at steps={steps}: {chunk} > {prev}"
            );
            prev = chunk;
        }
        // Adjacent step counts across old cliff boundaries (4->5, 40->41) change smoothly.
        let (c40, _) = morsel_schedule_for_threads(800_000, 40, op, 1, 17);
        let (c41, _) = morsel_schedule_for_threads(800_000, 41, op, 1, 17);
        assert!(
            c40.abs_diff(c41) * 20 <= c40,
            "cliff between 40 and 41 steps: c40={c40}, c41={c41}"
        );
    }
}

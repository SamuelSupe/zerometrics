//! Single-pass unified-grid `Subquery` physical operator over `SeriesBatch`.
//! Evaluates `inner[range:step]` ONCE over the unified grid `[global_start, global_end]` at `sq_step`
//! instead of re-evaluating inner expressions per outer step (Q47: 31x -> 1x, Q48: 465x -> 1x),
//! then applies ANY outer window function in a single sliding pass!
use super::{
    EvalError, Evaluator, align_subquery_start,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit, pack_step_rows_auto},
    scan::unwrap_const_scalar,
};
use crate::{
    ast::{Expr, SubqueryExpr},
    functions::{
        BorrowedRangeScratch, FuncArg, FuncContext, FuncOut, absent_labels, eval_function,
        eval_window_float_slice,
    },
    histogram::CounterResetHint,
    options::DEFAULT_SUBQUERY_STEP_MS,
    value::{
        BatchValues, FPoint, HPoint, HistOverlay, KeyArena, Labels, SampleValue, Series, SeriesKey,
        StepGrid, WindowOp, canonical_from_labels, canonical_label,
    },
};
use hashbrown::HashMap;

const MAX_UNIFIED_SUBQUERY_STEPS: usize = 11_001;

impl<'a> Evaluator<'a> {
    /// Evaluate a range function wrapping an `Expr::Subquery` (e.g. `max_over_time(inner[30m:1m])`,
    /// `avg_over_time(inner[15m:1m])`, `rate(inner[5m:30s])`, `absent_over_time(inner[5m:1m])`).
    pub(super) fn eval_batch_subquery_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let mut sq_idx = None;
        let mut scalar_param: Option<(f64, usize)> = None;
        for (i, a) in args.iter().enumerate() {
            let mut inner = a;
            while let Expr::Paren(p, _) = inner {
                inner = p;
            }
            if matches!(inner, Expr::Subquery(_)) {
                if sq_idx.is_some() {
                    return Ok(None);
                }
                sq_idx = Some(i);
            } else if let Some(v) = unwrap_const_scalar(inner) {
                if scalar_param.is_some() {
                    return Ok(None);
                }
                scalar_param = Some((v, a.pos()));
            } else {
                return Ok(None);
            }
        }
        let Some(sq_idx) = sq_idx else {
            return Ok(None);
        };
        let mut inner_sq = &args[sq_idx];
        while let Expr::Paren(p, _) = inner_sq {
            inner_sq = p;
        }
        let Expr::Subquery(sq) = inner_sq else {
            return Ok(None);
        };

        let is_absent = func == "absent_over_time";
        let op = if is_absent {
            WindowOp::PresentOverTime
        } else {
            let Some(op) = WindowOp::from_matrix_func(func, scalar_param.map(|(v, _)| v)) else {
                return Ok(None);
            };
            op
        };
        let param_pos = scalar_param.map_or(args[sq_idx].pos(), |(_, p)| p);

        // Compute the unified inner evaluation grid covering ALL outer steps in ONE pass!
        let sq_step = if sq.step_ms > 0 {
            sq.step_ms
        } else {
            DEFAULT_SUBQUERY_STEP_MS
        };
        let pinned_end = match (sq.timestamp_ms, sq.start_or_end) {
            (Some(t), _) => Some(t.saturating_sub(sq.offset_ms)),
            (None, Some(crate::ast::StartOrEnd::Start)) => {
                Some(self.start_ms.saturating_sub(sq.offset_ms))
            }
            (None, Some(crate::ast::StartOrEnd::End)) => {
                Some(self.end_ms.saturating_sub(sq.offset_ms))
            }
            (None, None) => None,
        };
        let first_end = pinned_end.unwrap_or_else(|| grid.start_ms.saturating_sub(sq.offset_ms));
        let last_end = pinned_end.unwrap_or_else(|| grid.end_ms.saturating_sub(sq.offset_ms));
        let global_start = align_subquery_start(first_end.saturating_sub(sq.range_ms), sq_step);

        let inner_batch = if global_start > last_end {
            SeriesBatch::empty(StepGrid::instant(global_start))
        } else {
            let span = (last_end as i128) - (global_start as i128);
            let total_steps = (span / (sq_step as i128)) as usize + 1;
            let per_win_est = ((sq.range_ms / sq_step).max(0) as usize) + 2;
            let disjoint_work = grid.count.saturating_mul(per_win_est);
            if total_steps > MAX_UNIFIED_SUBQUERY_STEPS
                || (grid.count > 1 && total_steps > disjoint_work.saturating_mul(2))
            {
                return Ok(None);
            }
            let global_last = global_start + ((total_steps - 1) as i64) * sq_step;
            let inner_grid = StepGrid {
                start_ms: global_start,
                end_ms: global_last,
                step_ms: sq_step,
                count: total_steps,
            };
            match self.eval_expr_batch(&sq.expr, inner_grid)? {
                Some(EvalBatchOut::Batch(mut b)) => {
                    // Match Prometheus subquery histogram hint reset (`eval/mod.rs:514-518`).
                    if let Some(hists) = &mut b.histograms {
                        for (_, pts) in hists {
                            for (_, hp) in pts {
                                if matches!(
                                    hp.hist.counter_reset_hint,
                                    CounterResetHint::NotCounterReset
                                        | CounterResetHint::CounterReset
                                ) {
                                    hp.hist.counter_reset_hint = CounterResetHint::Unknown;
                                }
                            }
                        }
                    }
                    b
                }
                _ => return Ok(None),
            }
        };

        // `absent_over_time(subquery)`: emit 1.0 with empty labels on outer steps with zero inner points.
        if is_absent {
            let mut has_point_at_inner_step = vec![false; inner_batch.grid.count];
            for si in 0..inner_batch.len() {
                inner_batch.values.for_each_present(si, |sidx, _| {
                    has_point_at_inner_step[sidx as usize] = true;
                });
            }
            if let Some(hists) = &inner_batch.histograms {
                for (_, pts) in hists {
                    for &(sidx, _) in pts {
                        has_point_at_inner_step[sidx as usize] = true;
                    }
                }
            }
            // Prefix sum of present inner steps for O(1) window emptiness check!
            let mut prefix = vec![0usize; inner_batch.grid.count + 1];
            for (i, &h) in has_point_at_inner_step.iter().enumerate() {
                prefix[i + 1] = prefix[i] + usize::from(h);
            }
            let mut step_idx = Vec::new();
            let mut vals = Vec::new();
            for step in 0..grid.count {
                let eval_end =
                    pinned_end.unwrap_or_else(|| grid.ts(step).saturating_sub(sq.offset_ms));
                let win_start = align_subquery_start(eval_end.saturating_sub(sq.range_ms), sq_step);
                let any = if global_start > last_end || win_start > eval_end {
                    false
                } else {
                    let lo_idx = ((win_start - global_start) / sq_step).max(0) as usize;
                    let hi_idx = (((eval_end - global_start) / sq_step) + 1)
                        .clamp(0, inner_batch.grid.count as i64)
                        as usize;
                    lo_idx < hi_idx && prefix[hi_idx] > prefix[lo_idx]
                };
                if !any {
                    step_idx.push(step as u32);
                    vals.push(1.0);
                }
            }
            if step_idx.is_empty() {
                return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
            }
            let lbls = absent_labels(args.first());
            let mut kbuf = Vec::new();
            canonical_from_labels(&lbls, &mut kbuf);
            let mut arena = KeyArena::with_capacity(1, kbuf.len());
            let kidx = arena.push(&kbuf);
            let offsets = vec![0u32, step_idx.len() as u32];
            return Ok(Some(EvalBatchOut::Batch(SeriesBatch {
                grid,
                keys: vec![SeriesKey::Derived(kidx)],
                arena,
                values: BatchValues::Sparse {
                    offsets,
                    step_idx,
                    vals,
                },
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: true,
            })));
        }

        if inner_batch.is_empty() {
            return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
        }

        let catalog = self.db.catalog_view();
        let (resolved, key_map) = inner_batch.resolve_all_canonical_keys(catalog);
        let hist_map: HashMap<usize, usize> = inner_batch
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        let drop_name = !op.keeps_name();
        let mut out_arena = KeyArena::with_capacity(inner_batch.len(), resolved.byte_len());
        let mut out_keys = Vec::with_capacity(inner_batch.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(inner_batch.len());
        let mut out_hists: HistOverlay = Vec::new();

        let mut fpts_buf: Vec<FPoint> = Vec::with_capacity(inner_batch.grid.count);
        let mut scratch = BorrowedRangeScratch::default();
        let mut key_buf = Vec::with_capacity(128);
        let inner_grid = inner_batch.grid;

        for si in 0..inner_batch.len() {
            self.check()?;
            let kb = resolved.get(key_map[si]);
            let metric_name = canonical_label(kb, "__name__");
            let has_hist = hist_map.contains_key(&si);

            fpts_buf.clear();
            inner_batch.values.for_each_present(si, |sidx, v| {
                fpts_buf.push(FPoint {
                    ts: inner_grid.ts(sidx as usize),
                    val: v,
                    st: 0,
                });
            });

            if !has_hist {
                // Fast pure-float single-pass sliding window over `fpts_buf`!
                let n = fpts_buf.len();
                let mut f_lo = 0usize;
                let mut f_hi = 0usize;
                let mut warned_counter = false;
                let mut row = Vec::with_capacity(grid.count.min(256));

                for step in 0..grid.count {
                    let ts = grid.ts(step);
                    let eval_end = pinned_end.unwrap_or_else(|| ts.saturating_sub(sq.offset_ms));
                    let range_start = eval_end.saturating_sub(sq.range_ms);
                    let (lo, hi) = if pinned_end.is_none() {
                        while f_lo < n && fpts_buf[f_lo].ts <= range_start {
                            f_lo += 1;
                        }
                        if f_hi < f_lo {
                            f_hi = f_lo;
                        }
                        while f_hi < n && fpts_buf[f_hi].ts <= eval_end {
                            f_hi += 1;
                        }
                        (f_lo, f_hi)
                    } else {
                        let lo = fpts_buf.partition_point(|p| p.ts <= range_start);
                        let hi = fpts_buf.partition_point(|p| p.ts <= eval_end);
                        (lo, hi)
                    };
                    if lo == hi {
                        continue;
                    }
                    // Prometheus sets subquery `arg_pos = 0` for counter-name info annotations.
                    if let Some(v) = eval_window_float_slice(
                        op,
                        &fpts_buf[lo..hi],
                        metric_name,
                        0,
                        param_pos,
                        ts,
                        range_start,
                        eval_end,
                        self.lookback_ms,
                        false,
                        false,
                        self.use_start_timestamps,
                        &mut warned_counter,
                        &mut scratch,
                        &mut self.annos,
                    ) {
                        row.push((step as u32, v));
                    }
                }
                if !row.is_empty() {
                    key_buf.clear();
                    if drop_name {
                        crate::value::canonical_drop_name(kb, &mut key_buf);
                    } else {
                        key_buf.extend_from_slice(kb);
                    }
                    let kidx = out_arena.push(&key_buf);
                    out_keys.push(SeriesKey::Derived(kidx));
                    out_rows.push(row);
                }
            } else {
                // Series contains histograms: delegate each outer step window to exact `eval_function`.
                let ov = inner_batch.histograms.as_ref().unwrap();
                let h_slice = &ov[hist_map[&si]].1;
                let hpts_all: Vec<HPoint> = h_slice
                    .iter()
                    .map(|&(sidx, ref hp)| {
                        let mut p = hp.clone();
                        p.ts = inner_grid.ts(sidx as usize);
                        p
                    })
                    .collect();
                let metric = Labels::from_canonical_key(kb)
                    .map_err(|e| EvalError::Execution(e.to_string()))?;
                let mut f_row = Vec::new();
                let mut h_row = Vec::new();
                let mut out_metric: Option<Labels> = None;

                for step in 0..grid.count {
                    let ts = grid.ts(step);
                    let eval_end = pinned_end.unwrap_or_else(|| ts.saturating_sub(sq.offset_ms));
                    let range_start = eval_end.saturating_sub(sq.range_ms);
                    let flo = fpts_buf.partition_point(|p| p.ts <= range_start);
                    let fhi = fpts_buf.partition_point(|p| p.ts <= eval_end);
                    let hlo = hpts_all.partition_point(|p| p.ts <= range_start);
                    let hhi = hpts_all.partition_point(|p| p.ts <= eval_end);
                    if flo == fhi && hlo == hhi {
                        continue;
                    }
                    let mut evaluated = Vec::with_capacity(args.len());
                    for (ai, a) in args.iter().enumerate() {
                        if ai == sq_idx {
                            evaluated.push(FuncArg::Matrix(vec![Series {
                                metric: metric.clone(),
                                floats: fpts_buf[flo..fhi].to_vec(),
                                histograms: hpts_all[hlo..hhi].to_vec(),
                            }]));
                        } else if let Some(v) = unwrap_const_scalar(a) {
                            evaluated.push(FuncArg::Scalar(v));
                        } else {
                            return Ok(None);
                        }
                    }
                    let mut fctx = FuncContext {
                        expr_text: self.expr_text,
                        ts,
                        start_ms: self.start_ms,
                        end_ms: self.end_ms,
                        lookback_ms: self.lookback_ms,
                        use_start_timestamps: self.use_start_timestamps,
                        is_range: grid.is_range(),
                        call_pos: pos,
                        raw_args: args,
                        annos: &mut self.annos,
                    };
                    if let FuncOut::Vector(mut vec) = eval_function(func, evaluated, &mut fctx)
                        .map_err(|e| EvalError::Execution(e.to_string()))?
                        && let Some(sample) = vec.pop()
                    {
                        if out_metric.is_none() {
                            out_metric = Some(sample.metric);
                        }
                        match sample.value {
                            SampleValue::Float(v) => f_row.push((step as u32, v)),
                            SampleValue::Histogram(h) => h_row.push((
                                step as u32,
                                HPoint {
                                    ts,
                                    hist: *h,
                                    st: 0,
                                    reset_from_prior: false,
                                },
                            )),
                        }
                    }
                }
                if !f_row.is_empty() || !h_row.is_empty() {
                    let m = out_metric.unwrap_or_else(|| {
                        if drop_name {
                            metric.drop_name()
                        } else {
                            metric
                        }
                    });
                    key_buf.clear();
                    canonical_from_labels(&m, &mut key_buf);
                    let kidx = out_arena.push(&key_buf);
                    let out_si = out_keys.len();
                    out_keys.push(SeriesKey::Derived(kidx));
                    out_rows.push(f_row);
                    if !h_row.is_empty() {
                        out_hists.push((out_si, h_row));
                    }
                }
            }
        }

        let (values, all_safe) = pack_step_rows_auto(grid.count, &out_rows);
        let mut out = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        out.merge_same_key(catalog)?;
        let out_pts = out.sample_count();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(Some(EvalBatchOut::Batch(out)))
    }

    /// Evaluate a standalone instant `Expr::Subquery` (`inner[range:step]`) in ONE single pass!
    pub(super) fn eval_standalone_subquery_batch(
        &mut self,
        sq: &SubqueryExpr,
        ts: i64,
    ) -> Result<Option<crate::value::EvalValue>, EvalError> {
        let eval_end = self
            .resolve_at(sq.timestamp_ms, sq.start_or_end, ts)
            .saturating_sub(sq.offset_ms);
        let sq_step = if sq.step_ms > 0 {
            sq.step_ms
        } else {
            DEFAULT_SUBQUERY_STEP_MS
        };
        let sq_start = align_subquery_start(eval_end.saturating_sub(sq.range_ms), sq_step);
        if sq_start > eval_end {
            return Ok(Some(crate::value::EvalValue::Matrix(Vec::new())));
        }
        let total_steps =
            (((eval_end as i128) - (sq_start as i128)) / (sq_step as i128)) as usize + 1;
        if total_steps > MAX_UNIFIED_SUBQUERY_STEPS {
            return Ok(None);
        }
        let sq_last = sq_start + ((total_steps - 1) as i64) * sq_step;
        let inner_grid = StepGrid {
            start_ms: sq_start,
            end_ms: sq_last,
            step_ms: sq_step,
            count: total_steps,
        };
        match self.eval_expr_batch(&sq.expr, inner_grid)? {
            Some(EvalBatchOut::Batch(mut b)) => {
                if let Some(hists) = &mut b.histograms {
                    for (_, pts) in hists {
                        for (_, hp) in pts {
                            if matches!(
                                hp.hist.counter_reset_hint,
                                CounterResetHint::NotCounterReset | CounterResetHint::CounterReset
                            ) {
                                hp.hist.counter_reset_hint = CounterResetHint::Unknown;
                            }
                        }
                    }
                }
                let catalog = self.db.catalog_view();
                Ok(Some(b.to_eval_value(catalog, true)?))
            }
            _ => Ok(None),
        }
    }
}

//! Bottom-up series-by-series range matrix evaluation (borrowed fast paths, columnar aggregations, batch subtrees).
use super::{
    EvalError, Evaluator, count_samples_after, ensure_unique_labels, is_stats_hint_eligible,
    selector::{matrix_window_bounds, merge_matrix_same_labelset},
};
use crate::{
    aggregators::{AggPositions, evaluate_aggregation, kahan_add, validate_k_param},
    ast::*,
    functions::{
        BorrowedRangeScratch, FuncArg, FuncContext, FuncOut, avg_over_time_floats,
        can_eval_range_float_borrowed, eval_function, eval_range_float_borrowed,
        range_func_keeps_name, stddev_var_over_time_floats, sum_over_time_floats,
    },
    histogram::CounterResetHint,
    matcher::CompiledSelector,
    options::SAMPLE_LIMIT,
    value::*,
};
use hashbrown::HashMap;
use rayon::prelude::*;
use std::{borrow::Cow, time::Instant};

struct BorrowedSeriesOut {
    series: Option<Series>,
    max_win_samples: usize,
    total_queryable: usize,
    samples_read: usize,
    annos: Annotations,
}

impl<'a> Evaluator<'a> {
    pub(super) fn try_eval_batch_subtree(
        &mut self,
        expr: &Expr,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        let key = expr as *const Expr as usize;
        if let Some(cached) = self.batch_range_cache.get(&key) {
            return Ok(Some(cached.clone()));
        }
        let Some(plan) = self.batch_nodes.remove(&key) else {
            return Ok(None);
        };
        if let Ok(sel) = CompiledSelector::from_matchers(plan.matchers.clone())
            && let Some(Ok(mut bm)) = self.db.try_batch_matrix(&plan, &sel)
        {
            self.check()?;
            let pts: usize = bm.series.iter().map(|s| s.floats.len()).sum();
            self.charge_samples(pts)?;
            self.series_touched += bm.series_touched;
            bm.series.sort_by(|a, b| a.metric.cmp(&b.metric));
            if self.step_ms > 0 {
                self.batch_range_cache.insert(key, bm.series.clone());
            }
            return Ok(Some(bm.series));
        }
        // Fallback: lazily prefetch only this subtree before running general zm-promql.
        self.prefetch(expr, self.start_ms, self.end_ms, 0, 0)?;
        Ok(None)
    }

    pub(super) fn try_eval_range_matrix(
        &mut self,
        expr: &Expr,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        if let Some(matrix) = self.try_eval_batch_subtree(expr)? {
            return Ok(Some(matrix));
        }
        match expr {
            Expr::Paren(inner, _) => self.try_eval_range_matrix(inner),
            Expr::Unary {
                op, expr: inner, ..
            } => self.try_eval_range_unary(*op, inner),
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
                return_bool,
                pos,
            } => self.try_eval_range_binary(*op, lhs, rhs, matching.as_ref(), *return_bool, *pos),
            Expr::Call { func, args, pos } => self.try_eval_range_call(func, args, *pos),
            Expr::Aggregate {
                op,
                expr: inner,
                param,
                grouping,
                without,
                pos,
            } => self.try_eval_range_aggregate(
                *op,
                inner,
                param.as_deref(),
                grouping,
                *without,
                *pos,
            ),
            _ => Ok(None),
        }
    }

    fn try_eval_range_unary(
        &mut self,
        op: UnaryOp,
        inner: &Expr,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        let Some(mut matrix) = self.try_eval_range_matrix(inner)? else {
            return Ok(None);
        };
        if op == UnaryOp::Sub {
            for s in &mut matrix {
                s.metric = s.metric.drop_name();
                for p in &mut s.floats {
                    p.val = -p.val;
                }
                for h in &mut s.histograms {
                    h.hist.mul(-1.0);
                }
            }
            matrix = merge_matrix_same_labelset(matrix)?;
        }
        Ok(Some(matrix))
    }

    fn try_eval_range_binary(
        &mut self,
        op: BinOp,
        lhs: &Expr,
        rhs: &Expr,
        matching: Option<&VectorMatching>,
        return_bool: bool,
        pos: usize,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        let l_const = unwrap_const_scalar(lhs);
        let r_const = unwrap_const_scalar(rhs);
        let l_mat = if l_const.is_some() {
            None
        } else {
            let Some(m) = self.try_eval_range_matrix(lhs)? else {
                return Ok(None);
            };
            Some(m)
        };
        let r_mat = if r_const.is_some() {
            None
        } else {
            let Some(m) = self.try_eval_range_matrix(rhs)? else {
                return Ok(None);
            };
            Some(m)
        };
        if l_mat.is_none() && r_mat.is_none() {
            return Ok(None);
        }
        // Fast series-wise pure-float paths for arithmetic +,-,*,/ without per-step HashMap / Label cloning.
        if !return_bool && matches!(op, BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div) {
            match (&l_mat, l_const, &r_mat, r_const) {
                (Some(mat), None, None, Some(c)) if mat.iter().all(|s| s.histograms.is_empty()) => {
                    return self
                        .eval_range_binary_scalar(op, l_mat.unwrap(), c, false)
                        .map(Some);
                }
                (None, Some(c), Some(mat), None) if mat.iter().all(|s| s.histograms.is_empty()) => {
                    return self
                        .eval_range_binary_scalar(op, r_mat.unwrap(), c, true)
                        .map(Some);
                }
                (Some(lm), None, Some(rm), None)
                    if lm.iter().all(|s| s.histograms.is_empty())
                        && rm.iter().all(|s| s.histograms.is_empty()) =>
                {
                    let default_m = VectorMatching::default();
                    let m = matching.unwrap_or(&default_m);
                    if let Some(res) = self.try_eval_range_binary_aligned(op, lm, rm, m)? {
                        return Ok(Some(res));
                    }
                }
                _ => {}
            }
        }
        let temp_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let mut l_cur = l_mat
            .as_ref()
            .map_or_else(Vec::new, |m| vec![(0, 0); m.len()]);
        let mut r_cur = r_mat
            .as_ref()
            .map_or_else(Vec::new, |m| vec![(0, 0); m.len()]);
        let mut by_metric: HashMap<Labels, usize> = HashMap::new();
        let mut out_matrix: Vec<Series> = Vec::new();
        let mut t = self.start_ms;
        loop {
            self.check()?;
            let lv = match (&l_mat, l_const) {
                (Some(m), _) => EvalValue::Vector(slice_matrix_at(m, &mut l_cur, t)),
                (None, Some(c)) => EvalValue::Scalar(t, c),
                _ => unreachable!(),
            };
            let rv = match (&r_mat, r_const) {
                (Some(m), _) => EvalValue::Vector(slice_matrix_at(m, &mut r_cur, t)),
                (None, Some(c)) => EvalValue::Scalar(t, c),
                _ => unreachable!(),
            };
            let step_val = self.eval_binary(op, lv, rv, matching, return_bool, t, pos)?;
            if let EvalValue::Vector(res) = step_val {
                append_step_vector(
                    res,
                    t,
                    temp_samples,
                    &mut accum_out_samples,
                    &mut self.peak_samples,
                    &mut by_metric,
                    &mut out_matrix,
                )?;
            }
            match t.checked_add(self.step_ms) {
                Some(next) if next <= self.end_ms => t = next,
                _ => break,
            }
        }
        let out_total = count_matrix_samples(&out_matrix);
        self.samples_used = out_total;
        if self.samples_used > self.peak_samples {
            self.peak_samples = self.samples_used;
        }
        Ok(Some(out_matrix))
    }

    fn eval_range_binary_scalar(
        &mut self,
        op: BinOp,
        mut mat: Vec<Series>,
        scalar: f64,
        scalar_on_left: bool,
    ) -> Result<Vec<Series>, EvalError> {
        let temp_samples = self.samples_used;
        for s in &mut mat {
            self.check()?;
            s.metric = s.metric.drop_name();
            match op {
                BinOp::Add => {
                    for p in &mut s.floats {
                        p.val += scalar;
                    }
                }
                BinOp::Sub => {
                    if scalar_on_left {
                        for p in &mut s.floats {
                            p.val = scalar - p.val;
                        }
                    } else {
                        for p in &mut s.floats {
                            p.val -= scalar;
                        }
                    }
                }
                BinOp::Mul => {
                    for p in &mut s.floats {
                        p.val *= scalar;
                    }
                }
                BinOp::Div => {
                    zm_core::kernel::promql::point24_div_scalar(
                        FPoint::as_point24_slice_mut(&mut s.floats),
                        scalar,
                        scalar_on_left,
                    );
                }
                _ => unreachable!(),
            }
        }
        mat.retain(|s| !s.floats.is_empty());
        let out_matrix = merge_matrix_same_labelset(mat)?;
        let out_total = count_matrix_samples(&out_matrix);
        let peak_here = temp_samples.saturating_add(out_total);
        if peak_here > self.peak_samples {
            self.peak_samples = peak_here;
        }
        if peak_here > SAMPLE_LIMIT {
            return Err(EvalError::Execution(format!(
                "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
            )));
        }
        self.samples_used = out_total;
        Ok(out_matrix)
    }

    fn try_eval_range_binary_aligned(
        &mut self,
        op: BinOp,
        lv: &[Series],
        rv: &[Series],
        m: &VectorMatching,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        let sig = |lbls: &Labels| -> Labels {
            if m.on {
                lbls.keep_labels(&m.matching_labels)
            } else {
                lbls.drop_labels(&m.matching_labels, true)
            }
        };
        let swap = m.card == MatchCardinality::OneToMany;
        let (many_side, one_side) = if swap { (rv, lv) } else { (lv, rv) };
        let mut one_map: HashMap<Labels, usize> = HashMap::with_capacity(one_side.len());
        for (idx, s) in one_side.iter().enumerate() {
            let k = sig(&s.metric);
            if one_map.insert(k, idx).is_some() {
                // Fall back to per-step evaluation so duplicate-series errors only fire on overlapping steps.
                return Ok(None);
            }
        }

        let mut matched_keys: HashMap<Labels, ()> = HashMap::new();
        let mut out_metrics: HashMap<Labels, ()> = HashMap::new();
        let mut pairs: Vec<(usize, usize, Labels)> = Vec::with_capacity(many_side.len());
        for (mi, ms) in many_side.iter().enumerate() {
            let k = sig(&ms.metric);
            let Some(&oi) = one_map.get(&k) else {
                continue;
            };
            let os = &one_side[oi];
            let result_metric = if m.card == MatchCardinality::OneToOne {
                if matched_keys.insert(k, ()).is_some() {
                    return Ok(None);
                }
                let base = ms.metric.drop_name();
                if m.on {
                    base.keep_labels(&m.matching_labels)
                } else {
                    base.drop_labels(&m.matching_labels, false)
                }
            } else {
                let mut base = ms.metric.drop_name();
                for inc in &m.include {
                    let v = os.metric.get(inc);
                    base.set(inc.clone(), v.to_owned());
                }
                base
            };
            if out_metrics.insert(result_metric.clone(), ()).is_some() {
                return Ok(None);
            }
            pairs.push((mi, oi, result_metric));
        }

        let temp_samples = self.samples_used;
        let mut out_matrix = Vec::with_capacity(pairs.len());
        let mut out_total = 0usize;
        for (mi, oi, metric) in pairs {
            self.check()?;
            let (lf, rf) = if swap {
                (&one_side[oi].floats, &many_side[mi].floats)
            } else {
                (&many_side[mi].floats, &one_side[oi].floats)
            };
            let aligned = lf.len() == rf.len() && lf.iter().zip(rf).all(|(a, b)| a.ts == b.ts);
            let mut floats = Vec::with_capacity(lf.len().min(rf.len()));
            if aligned {
                match op {
                    BinOp::Add => {
                        for (a, b) in lf.iter().zip(rf) {
                            floats.push(FPoint {
                                ts: a.ts,
                                val: a.val + b.val,
                                st: 0,
                            });
                        }
                    }
                    BinOp::Sub => {
                        for (a, b) in lf.iter().zip(rf) {
                            floats.push(FPoint {
                                ts: a.ts,
                                val: a.val - b.val,
                                st: 0,
                            });
                        }
                    }
                    BinOp::Mul => {
                        for (a, b) in lf.iter().zip(rf) {
                            floats.push(FPoint {
                                ts: a.ts,
                                val: a.val * b.val,
                                st: 0,
                            });
                        }
                    }
                    BinOp::Div => {
                        for (a, b) in lf.iter().zip(rf) {
                            floats.push(FPoint {
                                ts: a.ts,
                                val: a.val / b.val,
                                st: 0,
                            });
                        }
                    }
                    _ => unreachable!(),
                }
            } else {
                let (mut i, mut j) = (0usize, 0usize);
                while i < lf.len() && j < rf.len() {
                    match lf[i].ts.cmp(&rf[j].ts) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            let val = match op {
                                BinOp::Add => lf[i].val + rf[j].val,
                                BinOp::Sub => lf[i].val - rf[j].val,
                                BinOp::Mul => lf[i].val * rf[j].val,
                                BinOp::Div => lf[i].val / rf[j].val,
                                _ => unreachable!(),
                            };
                            floats.push(FPoint {
                                ts: lf[i].ts,
                                val,
                                st: 0,
                            });
                            i += 1;
                            j += 1;
                        }
                    }
                }
            }
            if !floats.is_empty() {
                out_total = out_total.saturating_add(floats.len());
                let peak_here = temp_samples.saturating_add(out_total);
                if peak_here > self.peak_samples {
                    self.peak_samples = peak_here;
                }
                if peak_here > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                    )));
                }
                out_matrix.push(Series {
                    metric,
                    floats,
                    histograms: Vec::new(),
                });
            }
        }
        self.samples_used = out_total;
        Ok(Some(out_matrix))
    }

    fn try_eval_range_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        // Point-wise vector functions (e.g. abs/round/clamp/sort_desc/histogram_quantile)
        // wrapping a bottom-up range matrix child.
        if let Some(v_idx) = pointwise_vector_func_arg(func, args) {
            let prev_stats_hint = self.stats_hint_mode;
            if matches!(func, "histogram_count" | "histogram_sum" | "histogram_avg")
                && args.len() == 1
                && is_stats_hint_eligible(&args[0])
            {
                self.stats_hint_mode = true;
            }
            let child_res = self.try_eval_range_matrix(&args[v_idx]);
            self.stats_hint_mode = prev_stats_hint;
            if let Some(child_matrix) = child_res? {
                return self
                    .eval_range_pointwise_call(func, args, pos, v_idx, child_matrix)
                    .map(Some);
            }
        }

        // Single-matrix-arg functions whose other args are scalar/string literals
        // (rate, increase, *_over_time, quantile_over_time, etc.).
        let mut matrix_idx = None;
        for (i, a) in args.iter().enumerate() {
            let mut inner = a;
            while let Expr::Paren(p, _) = inner {
                inner = p;
            }
            if matches!(inner, Expr::MatrixSelector(_)) {
                if matrix_idx.is_some() {
                    return Ok(None);
                }
                matrix_idx = Some(i);
            } else if !matches!(
                inner,
                Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _)
            ) {
                return Ok(None);
            }
        }
        let Some(m_idx) = matrix_idx else {
            return Ok(None);
        };
        let mut inner = &args[m_idx];
        while let Expr::Paren(p, _) = inner {
            inner = p;
        }
        let Expr::MatrixSelector(ms) = inner else {
            return Ok(None);
        };
        let vs = &ms.vector;
        if vs.smoothed && !matches!(func, "delta" | "increase" | "rate") {
            return Err(EvalError::Execution(format!(
                "smoothed modifier can only be used with: delta, increase, rate - not with {func}"
            )));
        }
        if vs.anchored && !matches!(func, "changes" | "delta" | "increase" | "rate" | "resets") {
            return Err(EvalError::Execution(format!(
                "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {func}"
            )));
        }
        if func == "absent_over_time" {
            return Ok(None);
        }

        let key = vs as *const VectorSelector as usize;
        let prefetched_slice = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
        let series_count = prefetched_slice.len();
        let mut step_ts_list = Vec::new();
        {
            let mut t = self.start_ms;
            loop {
                step_ts_list.push(t);
                match t.checked_add(self.step_ms) {
                    Some(next) if next <= self.end_ms => t = next,
                    _ => break,
                }
            }
        }

        let mut scalar_arg: Option<(f64, usize)> = None;
        let mut borrowed_ok = can_eval_range_float_borrowed(func)
            && prefetched_slice.iter().all(|s| s.histograms.is_empty());
        if borrowed_ok {
            for (ai, a) in args.iter().enumerate() {
                if ai == m_idx {
                    continue;
                }
                let mut inner_a = a;
                while let Expr::Paren(p, _) = inner_a {
                    inner_a = p;
                }
                match inner_a {
                    Expr::NumberLiteral(v, p) if scalar_arg.is_none() => {
                        scalar_arg = Some((*v, *p));
                    }
                    _ => {
                        borrowed_ok = false;
                        break;
                    }
                }
            }
        }

        if borrowed_ok {
            return self
                .eval_range_matrix_borrowed(func, ms, &args[m_idx], scalar_arg, &step_ts_list)
                .map(Some);
        }

        self.eval_range_matrix_general(func, args, pos, m_idx, ms, series_count, &step_ts_list)
            .map(Some)
    }

    fn eval_range_pointwise_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        v_idx: usize,
        mut child_matrix: Vec<Series>,
    ) -> Result<Vec<Series>, EvalError> {
        // Fast series-wise pure-float path for `clamp`, `clamp_min`, `clamp_max`, and `abs`.
        if matches!(func, "clamp" | "clamp_min" | "clamp_max" | "abs")
            && child_matrix.iter().all(|s| s.histograms.is_empty())
        {
            let temp_samples = self.samples_used;
            match func {
                "clamp" | "clamp_min" | "clamp_max" => {
                    let (min_v, max_v) = match func {
                        "clamp" => (
                            unwrap_const_scalar(&args[1]).unwrap_or(f64::NAN),
                            unwrap_const_scalar(&args[2]).unwrap_or(f64::NAN),
                        ),
                        "clamp_min" => (
                            unwrap_const_scalar(&args[1]).unwrap_or(f64::NAN),
                            f64::INFINITY,
                        ),
                        _ => (
                            f64::NEG_INFINITY,
                            unwrap_const_scalar(&args[1]).unwrap_or(f64::NAN),
                        ),
                    };
                    if func == "clamp" && max_v < min_v {
                        self.samples_used = 0;
                        return Ok(Vec::new());
                    }
                    for s in &mut child_matrix {
                        self.check()?;
                        s.metric = s.metric.drop_name();
                        zm_core::kernel::promql::point24_clamp(
                            FPoint::as_point24_slice_mut(&mut s.floats),
                            min_v,
                            max_v,
                        );
                    }
                }
                "abs" => {
                    for s in &mut child_matrix {
                        self.check()?;
                        s.metric = s.metric.drop_name();
                        for p in &mut s.floats {
                            p.val = p.val.abs();
                        }
                    }
                }
                _ => unreachable!(),
            }
            child_matrix.retain(|s| !s.floats.is_empty());
            let out_matrix = merge_matrix_same_labelset(child_matrix)?;
            let out_total = count_matrix_samples(&out_matrix);
            let peak_here = temp_samples.saturating_add(out_total);
            if peak_here > self.peak_samples {
                self.peak_samples = peak_here;
            }
            if peak_here > SAMPLE_LIMIT {
                return Err(EvalError::Execution(format!(
                    "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                )));
            }
            self.samples_used = out_total;
            return Ok(out_matrix);
        }

        let temp_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let mut cursors: Vec<(usize, usize)> = vec![(0, 0); child_matrix.len()];
        let mut by_metric: HashMap<Labels, usize> = HashMap::new();
        let mut out_matrix: Vec<Series> = Vec::new();
        let mut t = self.start_ms;
        loop {
            self.check()?;
            let step_vec = slice_matrix_at(&child_matrix, &mut cursors, t);
            let mut evaluated = Vec::with_capacity(args.len());
            for (ai, a) in args.iter().enumerate() {
                if ai == v_idx {
                    evaluated.push(FuncArg::Vector(step_vec.clone()));
                } else {
                    match self.eval_at(a, t)? {
                        EvalValue::Scalar(_, v) => evaluated.push(FuncArg::Scalar(v)),
                        EvalValue::String(_, st) => evaluated.push(FuncArg::String(st)),
                        EvalValue::Vector(v) => evaluated.push(FuncArg::Vector(v)),
                        EvalValue::Matrix(m) => evaluated.push(FuncArg::Matrix(m)),
                    }
                }
            }
            let mut fctx = FuncContext {
                expr_text: self.expr_text,
                ts: t,
                start_ms: self.start_ms,
                end_ms: self.end_ms,
                lookback_ms: self.lookback_ms,
                use_start_timestamps: self.use_start_timestamps,
                is_range: true,
                call_pos: pos,
                raw_args: args,
                annos: &mut self.annos,
            };
            if let FuncOut::Vector(res) = eval_function(func, evaluated, &mut fctx)
                .map_err(|e| EvalError::Execution(e.to_string()))?
            {
                if !matches!(func, "sort" | "sort_desc") {
                    ensure_unique_labels(&res)?;
                }
                append_step_vector(
                    res,
                    t,
                    temp_samples,
                    &mut accum_out_samples,
                    &mut self.peak_samples,
                    &mut by_metric,
                    &mut out_matrix,
                )?;
            }
            match t.checked_add(self.step_ms) {
                Some(next) if next <= self.end_ms => t = next,
                _ => break,
            }
        }
        let out_total = count_matrix_samples(&out_matrix);
        self.samples_used = out_total;
        if self.samples_used > self.peak_samples {
            self.peak_samples = self.samples_used;
        }
        Ok(out_matrix)
    }

    fn eval_range_matrix_borrowed(
        &mut self,
        func: &str,
        ms: &MatrixSelector,
        raw_matrix_arg: &Expr,
        scalar_arg: Option<(f64, usize)>,
        step_ts_list: &[i64],
    ) -> Result<Vec<Series>, EvalError> {
        let vs = &ms.vector;
        let key = vs as *const VectorSelector as usize;
        let prefetched_slice = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
        let series_count = prefetched_slice.len();
        let base_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let mut out_matrix: Vec<Series> = Vec::with_capacity(series_count);

        let db = self.db;
        let deadline = self.deadline;
        let start_ms = self.start_ms;
        let end_ms = self.end_ms;
        let step_ms = self.step_ms;
        let lookback_ms = self.lookback_ms;
        let use_st = self.use_start_timestamps;
        let keeps_name = range_func_keeps_name(func);
        let monotonic =
            vs.timestamp_ms.is_none() && vs.start_or_end.is_none() && !vs.anchored && !vs.smoothed;

        let eval_one = |s: &SelectedSeries| -> Result<BorrowedSeriesOut, EvalError> {
            if db.is_cancelled() {
                return Err(EvalError::Canceled);
            }
            if Instant::now() >= deadline {
                return Err(EvalError::Timeout);
            }
            let has_stale = s.floats.iter().any(|p| is_stale_nan(p.val));
            let pre_filtered = !has_stale || (!vs.anchored && !vs.smoothed);
            let clean: Cow<'_, [FPoint]> = if !has_stale {
                Cow::Borrowed(&s.floats)
            } else if pre_filtered {
                Cow::Owned(
                    s.floats
                        .iter()
                        .copied()
                        .filter(|p| !is_stale_nan(p.val))
                        .collect(),
                )
            } else {
                Cow::Borrowed(&s.floats)
            };
            let n = clean.len();
            let mut out_floats = Vec::with_capacity(step_ts_list.len());
            let mut scratch = BorrowedRangeScratch::default();
            let mut stale_tmp: Vec<FPoint> = Vec::new();
            let mut local_annos = Annotations::default();
            let mut warned_counter = false;
            let mut f_lo = 0usize;
            let mut f_hi = 0usize;
            let mut max_win_samples = 0usize;
            let mut total_queryable = 0usize;
            let mut samples_read = 0usize;
            let batch_lockstep = monotonic
                && zm_core::kernel::enabled()
                && step_ts_list.len() >= 4
                && matches!(
                    func,
                    "sum_over_time" | "avg_over_time" | "stddev_over_time" | "stdvar_over_time"
                );
            if batch_lockstep {
                let mut wins: Vec<(i64, usize, usize)> = Vec::with_capacity(step_ts_list.len());
                for (step_idx, &ts) in step_ts_list.iter().enumerate() {
                    if step_idx % 64 == 0 {
                        if db.is_cancelled() {
                            return Err(EvalError::Canceled);
                        }
                        if Instant::now() >= deadline {
                            return Err(EvalError::Timeout);
                        }
                    }
                    let eval_ts = ts.saturating_sub(vs.offset_ms);
                    let range_start = eval_ts.saturating_sub(ms.range_ms);
                    while f_lo < n && clean[f_lo].ts <= range_start {
                        f_lo += 1;
                    }
                    if f_hi < f_lo {
                        f_hi = f_lo;
                    }
                    while f_hi < n && clean[f_hi].ts <= eval_ts {
                        f_hi += 1;
                    }
                    let win_samples = f_hi - f_lo;
                    if win_samples == 0 {
                        continue;
                    }
                    if win_samples > max_win_samples {
                        max_win_samples = win_samples;
                        if win_samples > SAMPLE_LIMIT {
                            return Err(EvalError::Execution(format!(
                                "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                            )));
                        }
                    }
                    total_queryable += win_samples;
                    if step_idx == 0 {
                        samples_read += win_samples;
                    } else {
                        samples_read += count_samples_after(
                            &clean[f_lo..f_hi],
                            &[],
                            eval_ts.saturating_sub(step_ms),
                        );
                    }
                    wins.push((ts, f_lo, f_hi));
                }
                let is_var = matches!(func, "stddev_over_time" | "stdvar_over_time");
                let is_dev = func == "stddev_over_time";
                let is_avg = func == "avg_over_time";
                let pts_all = FPoint::as_point24_slice(&clean);
                let mut wi = 0usize;
                while wi < wins.len() {
                    if wi + 4 <= wins.len() {
                        let (t0, l0, h0) = wins[wi];
                        let (t1, l1, h1) = wins[wi + 1];
                        let (t2, l2, h2) = wins[wi + 2];
                        let (t3, l3, h3) = wins[wi + 3];
                        let len0 = h0 - l0;
                        if len0 >= 4 && h1 - l1 == len0 && h2 - l2 == len0 && h3 - l3 == len0 {
                            let nf = len0 as f64;
                            let bounds = [(t0, l0, h0), (t1, l1, h1), (t2, l2, h2), (t3, l3, h3)];
                            if is_var {
                                let res = zm_core::kernel::promql::welford_var4(
                                    &pts_all[l0..h0],
                                    &pts_all[l1..h1],
                                    &pts_all[l2..h2],
                                    &pts_all[l3..h3],
                                );
                                for (k, &(ts, lo, hi)) in bounds.iter().enumerate() {
                                    let val = if let Some(aux_total) = res[k] {
                                        let var = (aux_total / nf).max(0.0);
                                        if is_dev { var.sqrt() } else { var }
                                    } else {
                                        stddev_var_over_time_floats(&clean[lo..hi], is_dev)
                                    };
                                    out_floats.push(FPoint { ts, val, st: 0 });
                                }
                            } else {
                                let res = zm_core::kernel::promql::kahan_sum4(
                                    &pts_all[l0..h0],
                                    &pts_all[l1..h1],
                                    &pts_all[l2..h2],
                                    &pts_all[l3..h3],
                                );
                                for (k, &(ts, lo, hi)) in bounds.iter().enumerate() {
                                    let val = if let Some((sum, c)) = res[k] {
                                        if is_avg { sum / nf + c / nf } else { sum + c }
                                    } else if is_avg {
                                        avg_over_time_floats(&clean[lo..hi])
                                    } else {
                                        sum_over_time_floats(&clean[lo..hi])
                                    };
                                    out_floats.push(FPoint { ts, val, st: 0 });
                                }
                            }
                            wi += 4;
                            continue;
                        }
                    }
                    let (ts, lo, hi) = wins[wi];
                    let val = if is_var {
                        stddev_var_over_time_floats(&clean[lo..hi], is_dev)
                    } else if is_avg {
                        avg_over_time_floats(&clean[lo..hi])
                    } else {
                        sum_over_time_floats(&clean[lo..hi])
                    };
                    out_floats.push(FPoint { ts, val, st: 0 });
                    wi += 1;
                }
            } else {
                for (step_idx, &ts) in step_ts_list.iter().enumerate() {
                    if step_idx % 64 == 0 {
                        if db.is_cancelled() {
                            return Err(EvalError::Canceled);
                        }
                        if Instant::now() >= deadline {
                            return Err(EvalError::Timeout);
                        }
                    }
                    let eval_ts = match (vs.timestamp_ms, vs.start_or_end) {
                        (Some(v), _) => v,
                        (None, Some(StartOrEnd::Start)) => start_ms,
                        (None, Some(StartOrEnd::End)) => end_ms,
                        (None, None) => ts,
                    }
                    .saturating_sub(vs.offset_ms);
                    let range_start = eval_ts.saturating_sub(ms.range_ms);
                    let slice: &[FPoint] = if monotonic {
                        while f_lo < n && clean[f_lo].ts <= range_start {
                            f_lo += 1;
                        }
                        if f_hi < f_lo {
                            f_hi = f_lo;
                        }
                        while f_hi < n && clean[f_hi].ts <= eval_ts {
                            f_hi += 1;
                        }
                        &clean[f_lo..f_hi]
                    } else {
                        let (lo, hi) = matrix_window_bounds(
                            &clean,
                            |p| p.ts,
                            range_start,
                            eval_ts,
                            lookback_ms,
                            vs.anchored,
                            vs.smoothed,
                        );
                        if pre_filtered {
                            &clean[lo..hi]
                        } else {
                            stale_tmp.clear();
                            stale_tmp.extend(
                                clean[lo..hi]
                                    .iter()
                                    .copied()
                                    .filter(|p| !is_stale_nan(p.val)),
                            );
                            &stale_tmp
                        }
                    };
                    let win_samples = slice.len();
                    if win_samples == 0 {
                        continue;
                    }
                    if win_samples > max_win_samples {
                        max_win_samples = win_samples;
                        if win_samples > SAMPLE_LIMIT {
                            return Err(EvalError::Execution(format!(
                                "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                            )));
                        }
                    }
                    total_queryable += win_samples;
                    let refetch =
                        step_idx == 0 || (vs.timestamp_ms.is_none() && vs.start_or_end.is_none());
                    if refetch {
                        if step_idx == 0 {
                            samples_read += win_samples;
                        } else {
                            samples_read +=
                                count_samples_after(slice, &[], eval_ts.saturating_sub(step_ms));
                        }
                    }
                    if let Some(v) = eval_range_float_borrowed(
                        func,
                        slice,
                        &s.metric,
                        raw_matrix_arg,
                        scalar_arg,
                        ts,
                        range_start,
                        eval_ts,
                        lookback_ms,
                        vs.anchored,
                        vs.smoothed,
                        use_st,
                        &mut warned_counter,
                        &mut scratch,
                        &mut local_annos,
                    ) {
                        out_floats.push(FPoint { ts, val: v, st: 0 });
                    }
                }
            }
            let series = (!out_floats.is_empty()).then(|| Series {
                metric: if keeps_name {
                    s.metric.clone()
                } else {
                    s.metric.drop_name()
                },
                floats: out_floats,
                histograms: Vec::new(),
            });
            Ok(BorrowedSeriesOut {
                series,
                max_win_samples,
                total_queryable,
                samples_read,
                annos: local_annos,
            })
        };

        let use_parallel =
            series_count >= 16 && series_count.saturating_mul(step_ts_list.len()) >= 2048;
        let outcomes: Vec<BorrowedSeriesOut> = if use_parallel {
            prefetched_slice
                .par_iter()
                .map(eval_one)
                .collect::<Result<Vec<_>, _>>()?
        } else {
            prefetched_slice
                .iter()
                .map(eval_one)
                .collect::<Result<Vec<_>, _>>()?
        };
        for item in outcomes {
            let cur_peak = base_samples + accum_out_samples + item.max_win_samples;
            if cur_peak > self.peak_samples {
                self.peak_samples = cur_peak;
            }
            if cur_peak > SAMPLE_LIMIT {
                return Err(EvalError::Execution(format!(
                    "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                )));
            }
            self.total_queryable += item.total_queryable;
            self.samples_read += item.samples_read;
            self.annos.merge(item.annos);
            if let Some(series) = item.series {
                accum_out_samples += series.floats.len();
                self.samples_used = base_samples + accum_out_samples;
                if self.samples_used > self.peak_samples {
                    self.peak_samples = self.samples_used;
                }
                if self.samples_used > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                    )));
                }
                out_matrix.push(series);
            }
        }
        merge_matrix_same_labelset(out_matrix)
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_range_matrix_general(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        m_idx: usize,
        ms: &MatrixSelector,
        series_count: usize,
        step_ts_list: &[i64],
    ) -> Result<Vec<Series>, EvalError> {
        let vs = &ms.vector;
        let key = vs as *const VectorSelector as usize;
        let base_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let mut out_matrix: Vec<Series> = Vec::with_capacity(series_count);

        for si in 0..series_count {
            self.check()?;
            let mut out_floats: Vec<FPoint> = Vec::new();
            let mut out_hists: Vec<HPoint> = Vec::new();
            let mut out_metric: Option<Labels> = None;
            for (step_idx, &ts) in step_ts_list.iter().enumerate() {
                self.check()?;
                let eval_ts = self
                    .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
                    .saturating_sub(vs.offset_ms);
                let range_start = eval_ts.saturating_sub(ms.range_ms);
                let (metric_clone, floats, histograms) = {
                    let s = &self.prefetched[&key][si];
                    let (f_lo, f_hi) = matrix_window_bounds(
                        &s.floats,
                        |p| p.ts,
                        range_start,
                        eval_ts,
                        self.lookback_ms,
                        vs.anchored,
                        vs.smoothed,
                    );
                    let floats: Vec<FPoint> = s.floats[f_lo..f_hi]
                        .iter()
                        .copied()
                        .filter(|p| !is_stale_nan(p.val))
                        .collect();
                    let (h_lo, h_hi) = matrix_window_bounds(
                        &s.histograms,
                        |p| p.ts,
                        range_start,
                        eval_ts,
                        self.lookback_ms,
                        vs.anchored,
                        vs.smoothed,
                    );
                    let histograms: Vec<HPoint> = s.histograms[h_lo..h_hi]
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
                    (s.metric.clone(), floats, histograms)
                };
                let win_samples = floats.len()
                    + histograms
                        .iter()
                        .map(|h| h.hist.sample_size())
                        .sum::<usize>();
                if win_samples == 0 {
                    continue;
                }
                let cur_peak = base_samples + accum_out_samples + win_samples;
                if cur_peak > self.peak_samples {
                    self.peak_samples = cur_peak;
                }
                if cur_peak > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                    )));
                }
                self.total_queryable += win_samples;
                let refetch =
                    step_idx == 0 || (vs.timestamp_ms.is_none() && vs.start_or_end.is_none());
                if refetch {
                    if step_idx == 0 {
                        self.samples_read += win_samples;
                    } else {
                        self.samples_read += count_samples_after(
                            &floats,
                            &histograms,
                            eval_ts.saturating_sub(self.step_ms),
                        );
                    }
                }
                let mut evaluated = Vec::with_capacity(args.len());
                for (ai, a) in args.iter().enumerate() {
                    if ai == m_idx {
                        evaluated.push(FuncArg::Matrix(vec![Series {
                            metric: metric_clone.clone(),
                            floats: floats.clone(),
                            histograms: histograms.clone(),
                        }]));
                    } else {
                        match self.eval_at(a, ts)? {
                            EvalValue::Scalar(_, v) => evaluated.push(FuncArg::Scalar(v)),
                            EvalValue::String(_, st) => evaluated.push(FuncArg::String(st)),
                            EvalValue::Vector(v) => evaluated.push(FuncArg::Vector(v)),
                            EvalValue::Matrix(m) => evaluated.push(FuncArg::Matrix(m)),
                        }
                    }
                }
                let mut fctx = FuncContext {
                    expr_text: self.expr_text,
                    ts,
                    start_ms: self.start_ms,
                    end_ms: self.end_ms,
                    lookback_ms: self.lookback_ms,
                    use_start_timestamps: self.use_start_timestamps,
                    is_range: self.step_ms > 0,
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
                        SampleValue::Float(v) => out_floats.push(FPoint { ts, val: v, st: 0 }),
                        SampleValue::Histogram(h) => out_hists.push(HPoint {
                            ts,
                            hist: *h,
                            st: 0,
                            reset_from_prior: false,
                        }),
                    }
                }
            }
            let series_out_samples = out_floats.len()
                + out_hists
                    .iter()
                    .map(|h| h.hist.sample_size())
                    .sum::<usize>();
            if series_out_samples > 0 {
                accum_out_samples += series_out_samples;
                self.samples_used = base_samples + accum_out_samples;
                if self.samples_used > self.peak_samples {
                    self.peak_samples = self.samples_used;
                }
                if self.samples_used > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                    )));
                }
                out_matrix.push(Series {
                    metric: out_metric.unwrap_or_else(Labels::empty),
                    floats: out_floats,
                    histograms: out_hists,
                });
            }
        }
        merge_matrix_same_labelset(out_matrix)
    }

    fn try_eval_range_aggregate(
        &mut self,
        op: AggOp,
        inner: &Expr,
        param: Option<&Expr>,
        grouping: &[String],
        without: bool,
        pos: usize,
    ) -> Result<Option<Vec<Series>>, EvalError> {
        if let Some(p) = param
            && !matches!(p, Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _))
        {
            return Ok(None);
        }
        let Some(child_matrix) = self.try_eval_range_matrix(inner)? else {
            return Ok(None);
        };
        let (p_scalar, p_str) = match param {
            Some(Expr::NumberLiteral(v, _)) => (Some(*v), None),
            Some(Expr::StringLiteral(s, raw, _)) => (None, Some((s.as_str(), raw.as_slice()))),
            _ => (None, None),
        };
        let pure_float = child_matrix.iter().all(|s| s.histograms.is_empty());
        let valid_k = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            p_scalar.and_then(|v| validate_k_param(v).ok().flatten())
        } else {
            None
        };
        let columnar_ok = pure_float
            && match op {
                AggOp::Sum
                | AggOp::Avg
                | AggOp::Min
                | AggOp::Max
                | AggOp::Count
                | AggOp::Group
                | AggOp::Stddev
                | AggOp::Stdvar => true,
                AggOp::Quantile => {
                    p_scalar.is_some_and(|q| q.is_finite() && (0.0..=1.0).contains(&q))
                }
                AggOp::Topk | AggOp::Bottomk => valid_k.is_some(),
                _ => false,
            };
        if columnar_ok {
            return self
                .eval_range_aggregate_columnar(
                    op,
                    &child_matrix,
                    p_scalar,
                    valid_k,
                    grouping,
                    without,
                )
                .map(Some);
        }

        let temp_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let mut cursors: Vec<(usize, usize)> = vec![(0, 0); child_matrix.len()];
        let mut by_metric: HashMap<Labels, usize> = HashMap::new();
        let mut out_matrix: Vec<Series> = Vec::new();
        let mut t = self.start_ms;
        loop {
            self.check()?;
            let step_vec = slice_matrix_at(&child_matrix, &mut cursors, t);
            let positions = AggPositions {
                agg_pos: pos,
                expr_pos: inner.pos(),
                param_pos: param.map_or(pos, Expr::pos),
            };
            let res = evaluate_aggregation(
                op,
                step_vec,
                p_scalar,
                p_str,
                grouping,
                without,
                t,
                positions,
                &mut self.annos,
            )
            .map_err(|e| EvalError::Execution(e.to_string()))?;
            append_step_vector(
                res,
                t,
                temp_samples,
                &mut accum_out_samples,
                &mut self.peak_samples,
                &mut by_metric,
                &mut out_matrix,
            )?;
            match t.checked_add(self.step_ms) {
                Some(next) if next <= self.end_ms => t = next,
                _ => break,
            }
        }
        let out_total = count_matrix_samples(&out_matrix);
        self.samples_used = out_total;
        if self.samples_used > self.peak_samples {
            self.peak_samples = self.samples_used;
        }
        Ok(Some(out_matrix))
    }

    fn eval_range_aggregate_columnar(
        &mut self,
        op: AggOp,
        child_matrix: &[Series],
        p_scalar: Option<f64>,
        valid_k: Option<usize>,
        grouping: &[String],
        without: bool,
    ) -> Result<Vec<Series>, EvalError> {
        let temp_samples = self.samples_used;
        let mut accum_out_samples = 0usize;
        let steps = (self.end_ms.saturating_sub(self.start_ms) / self.step_ms.max(1))
            .saturating_add(1) as usize;
        let mut cursors: Vec<usize> = vec![0; child_matrix.len()];
        let mut group_of: Vec<usize> = Vec::with_capacity(child_matrix.len());
        let mut group_map: HashMap<Labels, usize> = HashMap::new();
        let mut group_labels: Vec<Labels> = Vec::new();
        for s in child_matrix {
            let gk = if without {
                s.metric.drop_labels(grouping, true)
            } else {
                s.metric.keep_labels(grouping)
            };
            let gi = if let Some(&i) = group_map.get(&gk) {
                i
            } else {
                let i = group_labels.len();
                group_map.insert(gk.clone(), i);
                group_labels.push(gk);
                i
            };
            group_of.push(gi);
        }
        let ng = group_labels.len();
        let out_matrix: Vec<Series> = if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            let k = valid_k.unwrap();
            let descending = op == AggOp::Topk;
            let mut buckets: Vec<Vec<(usize, f64)>> = vec![Vec::new(); ng];
            let mut out_idx: Vec<Option<usize>> = vec![None; child_matrix.len()];
            let mut out_series: Vec<Series> = Vec::new();
            let mut t = self.start_ms;
            loop {
                self.check()?;
                for b in &mut buckets {
                    b.clear();
                }
                for (si, s) in child_matrix.iter().enumerate() {
                    let fi = &mut cursors[si];
                    while *fi < s.floats.len() && s.floats[*fi].ts < t {
                        *fi += 1;
                    }
                    if *fi < s.floats.len() && s.floats[*fi].ts == t {
                        buckets[group_of[si]].push((si, s.floats[*fi].val));
                        *fi += 1;
                    }
                }
                let mut step_out = 0usize;
                for b in &mut buckets {
                    if b.is_empty() {
                        continue;
                    }
                    let cmp =
                        |a: &(usize, f64), b: &(usize, f64)| match (a.1.is_nan(), b.1.is_nan()) {
                            (true, true) => child_matrix[a.0].metric.cmp(&child_matrix[b.0].metric),
                            (true, false) => std::cmp::Ordering::Greater,
                            (false, true) => std::cmp::Ordering::Less,
                            (false, false) => {
                                let ord = if descending {
                                    b.1.total_cmp(&a.1)
                                } else {
                                    a.1.total_cmp(&b.1)
                                };
                                ord.then_with(|| {
                                    child_matrix[a.0].metric.cmp(&child_matrix[b.0].metric)
                                })
                            }
                        };
                    let take = k.min(b.len());
                    if take < b.len() {
                        b.select_nth_unstable_by(take - 1, cmp);
                        b.truncate(take);
                    }
                    for &(si, v) in b.iter() {
                        step_out += 1;
                        let oi = match out_idx[si] {
                            Some(i) => i,
                            None => {
                                let i = out_series.len();
                                out_idx[si] = Some(i);
                                out_series.push(Series {
                                    metric: child_matrix[si].metric.clone(),
                                    floats: Vec::with_capacity(steps.min(256)),
                                    histograms: Vec::new(),
                                });
                                i
                            }
                        };
                        out_series[oi].floats.push(FPoint {
                            ts: t,
                            val: v,
                            st: 0,
                        });
                    }
                }
                accum_out_samples = accum_out_samples.saturating_add(step_out);
                let peak_here = temp_samples.saturating_add(accum_out_samples);
                if peak_here > self.peak_samples {
                    self.peak_samples = peak_here;
                }
                if peak_here > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory in query execution (limit {SAMPLE_LIMIT})"
                    )));
                }
                match t.checked_add(self.step_ms) {
                    Some(next) if next <= self.end_ms => t = next,
                    _ => break,
                }
            }
            out_series
        } else {
            #[derive(Default, Clone)]
            struct ColState {
                count: usize,
                value: f64,
                c_val: f64,
                mean: f64,
                c_mean: f64,
                aux: f64,
                c_aux: f64,
                incremental: bool,
                non_finite: bool,
                vals: Vec<f64>,
            }
            let mut states = vec![ColState::default(); ng];
            let mut out_series: Vec<Series> = group_labels
                .into_iter()
                .map(|metric| Series {
                    metric,
                    floats: Vec::with_capacity(steps.min(256)),
                    histograms: Vec::new(),
                })
                .collect();
            let q_param = p_scalar.unwrap_or(0.0);
            let mut t = self.start_ms;
            loop {
                self.check()?;
                for st in &mut states {
                    st.count = 0;
                    st.value = 0.0;
                    st.c_val = 0.0;
                    st.mean = 0.0;
                    st.c_mean = 0.0;
                    st.aux = 0.0;
                    st.c_aux = 0.0;
                    st.incremental = false;
                    st.non_finite = false;
                    st.vals.clear();
                }
                for (si, s) in child_matrix.iter().enumerate() {
                    let fi = &mut cursors[si];
                    while *fi < s.floats.len() && s.floats[*fi].ts < t {
                        *fi += 1;
                    }
                    if *fi < s.floats.len() && s.floats[*fi].ts == t {
                        let v = s.floats[*fi].val;
                        *fi += 1;
                        let g = &mut states[group_of[si]];
                        g.count += 1;
                        match op {
                            AggOp::Sum => {
                                if g.count == 1 {
                                    g.value = v;
                                } else {
                                    kahan_add(&mut g.value, &mut g.c_val, v);
                                }
                            }
                            AggOp::Avg => {
                                if g.count == 1 {
                                    g.value = v;
                                    g.mean = v;
                                } else if !g.incremental {
                                    let mut nv = g.value;
                                    let mut nc = g.c_val;
                                    kahan_add(&mut nv, &mut nc, v);
                                    if !nv.is_infinite() || v.is_infinite() {
                                        g.value = nv;
                                        g.c_val = nc;
                                    } else {
                                        g.incremental = true;
                                        let prev_n = (g.count - 1) as f64;
                                        g.mean = g.value / prev_n;
                                        g.c_mean = g.c_val / prev_n;
                                        let n = g.count as f64;
                                        let q = prev_n / n;
                                        g.mean *= q;
                                        g.c_mean *= q;
                                        kahan_add(&mut g.mean, &mut g.c_mean, v / n);
                                    }
                                } else if v.is_infinite() {
                                    g.mean += v;
                                    g.c_mean = 0.0;
                                } else {
                                    let n = g.count as f64;
                                    let q = ((g.count - 1) as f64) / n;
                                    g.mean *= q;
                                    g.c_mean *= q;
                                    kahan_add(&mut g.mean, &mut g.c_mean, v / n);
                                }
                            }
                            AggOp::Min => {
                                if g.count == 1 || g.value.is_nan() || v < g.value {
                                    g.value = v;
                                }
                            }
                            AggOp::Max => {
                                if g.count == 1 || g.value.is_nan() || v > g.value {
                                    g.value = v;
                                }
                            }
                            AggOp::Count | AggOp::Group => {}
                            AggOp::Stddev | AggOp::Stdvar => {
                                if !v.is_finite() {
                                    g.non_finite = true;
                                }
                                if g.count == 1 {
                                    g.mean = v;
                                } else {
                                    let n = g.count as f64;
                                    let d1 = v - (g.mean + g.c_mean);
                                    kahan_add(&mut g.mean, &mut g.c_mean, d1 / n);
                                    let d2 = v - (g.mean + g.c_mean);
                                    kahan_add(&mut g.aux, &mut g.c_aux, d1 * d2);
                                }
                            }
                            AggOp::Quantile => g.vals.push(v),
                            _ => unreachable!(),
                        }
                    }
                }
                let mut step_out = 0usize;
                for (gi, g) in states.iter_mut().enumerate() {
                    if g.count == 0 {
                        continue;
                    }
                    step_out += 1;
                    let out_v = match op {
                        AggOp::Sum => g.value + g.c_val,
                        AggOp::Avg => {
                            if g.incremental {
                                g.mean + g.c_mean
                            } else {
                                let n = g.count as f64;
                                g.value / n + g.c_val / n
                            }
                        }
                        AggOp::Min | AggOp::Max => g.value,
                        AggOp::Count => g.count as f64,
                        AggOp::Group => 1.0,
                        AggOp::Stdvar => {
                            if g.non_finite {
                                f64::NAN
                            } else {
                                ((g.aux + g.c_aux) / (g.count as f64)).max(0.0)
                            }
                        }
                        AggOp::Stddev => {
                            if g.non_finite {
                                f64::NAN
                            } else {
                                ((g.aux + g.c_aux) / (g.count as f64)).max(0.0).sqrt()
                            }
                        }
                        AggOp::Quantile => crate::aggregators::calc_quantile(q_param, &mut g.vals),
                        _ => unreachable!(),
                    };
                    out_series[gi].floats.push(FPoint {
                        ts: t,
                        val: out_v,
                        st: 0,
                    });
                }
                accum_out_samples = accum_out_samples.saturating_add(step_out);
                let peak_here = temp_samples.saturating_add(accum_out_samples);
                if peak_here > self.peak_samples {
                    self.peak_samples = peak_here;
                }
                if peak_here > SAMPLE_LIMIT {
                    return Err(EvalError::Execution(format!(
                        "query processing would load too many samples into memory in query execution (limit {SAMPLE_LIMIT})"
                    )));
                }
                match t.checked_add(self.step_ms) {
                    Some(next) if next <= self.end_ms => t = next,
                    _ => break,
                }
            }
            out_series.retain(|s| !s.floats.is_empty());
            out_series
        };
        let out_total = count_matrix_samples(&out_matrix);
        self.samples_used = out_total;
        if self.samples_used > self.peak_samples {
            self.peak_samples = self.samples_used;
        }
        Ok(out_matrix)
    }
}

fn unwrap_const_scalar(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Paren(inner, _) => unwrap_const_scalar(inner),
        Expr::NumberLiteral(v, _) => Some(*v),
        Expr::Unary { op, expr, .. } => {
            let v = unwrap_const_scalar(expr)?;
            Some(if *op == UnaryOp::Sub { -v } else { v })
        }
        _ => None,
    }
}

fn slice_matrix_at(matrix: &[Series], cursors: &mut [(usize, usize)], ts: i64) -> Vec<Sample> {
    let mut step_vec = Vec::with_capacity(matrix.len());
    for (si, s) in matrix.iter().enumerate() {
        let (fi, hi) = &mut cursors[si];
        while *fi < s.floats.len() && s.floats[*fi].ts < ts {
            *fi += 1;
        }
        if *fi < s.floats.len() && s.floats[*fi].ts == ts {
            step_vec.push(Sample {
                metric: s.metric.clone(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(s.floats[*fi].val),
            });
            *fi += 1;
            continue;
        }
        while *hi < s.histograms.len() && s.histograms[*hi].ts < ts {
            *hi += 1;
        }
        if *hi < s.histograms.len() && s.histograms[*hi].ts == ts {
            step_vec.push(Sample {
                metric: s.metric.clone(),
                ts,
                sample_ts: ts,
                value: SampleValue::Histogram(Box::new(s.histograms[*hi].hist.clone())),
            });
            *hi += 1;
        }
    }
    step_vec
}

pub(super) fn extract_series_at_ts(matrix: &[Series], ts: i64) -> Vec<Sample> {
    let mut out = Vec::with_capacity(matrix.len());
    for s in matrix {
        if let Ok(i) = s.floats.binary_search_by_key(&ts, |p| p.ts) {
            out.push(Sample {
                metric: s.metric.clone(),
                ts,
                sample_ts: ts,
                value: SampleValue::Float(s.floats[i].val),
            });
        } else if let Ok(i) = s.histograms.binary_search_by_key(&ts, |p| p.ts) {
            out.push(Sample {
                metric: s.metric.clone(),
                ts,
                sample_ts: ts,
                value: SampleValue::Histogram(Box::new(s.histograms[i].hist.clone())),
            });
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn append_step_vector(
    res: Vec<Sample>,
    t: i64,
    temp_samples: usize,
    accum_out_samples: &mut usize,
    peak_samples: &mut usize,
    by_metric: &mut HashMap<Labels, usize>,
    out_matrix: &mut Vec<Series>,
) -> Result<(), EvalError> {
    let mut step_out_samples = 0usize;
    for s in res {
        step_out_samples = step_out_samples.saturating_add(match &s.value {
            SampleValue::Float(_) => 1,
            SampleValue::Histogram(h) => h.sample_size(),
        });
        let idx = if let Some(&i) = by_metric.get(&s.metric) {
            i
        } else {
            let i = out_matrix.len();
            by_metric.insert(s.metric.clone(), i);
            out_matrix.push(Series {
                metric: s.metric,
                floats: Vec::new(),
                histograms: Vec::new(),
            });
            i
        };
        match s.value {
            SampleValue::Float(v) => out_matrix[idx].floats.push(FPoint {
                ts: t,
                val: v,
                st: 0,
            }),
            SampleValue::Histogram(h) => out_matrix[idx].histograms.push(HPoint {
                ts: t,
                hist: *h,
                st: 0,
                reset_from_prior: false,
            }),
        }
    }
    *accum_out_samples = accum_out_samples.saturating_add(step_out_samples);
    let peak_here = temp_samples.saturating_add(*accum_out_samples);
    if peak_here > *peak_samples {
        *peak_samples = peak_here;
    }
    if peak_here > SAMPLE_LIMIT {
        return Err(EvalError::Execution(format!(
            "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
        )));
    }
    Ok(())
}

fn count_matrix_samples(matrix: &[Series]) -> usize {
    matrix
        .iter()
        .map(|s| {
            s.floats.len()
                + s.histograms
                    .iter()
                    .map(|h| h.hist.sample_size())
                    .sum::<usize>()
        })
        .sum()
}

fn pointwise_vector_func_arg(func: &str, args: &[Expr]) -> Option<usize> {
    let v_idx = match func {
        "abs" | "ceil" | "floor" | "exp" | "ln" | "log2" | "log10" | "sqrt" | "sgn" | "deg"
        | "rad" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh"
        | "asinh" | "acosh" | "atanh" | "round" | "clamp" | "clamp_min" | "clamp_max" | "sort"
        | "sort_desc" | "histogram_count" | "histogram_sum" | "histogram_avg"
        | "histogram_stddev" | "histogram_stdvar" => 0,
        "histogram_quantile" => 1,
        _ => return None,
    };
    if v_idx >= args.len() {
        return None;
    }
    for (ai, a) in args.iter().enumerate() {
        if ai == v_idx {
            continue;
        }
        unwrap_const_scalar(a)?;
    }
    Some(v_idx)
}

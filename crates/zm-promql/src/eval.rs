//! Pure-Rust Prometheus 3.17.0 PromQL evaluator.
//! Evaluates instant, range, and subquery expressions directly over `Queryable`
//! without any CGO boundary, JSON matcher roundtrips, or 25ms polling goroutines.
use crate::{
    aggregators::{AggPositions, evaluate_aggregation, kahan_add},
    ast::*,
    format::{format_error_json, format_eval_json},
    functions::{
        BorrowedRangeScratch, FuncArg, FuncContext, FuncOut, can_eval_range_float_borrowed,
        eval_function, eval_range_float_borrowed, range_func_keeps_name,
    },
    matcher::CompiledSelector,
    options::{DEFAULT_SUBQUERY_STEP_MS, EvalParams, SAMPLE_LIMIT},
    parser::{can_slide, extract_batch_plan, parse_expr},
    value::*,
};
use anyhow::Result;
use hashbrown::HashMap;
use rayon::prelude::*;
use std::{
    borrow::Cow,
    time::{Duration, Instant},
};

#[derive(Debug, thiserror::Error)]
pub enum EvalError {
    #[error("query timed out")]
    Timeout,
    #[error("query was canceled")]
    Canceled,
    #[error("{0}")]
    BadData(String),
    #[error("{0}")]
    Execution(String),
}

pub struct EvalOutput {
    pub status: u16,
    pub body: Vec<u8>,
    pub slide_limit: usize,
}

pub fn evaluate_http(
    db: &dyn Queryable,
    expr_text: &str,
    params: &EvalParams,
    stats_param: &str,
) -> EvalOutput {
    let start_wall = Instant::now();
    let expr = match parse_expr(expr_text) {
        Ok(e) => e,
        Err(e) => {
            return EvalOutput {
                status: 400,
                body: format_error_json("bad_data", &format!("invalid parameter \"query\": {e}")),
                slide_limit: 0,
            };
        }
    };
    let is_range = params.step_ns > 0;
    if is_range && matches!(expr.value_type(), ValueType::Matrix | ValueType::String) {
        return EvalOutput {
            status: 400,
            body: format_error_json(
                "bad_data",
                &format!(
                    "invalid expression type {:?} for range query, must be Scalar or instant Vector",
                    expr.value_type().as_str()
                ),
            ),
            slide_limit: 0,
        };
    }

    let step_ms = if is_range {
        (params.step_ns / 1_000_000).max(1)
    } else {
        0
    };
    let slidable =
        is_range && stats_param.is_empty() && params.limit == 0 && can_slide(&expr, step_ms);

    // Fast-path: direct Rust batch execution returning final Prometheus JSON directly!
    let mut root_batch_attempted = false;
    if stats_param.is_empty()
        && params.limit == 0
        && !db.is_cancelled()
        && let Some(plan) = extract_batch_plan(
            &expr,
            params.start_ms,
            params.end_ms,
            params.step_ns,
            params.lookback_ns,
        )
        && let Ok(sel) = CompiledSelector::from_matchers(plan.matchers.clone())
    {
        root_batch_attempted = true;
        if let Some(Ok(json_body)) = db.try_batch(&plan, &sel)
            && !db.is_cancelled()
        {
            return EvalOutput {
                status: 200,
                body: json_body,
                slide_limit: if slidable { SAMPLE_LIMIT } else { 0 },
            };
        }
    }

    let timeout = Duration::from_nanos(params.timeout_ns.max(1) as u64);
    let mut expr = expr;
    let query_range_ms = params.end_ms.saturating_sub(params.start_ms);
    if let Err(e) = resolve_dynamic_durations(&mut expr, step_ms, query_range_ms) {
        return EvalOutput {
            status: 400,
            body: format_error_json("bad_data", &format!("invalid parameter \"query\": {e}")),
            slide_limit: 0,
        };
    }
    let mut engine = Evaluator {
        db,
        expr_text,
        start_ms: params.start_ms,
        end_ms: params.end_ms,
        step_ms,
        lookback_ms: params.effective_lookback_ms(),
        use_start_timestamps: params.use_start == 1,
        deadline: start_wall + timeout,
        samples_used: 0,
        peak_samples: 0,
        total_queryable: 0,
        samples_read: 0,
        series_touched: 0,
        range_step_idx: 0,
        stats_hint_mode: false,
        allow_sub_batch: stats_param.is_empty() && !root_batch_attempted,
        annos: Annotations::default(),
        prefetched: HashMap::new(),
        batch_nodes: HashMap::new(),
        batch_range_cache: HashMap::new(),
        batch_instant_cache: HashMap::new(),
    };

    let result = engine.exec(&expr, is_range);
    match result {
        Ok(mut val) => {
            if !stats_param.is_empty() && stats_param != "true" && stats_param != "all" {
                engine.annos.warn(format!(
                    "value {stats_param:?} for parameter \"stats\" is deprecated and will be rejected in the next major release, use \"true\" or \"all\""
                ));
            }
            if params.limit > 0 {
                let lim = params.limit as usize;
                match &mut val {
                    EvalValue::Vector(v) if v.len() > lim => {
                        v.truncate(lim);
                        engine.annos.warn("results truncated due to limit");
                    }
                    EvalValue::Matrix(m) if m.len() > lim => {
                        m.truncate(lim);
                        engine.annos.warn("results truncated due to limit");
                    }
                    _ => {}
                }
            }
            let elapsed = start_wall.elapsed().as_secs_f64();
            let stats = (!stats_param.is_empty()).then_some(QueryStats {
                total_queryable_samples: engine.total_queryable as i64,
                samples_read: engine.samples_read as i64,
                series_touched: engine.series_touched as i64,
                peak_samples: engine.peak_samples as i64,
                eval_total_time_secs: elapsed,
                exec_total_time_secs: elapsed,
            });
            let slide_limit = if slidable && engine.annos.is_empty() {
                SAMPLE_LIMIT
            } else {
                0
            };
            EvalOutput {
                status: 200,
                body: format_eval_json(&val, &engine.annos, expr_text, stats.as_ref()),
                slide_limit,
            }
        }
        Err(EvalError::Timeout) => EvalOutput {
            status: 503,
            body: format_error_json("timeout", "query timed out"),
            slide_limit: 0,
        },
        Err(EvalError::Canceled) => EvalOutput {
            status: 499,
            body: format_error_json("canceled", "query was canceled"),
            slide_limit: 0,
        },
        Err(EvalError::BadData(msg)) => EvalOutput {
            status: 400,
            body: format_error_json("bad_data", &msg),
            slide_limit: 0,
        },
        Err(EvalError::Execution(msg)) => EvalOutput {
            status: 422,
            body: format_error_json("execution", &msg),
            slide_limit: 0,
        },
    }
}

struct BorrowedSeriesOut {
    series: Option<Series>,
    max_win_samples: usize,
    total_queryable: usize,
    samples_read: usize,
    annos: Annotations,
}

struct Evaluator<'a> {
    db: &'a dyn Queryable,
    expr_text: &'a str,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    lookback_ms: i64,
    use_start_timestamps: bool,
    deadline: Instant,
    samples_used: usize,
    peak_samples: usize,
    total_queryable: usize,
    samples_read: usize,
    series_touched: usize,
    range_step_idx: usize,
    stats_hint_mode: bool,
    allow_sub_batch: bool,
    annos: Annotations,
    /// Keyed by pointer address of `VectorSelector` in the immutable AST.
    prefetched: HashMap<usize, Vec<SelectedSeries>>,
    /// Subtree nodes eligible for batch pushdown (keyed by `*const Expr as usize`).
    batch_nodes: HashMap<usize, BatchPlan>,
    /// Cached range batch results for subtrees evaluated via `eval_range_stepwise`.
    batch_range_cache: HashMap<usize, Vec<Series>>,
    /// Cached instant batch results for subtrees evaluated via `eval_at`.
    batch_instant_cache: HashMap<usize, Vec<Sample>>,
}

impl<'a> Evaluator<'a> {
    fn check(&self) -> Result<(), EvalError> {
        if self.db.is_cancelled() {
            return Err(EvalError::Canceled);
        }
        if Instant::now() >= self.deadline {
            return Err(EvalError::Timeout);
        }
        Ok(())
    }

    fn charge_samples(&mut self, n: usize) -> Result<(), EvalError> {
        self.samples_used = self.samples_used.saturating_add(n);
        if self.samples_used > self.peak_samples {
            self.peak_samples = self.samples_used;
        }
        if self.samples_used > SAMPLE_LIMIT {
            return Err(EvalError::Execution(format!(
                "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
            )));
        }
        Ok(())
    }

    fn exec(&mut self, expr: &Expr, is_range: bool) -> Result<EvalValue, EvalError> {
        self.check()?;
        if self.allow_sub_batch {
            let step_ns = if is_range {
                self.step_ms.saturating_mul(1_000_000)
            } else {
                0
            };
            let lookback_ns = self.lookback_ms.saturating_mul(1_000_000);
            collect_batch_subtrees(
                expr,
                self.start_ms,
                self.end_ms,
                step_ns,
                lookback_ns,
                &mut self.batch_nodes,
            );
        }
        self.prefetch(expr, self.start_ms, self.end_ms, 0, 0)?;
        if !is_range {
            self.range_step_idx = 0;
            let mut val = self.eval_at(expr, self.start_ms)?;
            let mut inner = expr;
            while let Expr::Paren(p, _) = inner {
                inner = p;
            }
            if let Expr::MatrixSelector(ms) = inner
                && (ms.vector.anchored || ms.vector.smoothed)
                && let EvalValue::Matrix(ref mut mat) = val
            {
                let eval_ts = self
                    .resolve_at(
                        ms.vector.timestamp_ms,
                        ms.vector.start_or_end,
                        self.start_ms,
                    )
                    .saturating_sub(ms.vector.offset_ms);
                let range_start = eval_ts.saturating_sub(ms.range_ms);
                extend_direct_matrix(
                    mat,
                    range_start,
                    eval_ts,
                    self.lookback_ms,
                    ms.vector.smoothed,
                    self.use_start_timestamps,
                );
            }
            return Ok(val);
        }
        // Bottom-up series-by-series matrix evaluation for common range trees
        // (matching Prometheus peakSamples / samplesRead accounting and avoiding
        // repeated label clones across range steps).
        if let Some(mut matrix) = self.try_eval_range_matrix(expr)? {
            matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
            return Ok(EvalValue::Matrix(matrix));
        }
        self.eval_range_stepwise(expr)
    }

    fn eval_range_stepwise(&mut self, expr: &Expr) -> Result<EvalValue, EvalError> {
        let mut by_metric: HashMap<Labels, usize> = HashMap::new();
        let mut matrix: Vec<Series> = Vec::new();
        let mut t = self.start_ms;
        let mut step_idx = 0usize;
        loop {
            self.check()?;
            self.range_step_idx = step_idx;
            let step_val = self.eval_at(expr, t)?;
            let samples = match step_val {
                EvalValue::Vector(v) => v,
                EvalValue::Scalar(_, s) => vec![Sample {
                    metric: Labels::empty(),
                    ts: t,
                    sample_ts: t,
                    value: SampleValue::Float(s),
                }],
                _ => {
                    return Err(EvalError::Execution(
                        "unexpected value type in range evaluation".into(),
                    ));
                }
            };
            for s in samples {
                self.charge_samples(match &s.value {
                    SampleValue::Float(_) => 1,
                    SampleValue::Histogram(h) => h.sample_size(),
                })?;
                let idx = if let Some(&i) = by_metric.get(&s.metric) {
                    i
                } else {
                    let i = matrix.len();
                    by_metric.insert(s.metric.clone(), i);
                    matrix.push(Series {
                        metric: s.metric,
                        floats: Vec::new(),
                        histograms: Vec::new(),
                    });
                    i
                };
                match s.value {
                    SampleValue::Float(v) => matrix[idx].floats.push(FPoint {
                        ts: t,
                        val: v,
                        st: 0,
                    }),
                    SampleValue::Histogram(h) => matrix[idx].histograms.push(HPoint {
                        ts: t,
                        hist: *h,
                        st: 0,
                        reset_from_prior: false,
                    }),
                }
            }
            step_idx += 1;
            match t.checked_add(self.step_ms) {
                Some(next) if next <= self.end_ms => t = next,
                _ => break,
            }
        }
        matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
        Ok(EvalValue::Matrix(matrix))
    }

    fn try_eval_batch_subtree(&mut self, expr: &Expr) -> Result<Option<Vec<Series>>, EvalError> {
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

    fn try_eval_range_matrix(&mut self, expr: &Expr) -> Result<Option<Vec<Series>>, EvalError> {
        if let Some(matrix) = self.try_eval_batch_subtree(expr)? {
            return Ok(Some(matrix));
        }
        match expr {
            Expr::Paren(inner, _) => self.try_eval_range_matrix(inner),
            Expr::Unary {
                op, expr: inner, ..
            } => {
                let Some(mut matrix) = self.try_eval_range_matrix(inner)? else {
                    return Ok(None);
                };
                if *op == UnaryOp::Sub {
                    for s in &mut matrix {
                        s.metric = s.metric.drop_name();
                        for p in &mut s.floats {
                            p.val = -p.val;
                        }
                        for h in &mut s.histograms {
                            h.hist.mul(-1.0);
                        }
                    }
                    if matrix.len() > 1 {
                        let mut seen: HashMap<&Labels, ()> = HashMap::with_capacity(matrix.len());
                        for s in &matrix {
                            if seen.insert(&s.metric, ()).is_some() {
                                return Err(EvalError::Execution(
                                    "vector cannot contain metrics with the same labelset".into(),
                                ));
                            }
                        }
                    }
                }
                Ok(Some(matrix))
            }
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
                return_bool,
                pos,
            } => {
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
                let temp_samples = self.samples_used;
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
                    let step_val =
                        self.eval_binary(*op, lv, rv, matching.as_ref(), *return_bool, t, *pos)?;
                    if let EvalValue::Vector(res) = step_val {
                        append_step_vector(
                            res,
                            t,
                            temp_samples,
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
            Expr::Call { func, args, pos } => {
                // Point-wise vector functions (e.g. abs/round/clamp/sort_desc/histogram_quantile)
                // wrapping a bottom-up range matrix child.
                if let Some(v_idx) = pointwise_vector_func_arg(func, args)
                    && let Some(child_matrix) = self.try_eval_range_matrix(&args[v_idx])?
                {
                    let temp_samples = self.samples_used;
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
                            call_pos: *pos,
                            raw_args: args,
                            annos: &mut self.annos,
                        };
                        if let FuncOut::Vector(res) = eval_function(func, evaluated, &mut fctx)
                            .map_err(|e| EvalError::Execution(e.to_string()))?
                        {
                            append_step_vector(
                                res,
                                t,
                                temp_samples,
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
                    return Ok(Some(out_matrix));
                }
                // Only handle single-matrix-arg functions whose other args are scalar/string literals
                // or constant expressions (like rate, increase, *_over_time, quantile_over_time, etc.).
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
                if vs.smoothed && !matches!(func.as_str(), "delta" | "increase" | "rate") {
                    return Err(EvalError::Execution(format!(
                        "smoothed modifier can only be used with: delta, increase, rate - not with {func}"
                    )));
                }
                if vs.anchored
                    && !matches!(
                        func.as_str(),
                        "changes" | "delta" | "increase" | "rate" | "resets"
                    )
                {
                    return Err(EvalError::Execution(format!(
                        "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {func}"
                    )));
                }
                if matches!(func.as_str(), "absent_over_time") {
                    return Ok(None);
                }
                let key = vs as *const VectorSelector as usize;
                let prefetched_slice = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
                let series_count = prefetched_slice.len();
                let mut out_matrix: Vec<Series> = Vec::with_capacity(series_count);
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
                let base_samples = self.samples_used;
                let mut accum_out_samples = 0usize;

                // Check if all prefetched series are pure-float and the function supports
                // zero-copy borrowed slice evaluation (no per-step Vec/Labels clones + rayon parallel).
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
                    let db = self.db;
                    let deadline = self.deadline;
                    let start_ms = self.start_ms;
                    let end_ms = self.end_ms;
                    let step_ms = self.step_ms;
                    let lookback_ms = self.lookback_ms;
                    let use_st = self.use_start_timestamps;
                    let raw_matrix_arg = &args[m_idx];
                    let keeps_name = range_func_keeps_name(func);
                    let monotonic = vs.timestamp_ms.is_none()
                        && vs.start_or_end.is_none()
                        && !vs.anchored
                        && !vs.smoothed;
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
                                let (lo, hi) = if vs.anchored || vs.smoothed {
                                    let first = clean
                                        .partition_point(|p| p.ts <= range_start)
                                        .saturating_sub(1);
                                    let last = if vs.smoothed {
                                        let pos = clean.partition_point(|p| p.ts < eval_ts);
                                        (pos + 1).min(n)
                                    } else {
                                        clean.partition_point(|p| p.ts <= eval_ts)
                                    };
                                    (first.min(last), last)
                                } else {
                                    let first = clean.partition_point(|p| p.ts <= range_start);
                                    let last = clean.partition_point(|p| p.ts <= eval_ts);
                                    (first, last)
                                };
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
                            let refetch = step_idx == 0
                                || (vs.timestamp_ms.is_none() && vs.start_or_end.is_none());
                            if refetch {
                                if step_idx == 0 {
                                    samples_read += win_samples;
                                } else {
                                    samples_read += count_samples_after(
                                        slice,
                                        &[],
                                        eval_ts.saturating_sub(step_ms),
                                    );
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

                    let use_parallel = series_count >= 16
                        && series_count.saturating_mul(step_ts_list.len()) >= 2048;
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
                    if out_matrix.len() > 1 {
                        let mut seen: HashMap<&Labels, ()> =
                            HashMap::with_capacity(out_matrix.len());
                        for s in &out_matrix {
                            if seen.insert(&s.metric, ()).is_some() {
                                return Err(EvalError::Execution(
                                    "vector cannot contain metrics with the same labelset".into(),
                                ));
                            }
                        }
                    }
                    return Ok(Some(out_matrix));
                }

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
                            let (f_lo, f_hi) = if vs.anchored || vs.smoothed {
                                let first = s
                                    .floats
                                    .partition_point(|p| p.ts <= range_start)
                                    .saturating_sub(1);
                                let last = if vs.smoothed {
                                    let pos = s.floats.partition_point(|p| p.ts < eval_ts);
                                    (pos + 1).min(s.floats.len())
                                } else {
                                    s.floats.partition_point(|p| p.ts <= eval_ts)
                                };
                                (first.min(last), last)
                            } else {
                                let first = s.floats.partition_point(|p| p.ts <= range_start);
                                let last = s.floats.partition_point(|p| p.ts <= eval_ts);
                                (first, last)
                            };
                            let floats: Vec<FPoint> = s.floats[f_lo..f_hi]
                                .iter()
                                .copied()
                                .filter(|p| !is_stale_nan(p.val))
                                .collect();
                            let (h_lo, h_hi) = if vs.anchored || vs.smoothed {
                                let first = s
                                    .histograms
                                    .partition_point(|p| p.ts <= range_start)
                                    .saturating_sub(1);
                                let last = if vs.smoothed {
                                    let pos = s.histograms.partition_point(|p| p.ts < eval_ts);
                                    (pos + 1).min(s.histograms.len())
                                } else {
                                    s.histograms.partition_point(|p| p.ts <= eval_ts)
                                };
                                (first.min(last), last)
                            } else {
                                let first = s.histograms.partition_point(|p| p.ts <= range_start);
                                let last = s.histograms.partition_point(|p| p.ts <= eval_ts);
                                (first, last)
                            };
                            let histograms: Vec<HPoint> = s.histograms[h_lo..h_hi]
                                .iter()
                                .filter(|p| !p.hist.is_stale())
                                .cloned()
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
                        let refetch = step_idx == 0
                            || (vs.timestamp_ms.is_none() && vs.start_or_end.is_none());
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
                            call_pos: *pos,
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
                                SampleValue::Float(v) => {
                                    out_floats.push(FPoint { ts, val: v, st: 0 })
                                }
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
                // Check for duplicate output labelsets across series (same as ensure_unique_labels).
                if out_matrix.len() > 1 {
                    let mut seen: HashMap<&Labels, ()> = HashMap::with_capacity(out_matrix.len());
                    for s in &out_matrix {
                        if seen.insert(&s.metric, ()).is_some() {
                            return Err(EvalError::Execution(
                                "vector cannot contain metrics with the same labelset".into(),
                            ));
                        }
                    }
                }
                Ok(Some(out_matrix))
            }
            Expr::Aggregate {
                op,
                expr: inner,
                param,
                grouping,
                without,
                pos,
            } => {
                // Only accelerate aggregations whose child evaluates as a bottom-up range matrix
                // and whose optional param is constant or absent.
                if let Some(p) = param
                    && !matches!(
                        p.as_ref(),
                        Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _)
                    )
                {
                    return Ok(None);
                }
                let Some(child_matrix) = self.try_eval_range_matrix(inner)? else {
                    return Ok(None);
                };
                let (p_scalar, p_str) = match param.as_deref() {
                    Some(Expr::NumberLiteral(v, _)) => (Some(*v), None),
                    Some(Expr::StringLiteral(s, raw, _)) => {
                        (None, Some((s.as_str(), raw.as_slice())))
                    }
                    _ => (None, None),
                };
                // Columnar matrix aggregation fast path for pure-float matrices:
                // pre-computes group membership once across all steps with zero per-step
                // `Labels` cloning or `HashMap` rebuilding.
                let pure_float = child_matrix.iter().all(|s| s.histograms.is_empty());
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
                        AggOp::Topk | AggOp::Bottomk => {
                            p_scalar.is_some_and(|k| k.is_finite() && k >= 1.0)
                        }
                        _ => false,
                    };
                if columnar_ok {
                    let temp_samples = self.samples_used;
                    let steps = ((self.end_ms - self.start_ms) / self.step_ms + 1) as usize;
                    let mut cursors: Vec<usize> = vec![0; child_matrix.len()];
                    let mut group_of: Vec<usize> = Vec::with_capacity(child_matrix.len());
                    let mut group_map: HashMap<Labels, usize> = HashMap::new();
                    let mut group_labels: Vec<Labels> = Vec::new();
                    for s in &child_matrix {
                        let gk = if *without {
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
                        let p = p_scalar.unwrap();
                        let k = if p >= usize::MAX as f64 {
                            usize::MAX
                        } else {
                            p as usize
                        };
                        let descending = *op == AggOp::Topk;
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
                                let cmp = |a: &(usize, f64), b: &(usize, f64)| match (
                                    a.1.is_nan(),
                                    b.1.is_nan(),
                                ) {
                                    (true, true) => {
                                        child_matrix[a.0].metric.cmp(&child_matrix[b.0].metric)
                                    }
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
                            let peak_here = temp_samples + step_out;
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
                                floats: Vec::with_capacity(steps),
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
                                                if !nv.is_infinite() {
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
                                    AggOp::Quantile => {
                                        crate::aggregators::calc_quantile(q_param, &mut g.vals)
                                    }
                                    _ => unreachable!(),
                                };
                                out_series[gi].floats.push(FPoint {
                                    ts: t,
                                    val: out_v,
                                    st: 0,
                                });
                            }
                            let peak_here = temp_samples + step_out;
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
                    return Ok(Some(out_matrix));
                }
                let temp_samples = self.samples_used;
                let mut cursors: Vec<(usize, usize)> = vec![(0, 0); child_matrix.len()];
                let mut by_metric: HashMap<Labels, usize> = HashMap::new();
                let mut out_matrix: Vec<Series> = Vec::new();
                let mut t = self.start_ms;
                loop {
                    self.check()?;
                    let mut step_vec = Vec::with_capacity(child_matrix.len());
                    for (si, s) in child_matrix.iter().enumerate() {
                        let (fi, hi) = &mut cursors[si];
                        while *fi < s.floats.len() && s.floats[*fi].ts < t {
                            *fi += 1;
                        }
                        if *fi < s.floats.len() && s.floats[*fi].ts == t {
                            step_vec.push(Sample {
                                metric: s.metric.clone(),
                                ts: t,
                                sample_ts: t,
                                value: SampleValue::Float(s.floats[*fi].val),
                            });
                            *fi += 1;
                            continue;
                        }
                        while *hi < s.histograms.len() && s.histograms[*hi].ts < t {
                            *hi += 1;
                        }
                        if *hi < s.histograms.len() && s.histograms[*hi].ts == t {
                            step_vec.push(Sample {
                                metric: s.metric.clone(),
                                ts: t,
                                sample_ts: t,
                                value: SampleValue::Histogram(Box::new(
                                    s.histograms[*hi].hist.clone(),
                                )),
                            });
                            *hi += 1;
                        }
                    }
                    let positions = AggPositions {
                        agg_pos: *pos,
                        expr_pos: inner.pos(),
                        param_pos: param.as_deref().map_or(*pos, Expr::pos),
                    };
                    let res = evaluate_aggregation(
                        *op,
                        step_vec,
                        p_scalar,
                        p_str,
                        grouping,
                        *without,
                        t,
                        positions,
                        &mut self.annos,
                    )
                    .map_err(|e| EvalError::Execution(e.to_string()))?;
                    let mut step_out_samples = 0usize;
                    for s in res {
                        step_out_samples += match &s.value {
                            SampleValue::Float(_) => 1,
                            SampleValue::Histogram(h) => h.sample_size(),
                        };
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
                    let peak_here = temp_samples + step_out_samples;
                    if peak_here > self.peak_samples {
                        self.peak_samples = peak_here;
                    }
                    if peak_here > SAMPLE_LIMIT {
                        return Err(EvalError::Execution(format!(
                            "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
                        )));
                    }
                    match t.checked_add(self.step_ms) {
                        Some(next) if next <= self.end_ms => t = next,
                        _ => break,
                    }
                }
                let out_total: usize = out_matrix
                    .iter()
                    .map(|s| {
                        s.floats.len()
                            + s.histograms
                                .iter()
                                .map(|h| h.hist.sample_size())
                                .sum::<usize>()
                    })
                    .sum();
                self.samples_used = out_total;
                if self.samples_used > self.peak_samples {
                    self.peak_samples = self.samples_used;
                }
                Ok(Some(out_matrix))
            }
            _ => Ok(None),
        }
    }

    fn resolve_at(&self, ts_opt: Option<i64>, soe: Option<StartOrEnd>, fallback: i64) -> i64 {
        match (ts_opt, soe) {
            (Some(t), _) => t,
            (None, Some(StartOrEnd::Start)) => self.start_ms,
            (None, Some(StartOrEnd::End)) => self.end_ms,
            (None, None) => fallback,
        }
    }

    /// Recursively pre-fetch every selector in the AST once with exact Prometheus bounds.
    fn prefetch(
        &mut self,
        expr: &Expr,
        start: i64,
        end: i64,
        extra_range: i64,
        extra_offset: i64,
    ) -> Result<(), EvalError> {
        self.check()?;
        if self
            .batch_nodes
            .contains_key(&(expr as *const Expr as usize))
        {
            return Ok(());
        }
        match expr {
            Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _) => Ok(()),
            Expr::Paren(inner, _) | Expr::Unary { expr: inner, .. } => {
                self.prefetch(inner, start, end, extra_range, extra_offset)
            }
            Expr::VectorSelector(vs) => {
                let s = self.resolve_at(vs.timestamp_ms, vs.start_or_end, start);
                let e = self.resolve_at(vs.timestamp_ms, vs.start_or_end, end);
                let pinned = vs.timestamp_ms.is_some() || vs.start_or_end.is_some();
                let offset = if pinned {
                    vs.offset_ms
                } else {
                    vs.offset_ms.saturating_add(extra_offset)
                };
                let lo = s
                    .saturating_sub(offset)
                    .saturating_sub(extra_range)
                    .saturating_sub(self.lookback_ms)
                    .saturating_add(1);
                let hi = if vs.smoothed {
                    e.saturating_sub(offset).saturating_add(self.lookback_ms)
                } else {
                    e.saturating_sub(offset)
                };
                self.fetch_selector(vs, lo, hi)
            }
            Expr::MatrixSelector(ms) => {
                let vs = &ms.vector;
                let s = self.resolve_at(vs.timestamp_ms, vs.start_or_end, start);
                let e = self.resolve_at(vs.timestamp_ms, vs.start_or_end, end);
                let pinned = vs.timestamp_ms.is_some() || vs.start_or_end.is_some();
                let offset = if pinned {
                    vs.offset_ms
                } else {
                    vs.offset_ms.saturating_add(extra_offset)
                };
                let lb = if vs.anchored || vs.smoothed {
                    self.lookback_ms
                } else {
                    0
                };
                let lo = s
                    .saturating_sub(offset)
                    .saturating_sub(ms.range_ms)
                    .saturating_sub(extra_range)
                    .saturating_sub(lb);
                let hi = if vs.smoothed {
                    e.saturating_sub(offset).saturating_add(self.lookback_ms)
                } else {
                    e.saturating_sub(offset)
                };
                self.fetch_selector(vs, lo, hi)
            }
            Expr::Subquery(sq) => {
                let s = self.resolve_at(sq.timestamp_ms, sq.start_or_end, start);
                let e = self.resolve_at(sq.timestamp_ms, sq.start_or_end, end);
                let step = if sq.step_ms > 0 {
                    sq.step_ms
                } else {
                    DEFAULT_SUBQUERY_STEP_MS
                };
                let offset = sq.offset_ms.saturating_add(extra_offset);
                let sq_start = align_subquery_start(s.saturating_sub(sq.range_ms), step);
                self.prefetch(&sq.expr, sq_start, e, extra_range, offset)
            }
            Expr::Binary { lhs, rhs, .. } => {
                self.prefetch(lhs, start, end, extra_range, extra_offset)?;
                self.prefetch(rhs, start, end, extra_range, extra_offset)
            }
            Expr::Aggregate { expr, param, .. } => {
                if let Some(p) = param {
                    self.prefetch(p, start, end, extra_range, extra_offset)?;
                }
                self.prefetch(expr, start, end, extra_range, extra_offset)
            }
            Expr::Call { args, .. } => {
                for a in args {
                    self.prefetch(a, start, end, extra_range, extra_offset)?;
                }
                Ok(())
            }
        }
    }

    fn fetch_selector(&mut self, vs: &VectorSelector, lo: i64, hi: i64) -> Result<(), EvalError> {
        let key = vs as *const VectorSelector as usize;
        let sel = CompiledSelector::from_matchers(vs.matchers.clone())
            .map_err(|e| EvalError::BadData(e.to_string()))?;
        let rows = self
            .db
            .select(lo, hi, &sel)
            .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
        self.series_touched += rows.len();
        self.prefetched.insert(key, rows);
        Ok(())
    }

    fn eval_at(&mut self, expr: &Expr, ts: i64) -> Result<EvalValue, EvalError> {
        self.check()?;
        let expr_key = expr as *const Expr as usize;
        if let Some(series) = self.batch_range_cache.get(&expr_key) {
            return Ok(EvalValue::Vector(extract_series_at_ts(series, ts)));
        }
        if let Some(vec) = self.batch_instant_cache.get(&expr_key) {
            return Ok(EvalValue::Vector(vec.clone()));
        }
        if self.batch_nodes.contains_key(&expr_key)
            && let Some(series) = self.try_eval_batch_subtree(expr)?
        {
            if self.step_ms > 0 {
                let out = extract_series_at_ts(&series, ts);
                self.batch_range_cache.insert(expr_key, series);
                return Ok(EvalValue::Vector(out));
            } else {
                let vec = extract_series_at_ts(&series, ts);
                self.batch_instant_cache.insert(expr_key, vec.clone());
                return Ok(EvalValue::Vector(vec));
            }
        }
        match expr {
            Expr::NumberLiteral(v, _) => Ok(EvalValue::Scalar(ts, *v)),
            Expr::StringLiteral(s, _, _) => Ok(EvalValue::String(ts, s.clone())),
            Expr::Paren(inner, _) => self.eval_at(inner, ts),
            Expr::Unary { op, expr, .. } => {
                let mut val = self.eval_at(expr, ts)?;
                if *op == UnaryOp::Sub {
                    match &mut val {
                        EvalValue::Scalar(_, s) => *s = -*s,
                        EvalValue::Vector(vec) => {
                            for sample in vec.iter_mut() {
                                sample.metric = sample.metric.drop_name();
                                match &mut sample.value {
                                    SampleValue::Float(f) => *f = -*f,
                                    SampleValue::Histogram(h) => h.mul(-1.0),
                                }
                            }
                            ensure_unique_labels(vec)?;
                        }
                        _ => {}
                    }
                }
                Ok(val)
            }
            Expr::VectorSelector(vs) => {
                let eval_ts = self
                    .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
                    .saturating_sub(vs.offset_ms);
                let lo = eval_ts.saturating_sub(self.lookback_ms);
                let key = vs as *const VectorSelector as usize;
                let series = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
                let mut out = Vec::new();
                for s in series {
                    // Find latest sample in (lo, eval_ts] across both floats and histograms!
                    let f_idx = s.floats.partition_point(|p| p.ts <= eval_ts);
                    let f_cand = (f_idx > 0)
                        .then(|| s.floats[f_idx - 1])
                        .filter(|p| p.ts > lo);
                    let h_idx = s.histograms.partition_point(|p| p.ts <= eval_ts);
                    let h_cand = (h_idx > 0)
                        .then(|| &s.histograms[h_idx - 1])
                        .filter(|p| p.ts > lo);
                    if vs.smoothed {
                        let hi_lb = eval_ts.saturating_add(self.lookback_ms);
                        let f_in_win: Vec<FPoint> = s
                            .floats
                            .iter()
                            .copied()
                            .filter(|p| p.ts > lo && p.ts <= hi_lb && !is_stale_nan(p.val))
                            .collect();
                        let h_in_win: Vec<&HPoint> = s
                            .histograms
                            .iter()
                            .filter(|p| p.ts > lo && p.ts <= hi_lb && !p.hist.is_stale())
                            .collect();
                        if !f_in_win.is_empty() && !h_in_win.is_empty() {
                            let mname = s.metric.get("__name__");
                            self.annos.warn_at(
                                format!(
                                    "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                                    go_quote_bytes(mname.as_bytes())
                                ),
                                vs.pos,
                            );
                            continue;
                        }
                        if !h_in_win.is_empty() {
                            let i = h_in_win.partition_point(|p| p.ts < eval_ts);
                            if i < h_in_win.len() && h_in_win[i].ts == eval_ts {
                                self.total_queryable += h_in_win[i].hist.sample_size();
                                self.samples_read += h_in_win[i].hist.sample_size();
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: eval_ts,
                                    value: SampleValue::Histogram(Box::new(
                                        h_in_win[i].hist.clone(),
                                    )),
                                });
                            } else if i > 0 && i < h_in_win.len() {
                                let prev = h_in_win[i - 1];
                                let next = h_in_win[i];
                                if prev.hist.is_custom() != next.hist.is_custom() {
                                    let mname = s.metric.get("__name__");
                                    self.annos.warn_at(
                                        format!(
                                            "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                                            go_quote_bytes(mname.as_bytes())
                                        ),
                                        vs.pos,
                                    );
                                    continue;
                                }
                                let is_counter = prev.hist.counter_reset_hint
                                    != crate::histogram::CounterResetHint::GaugeType
                                    || next.hist.counter_reset_hint
                                        != crate::histogram::CounterResetHint::GaugeType;
                                if let Ok(h) = crate::functions::interpolate_histograms(
                                    &prev.hist, prev.ts, &next.hist, next.ts, eval_ts, is_counter,
                                ) {
                                    self.total_queryable += h.sample_size();
                                    self.samples_read += h.sample_size();
                                    out.push(Sample {
                                        metric: s.metric.clone(),
                                        ts,
                                        sample_ts: eval_ts,
                                        value: SampleValue::Histogram(Box::new(h)),
                                    });
                                }
                            } else if i > 0 {
                                let mut h = h_in_win[i - 1].hist.clone();
                                h.counter_reset_hint = crate::histogram::CounterResetHint::Unknown;
                                self.total_queryable += h.sample_size();
                                self.samples_read += h.sample_size();
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: eval_ts,
                                    value: SampleValue::Histogram(Box::new(h)),
                                });
                            }
                            continue;
                        }
                        if !f_in_win.is_empty() {
                            let i = f_in_win.partition_point(|p| p.ts < eval_ts);
                            let val_opt = if i < f_in_win.len() && f_in_win[i].ts == eval_ts {
                                Some(f_in_win[i].val)
                            } else if i > 0 && i < f_in_win.len() {
                                let p1 = f_in_win[i - 1];
                                let p2 = f_in_win[i];
                                Some(
                                    p1.val
                                        + (p2.val - p1.val) * ((eval_ts - p1.ts) as f64)
                                            / ((p2.ts - p1.ts) as f64),
                                )
                            } else if i > 0 {
                                Some(f_in_win[i - 1].val)
                            } else {
                                None
                            };
                            if let Some(val) = val_opt {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                self.peak_samples = self.peak_samples.max(out.len() + 1);
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: eval_ts,
                                    value: SampleValue::Float(val),
                                });
                            }
                            continue;
                        }
                        continue;
                    }
                    match (f_cand, h_cand) {
                        (Some(fp), Some(hp)) => {
                            if fp.ts >= hp.ts {
                                if !is_stale_nan(fp.val) {
                                    self.total_queryable += 1;
                                    self.samples_read += 1;
                                    out.push(Sample {
                                        metric: s.metric.clone(),
                                        ts,
                                        sample_ts: fp.ts,
                                        value: SampleValue::Float(fp.val),
                                    });
                                }
                            } else if !hp.hist.is_stale() {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                let mut hist = hp.hist.clone();
                                if self.stats_hint_mode
                                    && hp.reset_from_prior
                                    && hist.counter_reset_hint
                                        == crate::histogram::CounterResetHint::Unknown
                                {
                                    hist.counter_reset_hint =
                                        crate::histogram::CounterResetHint::CounterReset;
                                }
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: hp.ts,
                                    value: SampleValue::Histogram(Box::new(hist)),
                                });
                            }
                        }
                        (Some(fp), None) => {
                            if !is_stale_nan(fp.val) {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: fp.ts,
                                    value: SampleValue::Float(fp.val),
                                });
                            }
                        }
                        (None, Some(hp)) => {
                            if !hp.hist.is_stale() {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                let mut hist = hp.hist.clone();
                                if self.stats_hint_mode
                                    && hp.reset_from_prior
                                    && hist.counter_reset_hint
                                        == crate::histogram::CounterResetHint::Unknown
                                {
                                    hist.counter_reset_hint =
                                        crate::histogram::CounterResetHint::CounterReset;
                                }
                                out.push(Sample {
                                    metric: s.metric.clone(),
                                    ts,
                                    sample_ts: hp.ts,
                                    value: SampleValue::Histogram(Box::new(hist)),
                                });
                            }
                        }
                        (None, None) => {}
                    }
                }
                self.peak_samples = self.peak_samples.max(out.len());
                Ok(EvalValue::Vector(out))
            }
            Expr::MatrixSelector(ms) => {
                let vs = &ms.vector;
                let eval_ts = self
                    .resolve_at(vs.timestamp_ms, vs.start_or_end, ts)
                    .saturating_sub(vs.offset_ms);
                let range_start = eval_ts.saturating_sub(ms.range_ms);
                let key = vs as *const VectorSelector as usize;
                let series = self.prefetched.get(&key).map(Vec::as_slice).unwrap_or(&[]);
                let mut out = Vec::new();
                for s in series {
                    let (f_lo, f_hi) = if vs.anchored || vs.smoothed {
                        let anchor_min = range_start.saturating_sub(self.lookback_ms);
                        let smooth_max = eval_ts.saturating_add(self.lookback_ms);
                        let min_idx = s.floats.partition_point(|p| p.ts <= anchor_min);
                        let first = s
                            .floats
                            .partition_point(|p| p.ts <= range_start)
                            .saturating_sub(1)
                            .max(min_idx);
                        let last = if vs.smoothed {
                            let max_idx = s.floats.partition_point(|p| p.ts <= smooth_max);
                            let pos = s.floats.partition_point(|p| p.ts < eval_ts);
                            (pos + 1).min(max_idx)
                        } else {
                            s.floats.partition_point(|p| p.ts <= eval_ts)
                        };
                        (first.min(last), last)
                    } else {
                        // Left-open interval (range_start, eval_ts]!
                        let first = s.floats.partition_point(|p| p.ts <= range_start);
                        let last = s.floats.partition_point(|p| p.ts <= eval_ts);
                        (first, last)
                    };
                    let floats: Vec<FPoint> = s.floats[f_lo..f_hi]
                        .iter()
                        .copied()
                        .filter(|p| !is_stale_nan(p.val))
                        .collect();
                    let (h_lo, h_hi) = if vs.anchored || vs.smoothed {
                        let anchor_min = range_start.saturating_sub(self.lookback_ms);
                        let smooth_max = eval_ts.saturating_add(self.lookback_ms);
                        let min_idx = s.histograms.partition_point(|p| p.ts <= anchor_min);
                        let first = s
                            .histograms
                            .partition_point(|p| p.ts <= range_start)
                            .saturating_sub(1)
                            .max(min_idx);
                        let last = if vs.smoothed {
                            let max_idx = s.histograms.partition_point(|p| p.ts <= smooth_max);
                            let pos = s.histograms.partition_point(|p| p.ts < eval_ts);
                            (pos + 1).min(max_idx)
                        } else {
                            s.histograms.partition_point(|p| p.ts <= eval_ts)
                        };
                        (first.min(last), last)
                    } else {
                        let first = s.histograms.partition_point(|p| p.ts <= range_start);
                        let last = s.histograms.partition_point(|p| p.ts <= eval_ts);
                        (first, last)
                    };
                    let histograms: Vec<HPoint> = s.histograms[h_lo..h_hi]
                        .iter()
                        .filter(|p| !p.hist.is_stale())
                        .map(|p| {
                            let mut hp = p.clone();
                            if self.stats_hint_mode
                                && hp.reset_from_prior
                                && hp.hist.counter_reset_hint
                                    == crate::histogram::CounterResetHint::Unknown
                            {
                                hp.hist.counter_reset_hint =
                                    crate::histogram::CounterResetHint::CounterReset;
                            }
                            hp
                        })
                        .collect();
                    if !floats.is_empty() || !histograms.is_empty() {
                        let win_samples = floats.len()
                            + histograms
                                .iter()
                                .map(|h| h.hist.sample_size())
                                .sum::<usize>();
                        self.total_queryable += win_samples;
                        if self.step_ms == 0 || self.range_step_idx == 0 {
                            self.samples_read += win_samples;
                        } else if vs.timestamp_ms.is_none() && vs.start_or_end.is_none() {
                            self.samples_read += count_samples_after(
                                &floats,
                                &histograms,
                                eval_ts.saturating_sub(self.step_ms),
                            );
                        }
                        out.push(Series {
                            metric: s.metric.clone(),
                            floats,
                            histograms,
                        });
                    }
                }
                Ok(EvalValue::Matrix(out))
            }
            Expr::Subquery(sq) => {
                let eval_end = self
                    .resolve_at(sq.timestamp_ms, sq.start_or_end, ts)
                    .saturating_sub(sq.offset_ms);
                let step = if sq.step_ms > 0 {
                    sq.step_ms
                } else {
                    DEFAULT_SUBQUERY_STEP_MS
                };
                let sq_start = align_subquery_start(eval_end.saturating_sub(sq.range_ms), step);
                let mut by_metric: HashMap<Labels, usize> = HashMap::new();
                let mut matrix: Vec<Series> = Vec::new();
                let mut cur = sq_start;
                while cur <= eval_end {
                    self.check()?;
                    let step_val = self.eval_at(&sq.expr, cur)?;
                    if let EvalValue::Vector(vec) = step_val {
                        for s in vec {
                            let idx = if let Some(&i) = by_metric.get(&s.metric) {
                                i
                            } else {
                                let i = matrix.len();
                                by_metric.insert(s.metric.clone(), i);
                                matrix.push(Series {
                                    metric: s.metric,
                                    floats: Vec::new(),
                                    histograms: Vec::new(),
                                });
                                i
                            };
                            match s.value {
                                SampleValue::Float(v) => matrix[idx].floats.push(FPoint {
                                    ts: cur,
                                    val: v,
                                    st: 0,
                                }),
                                SampleValue::Histogram(mut h) => {
                                    h.counter_reset_hint =
                                        crate::histogram::CounterResetHint::Unknown;
                                    matrix[idx].histograms.push(HPoint {
                                        ts: cur,
                                        hist: *h,
                                        st: 0,
                                        reset_from_prior: false,
                                    });
                                }
                            }
                        }
                    }
                    match cur.checked_add(step) {
                        Some(next) if next <= eval_end => cur = next,
                        _ => break,
                    }
                }
                matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
                Ok(EvalValue::Matrix(matrix))
            }
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
                return_bool,
                pos,
            } => {
                let lval = self.eval_at(lhs, ts)?;
                let rval = self.eval_at(rhs, ts)?;
                self.eval_binary(*op, lval, rval, matching.as_ref(), *return_bool, ts, *pos)
            }
            Expr::Aggregate {
                op,
                expr,
                param,
                grouping,
                without,
                pos,
            } => {
                let param_raw: Option<Vec<u8>> = match param.as_deref() {
                    Some(Expr::StringLiteral(_, raw, _)) => Some(raw.clone()),
                    _ => None,
                };
                let param_val = match param {
                    Some(p) => Some(self.eval_at(p, ts)?),
                    None => None,
                };
                let (p_scalar, p_str) = match &param_val {
                    Some(EvalValue::Scalar(_, f)) => (Some(*f), None),
                    Some(EvalValue::String(_, s)) => (
                        None,
                        Some((s.as_str(), param_raw.as_deref().unwrap_or(s.as_bytes()))),
                    ),
                    _ => (None, None),
                };
                let EvalValue::Vector(vec) = self.eval_at(expr, ts)? else {
                    return Err(EvalError::Execution(
                        "expected vector in aggregation".into(),
                    ));
                };
                let positions = AggPositions {
                    agg_pos: *pos,
                    expr_pos: expr.pos(),
                    param_pos: param.as_deref().map_or(*pos, Expr::pos),
                };
                let res = evaluate_aggregation(
                    *op,
                    vec,
                    p_scalar,
                    p_str,
                    grouping,
                    *without,
                    ts,
                    positions,
                    &mut self.annos,
                )
                .map_err(|e| EvalError::Execution(e.to_string()))?;
                Ok(EvalValue::Vector(res))
            }
            Expr::Call { func, args, pos } => {
                // Validate anchored/smoothed modifier restrictions at evaluation time (returns 422 execution like Prometheus 3.17.0!)
                for a in args {
                    let mut e = a;
                    while let Expr::Paren(inner, _) = e {
                        e = inner;
                    }
                    if let Expr::MatrixSelector(ms) = e {
                        if ms.vector.smoothed
                            && !matches!(func.as_str(), "delta" | "increase" | "rate")
                        {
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
                    }
                }
                let prev_stats_hint = self.stats_hint_mode;
                if matches!(
                    func.as_str(),
                    "histogram_count" | "histogram_sum" | "histogram_avg"
                ) && args.len() == 1
                    && is_stats_hint_eligible(&args[0])
                {
                    self.stats_hint_mode = true;
                }
                let mut evaluated = Vec::with_capacity(args.len());
                for a in args {
                    let res = self.eval_at(a, ts);
                    match res {
                        Ok(EvalValue::Vector(v)) => evaluated.push(FuncArg::Vector(v)),
                        Ok(EvalValue::Matrix(m)) => evaluated.push(FuncArg::Matrix(m)),
                        Ok(EvalValue::Scalar(_, s)) => evaluated.push(FuncArg::Scalar(s)),
                        Ok(EvalValue::String(_, s)) => evaluated.push(FuncArg::String(s)),
                        Err(e) => {
                            self.stats_hint_mode = prev_stats_hint;
                            return Err(e);
                        }
                    }
                }
                self.stats_hint_mode = prev_stats_hint;
                let mut fctx = FuncContext {
                    expr_text: self.expr_text,
                    ts,
                    start_ms: self.start_ms,
                    end_ms: self.end_ms,
                    lookback_ms: self.lookback_ms,
                    use_start_timestamps: self.use_start_timestamps,
                    is_range: self.step_ms > 0,
                    call_pos: *pos,
                    raw_args: args,
                    annos: &mut self.annos,
                };
                match eval_function(func, evaluated, &mut fctx)
                    .map_err(|e| EvalError::Execution(e.to_string()))?
                {
                    FuncOut::Vector(v) => {
                        if !matches!(func.as_str(), "sort" | "sort_desc") {
                            ensure_unique_labels(&v)?;
                        }
                        Ok(EvalValue::Vector(v))
                    }
                    FuncOut::Scalar(s) => Ok(EvalValue::Scalar(ts, s)),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_binary(
        &mut self,
        op: BinOp,
        lhs: EvalValue,
        rhs: EvalValue,
        matching: Option<&VectorMatching>,
        return_bool: bool,
        ts: i64,
        bin_pos: usize,
    ) -> Result<EvalValue, EvalError> {
        match (lhs, rhs) {
            (EvalValue::Scalar(_, l), EvalValue::Scalar(_, r)) => {
                Ok(EvalValue::Scalar(ts, scalar_binop(op, l, r)))
            }
            (EvalValue::Vector(lv), EvalValue::Scalar(_, r)) => {
                let mut out = Vec::with_capacity(lv.len());
                let drop = should_drop_metric_name(op, return_bool);
                for s in lv {
                    if let Some(val) = vector_elem_binop(
                        op,
                        s.value,
                        SampleValue::Float(r),
                        return_bool,
                        false,
                        bin_pos,
                        &mut self.annos,
                    ) {
                        let metric = if drop { s.metric.drop_name() } else { s.metric };
                        out.push(Sample {
                            metric,
                            ts,
                            sample_ts: ts,
                            value: val,
                        });
                    }
                }
                if drop {
                    ensure_unique_labels(&out)?;
                }
                Ok(EvalValue::Vector(out))
            }
            (EvalValue::Scalar(_, l), EvalValue::Vector(rv)) => {
                let mut out = Vec::with_capacity(rv.len());
                let drop = should_drop_metric_name(op, return_bool);
                for s in rv {
                    if let Some(val) = vector_elem_binop(
                        op,
                        SampleValue::Float(l),
                        s.value,
                        return_bool,
                        true,
                        bin_pos,
                        &mut self.annos,
                    ) {
                        let metric = if drop { s.metric.drop_name() } else { s.metric };
                        out.push(Sample {
                            metric,
                            ts,
                            sample_ts: ts,
                            value: val,
                        });
                    }
                }
                if drop {
                    ensure_unique_labels(&out)?;
                }
                Ok(EvalValue::Vector(out))
            }
            (EvalValue::Vector(lv), EvalValue::Vector(rv)) => {
                let default_m = VectorMatching::default();
                let m = matching.unwrap_or(&default_m);
                self.vector_vector_binop(op, lv, rv, m, return_bool, ts, bin_pos)
            }
            _ => Err(EvalError::Execution(
                "invalid types in binary expression".into(),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn vector_vector_binop(
        &mut self,
        op: BinOp,
        lv: Vec<Sample>,
        rv: Vec<Sample>,
        m: &VectorMatching,
        return_bool: bool,
        ts: i64,
        bin_pos: usize,
    ) -> Result<EvalValue, EvalError> {
        let sig = |lbls: &Labels| -> Labels {
            if m.on {
                lbls.keep_labels(&m.matching_labels)
            } else {
                lbls.drop_labels(&m.matching_labels, true)
            }
        };

        // Set operators: and, or, unless
        if op.is_set() {
            let mut right_sigs: HashMap<Labels, ()> = HashMap::new();
            for r in &rv {
                right_sigs.insert(sig(&r.metric), ());
            }
            let mut out = Vec::new();
            match op {
                BinOp::And => {
                    for mut l in lv {
                        if right_sigs.contains_key(&sig(&l.metric)) {
                            l.ts = ts;
                            out.push(l);
                        }
                    }
                }
                BinOp::Unless => {
                    for mut l in lv {
                        if !right_sigs.contains_key(&sig(&l.metric)) {
                            l.ts = ts;
                            out.push(l);
                        }
                    }
                }
                BinOp::Or => {
                    let mut left_sigs: HashMap<Labels, ()> = HashMap::new();
                    for mut l in lv {
                        left_sigs.insert(sig(&l.metric), ());
                        l.ts = ts;
                        out.push(l);
                    }
                    for mut r in rv {
                        if !left_sigs.contains_key(&sig(&r.metric)) {
                            r.ts = ts;
                            out.push(r);
                        }
                    }
                }
                _ => unreachable!(),
            }
            return Ok(EvalValue::Vector(out));
        }

        // One-to-one, Many-to-one (group_left), One-to-many (group_right)
        let swap = m.card == MatchCardinality::OneToMany;
        let (many_side, one_side) = if swap { (rv, lv) } else { (lv, rv) };
        let mut one_map: HashMap<Labels, Sample> = HashMap::with_capacity(one_side.len());
        for s in one_side {
            let k = sig(&s.metric);
            if let Some(prev) = one_map.get(&k) {
                let side = if swap { "left" } else { "right" };
                let mut a = prev.metric.format_prom();
                let mut b = s.metric.format_prom();
                if a > b {
                    std::mem::swap(&mut a, &mut b);
                }
                return Err(EvalError::Execution(format!(
                    "found duplicate series for the match group {} on the {side} hand-side of the operation: [{a}, {b}];many-to-many matching not allowed: matching labels must be unique on one side",
                    k.format_prom()
                )));
            }
            one_map.insert(k, s);
        }

        let mut matched_keys: HashMap<Labels, ()> = HashMap::new();
        let mut out_metrics: HashMap<Labels, ()> = HashMap::new();
        let mut out = Vec::new();
        let drop_name = should_drop_metric_name(op, return_bool);

        for ms in many_side {
            let k = sig(&ms.metric);
            let Some(os) = one_map.get(&k) else {
                continue;
            };
            if m.card == MatchCardinality::OneToOne && matched_keys.insert(k.clone(), ()).is_some()
            {
                return Err(EvalError::Execution(
                    "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)".into(),
                ));
            }
            let (lval, rval) = if swap {
                (os.value.clone(), ms.value.clone())
            } else {
                (ms.value.clone(), os.value.clone())
            };
            let Some(res_val) =
                vector_elem_binop(op, lval, rval, return_bool, false, bin_pos, &mut self.annos)
            else {
                continue;
            };
            let result_metric = if m.card == MatchCardinality::OneToOne {
                let base = if drop_name {
                    ms.metric.drop_name()
                } else {
                    ms.metric.clone()
                };
                if m.on {
                    base.keep_labels(&m.matching_labels)
                } else {
                    base.drop_labels(&m.matching_labels, false)
                }
            } else {
                let mut base = if drop_name {
                    ms.metric.drop_name()
                } else {
                    ms.metric.clone()
                };
                for inc in &m.include {
                    let v = os.metric.get(inc);
                    base.set(inc.clone(), v.to_owned());
                }
                base
            };
            if out_metrics.insert(result_metric.clone(), ()).is_some() {
                return Err(EvalError::Execution(
                    "multiple matches for labels: grouping labels must ensure unique matches"
                        .into(),
                ));
            }
            out.push(Sample {
                metric: result_metric,
                ts,
                sample_ts: ts,
                value: res_val,
            });
        }
        Ok(EvalValue::Vector(out))
    }
}

fn count_samples_after(floats: &[FPoint], histograms: &[HPoint], cutoff: i64) -> usize {
    let f_start = floats.partition_point(|p| p.ts <= cutoff);
    let h_start = histograms.partition_point(|p| p.ts <= cutoff);
    (floats.len() - f_start)
        + histograms[h_start..]
            .iter()
            .map(|h| h.hist.sample_size())
            .sum::<usize>()
}

fn ensure_unique_labels(samples: &[Sample]) -> Result<(), EvalError> {
    if samples.len() <= 1 {
        return Ok(());
    }
    let mut seen: HashMap<&Labels, ()> = HashMap::with_capacity(samples.len());
    for s in samples {
        if seen.insert(&s.metric, ()).is_some() {
            return Err(EvalError::Execution(
                "vector cannot contain metrics with the same labelset".into(),
            ));
        }
    }
    Ok(())
}

fn align_subquery_start(start: i64, step: i64) -> i64 {
    // Prometheus subquery steps are strictly > (eval_end - range), aligned to `step`.
    start - start.rem_euclid(step) + step
}

fn resolve_dynamic_durations(expr: &mut Expr, step_ms: i64, range_ms: i64) -> Result<()> {
    match expr {
        Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _) => Ok(()),
        Expr::VectorSelector(vs) => {
            if let Some(d) = &vs.offset_expr {
                vs.offset_ms = d.eval_ms(step_ms, range_ms)?;
            }
            Ok(())
        }
        Expr::MatrixSelector(ms) => {
            if let Some(d) = &ms.range_expr {
                let r = d.eval_ms(step_ms, range_ms)?;
                anyhow::ensure!(r > 0, "duration must be greater than 0");
                ms.range_ms = r;
            }
            if let Some(d) = &ms.vector.offset_expr {
                ms.vector.offset_ms = d.eval_ms(step_ms, range_ms)?;
            }
            Ok(())
        }
        Expr::Subquery(sq) => {
            if let Some(d) = &sq.range_expr {
                let r = d.eval_ms(step_ms, range_ms)?;
                anyhow::ensure!(r > 0, "duration must be greater than 0");
                sq.range_ms = r;
            }
            if let Some(d) = &sq.step_expr {
                let s = d.eval_ms(step_ms, range_ms)?;
                anyhow::ensure!(s > 0, "subquery step must be greater than 0");
                sq.step_ms = s;
            }
            if let Some(d) = &sq.offset_expr {
                sq.offset_ms = d.eval_ms(step_ms, range_ms)?;
            }
            resolve_dynamic_durations(&mut sq.expr, step_ms, range_ms)
        }
        Expr::Paren(inner, _) | Expr::Unary { expr: inner, .. } => {
            resolve_dynamic_durations(inner, step_ms, range_ms)
        }
        Expr::Binary { lhs, rhs, .. } => {
            resolve_dynamic_durations(lhs, step_ms, range_ms)?;
            resolve_dynamic_durations(rhs, step_ms, range_ms)
        }
        Expr::Aggregate { expr, param, .. } => {
            if let Some(p) = param {
                resolve_dynamic_durations(p, step_ms, range_ms)?;
            }
            resolve_dynamic_durations(expr, step_ms, range_ms)
        }
        Expr::Call { args, .. } => {
            for a in args {
                resolve_dynamic_durations(a, step_ms, range_ms)?;
            }
            Ok(())
        }
    }
}

fn is_stats_hint_eligible(expr: &Expr) -> bool {
    match expr {
        Expr::Paren(inner, _) => is_stats_hint_eligible(inner),
        Expr::VectorSelector(vs) => !vs.smoothed && !vs.anchored,
        Expr::MatrixSelector(ms) => !ms.vector.smoothed && !ms.vector.anchored,
        Expr::Aggregate {
            op: AggOp::Sum | AggOp::Avg,
            expr,
            ..
        } => is_stats_hint_eligible(expr),
        Expr::Call { func, args, .. }
            if matches!(func.as_str(), "sum_over_time" | "avg_over_time") && args.len() == 1 =>
        {
            is_stats_hint_eligible(&args[0])
        }
        _ => false,
    }
}

fn should_drop_metric_name(op: BinOp, return_bool: bool) -> bool {
    return_bool || !op.is_comparison() && !op.is_set() && !op.is_trim()
}

fn bitwise_binop(op: BinOp, lhs: f64, rhs: f64) -> f64 {
    const MAX_SAFE_INT: f64 = ((1u64 << 53) - 1) as f64;
    if lhs < 0.0
        || rhs < 0.0
        || lhs > MAX_SAFE_INT
        || rhs > MAX_SAFE_INT
        || lhs.is_nan()
        || rhs.is_nan()
        || lhs.trunc() != lhs
        || rhs.trunc() != rhs
    {
        return f64::NAN;
    }
    let (l, r) = (lhs as u64, rhs as u64);
    match op {
        BinOp::BitAnd => (l & r) as f64,
        BinOp::BitOr => (l | r) as f64,
        BinOp::BitXor => (l ^ r) as f64,
        _ => unreachable!(),
    }
}

fn scalar_binop(op: BinOp, lhs: f64, rhs: f64) -> f64 {
    match op {
        BinOp::Add => lhs + rhs,
        BinOp::Sub => lhs - rhs,
        BinOp::Mul => lhs * rhs,
        BinOp::Div => lhs / rhs,
        BinOp::Mod => lhs % rhs,
        BinOp::Pow => lhs.powf(rhs),
        BinOp::Atan2 => lhs.atan2(rhs),
        BinOp::BitAnd | BinOp::BitOr | BinOp::BitXor => bitwise_binop(op, lhs, rhs),
        BinOp::Eq => f64::from(lhs == rhs),
        BinOp::Neq => f64::from(lhs != rhs),
        BinOp::Lt => f64::from(lhs < rhs),
        BinOp::Lte => f64::from(lhs <= rhs),
        BinOp::Gt => f64::from(lhs > rhs),
        BinOp::Gte => f64::from(lhs >= rhs),
        _ => f64::NAN,
    }
}

fn vector_elem_binop(
    op: BinOp,
    lhs: SampleValue,
    rhs: SampleValue,
    return_bool: bool,
    scalar_on_left: bool,
    bin_pos: usize,
    annos: &mut Annotations,
) -> Option<SampleValue> {
    match (lhs, rhs) {
        (SampleValue::Float(l), SampleValue::Float(r)) => {
            if op.is_trim() {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: float {s} float"
                    ),
                    bin_pos,
                );
                return None;
            }
            if op.is_comparison() {
                let cmp = match op {
                    BinOp::Eq => l == r,
                    BinOp::Neq => l != r,
                    BinOp::Lt => l < r,
                    BinOp::Lte => l <= r,
                    BinOp::Gt => l > r,
                    BinOp::Gte => l >= r,
                    _ => false,
                };
                if return_bool {
                    Some(SampleValue::Float(f64::from(cmp)))
                } else if cmp {
                    // When comparing `scalar < vector`, Prometheus keeps the VECTOR element's value `r`!
                    Some(SampleValue::Float(if scalar_on_left { r } else { l }))
                } else {
                    None
                }
            } else {
                Some(SampleValue::Float(scalar_binop(op, l, r)))
            }
        }
        (SampleValue::Histogram(mut hl), SampleValue::Float(r)) => match op {
            BinOp::Mul => {
                hl.mul(r);
                Some(SampleValue::Histogram(hl))
            }
            BinOp::Div => {
                hl.div(r);
                Some(SampleValue::Histogram(hl))
            }
            BinOp::TrimUpper => {
                hl.trim_buckets(r, true);
                Some(SampleValue::Histogram(hl))
            }
            BinOp::TrimLower => {
                hl.trim_buckets(r, false);
                Some(SampleValue::Histogram(hl))
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: histogram {s} float"
                    ),
                    bin_pos,
                );
                None
            }
        },
        (SampleValue::Float(l), SampleValue::Histogram(mut hr)) => match op {
            BinOp::Mul => {
                hr.mul(l);
                Some(SampleValue::Histogram(hr))
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: float {s} histogram"
                    ),
                    bin_pos,
                );
                None
            }
        },
        (SampleValue::Histogram(mut hl), SampleValue::Histogram(hr)) => match op {
            BinOp::Add => match hl.add(&hr) {
                Ok((reconciled, collision)) => {
                    if collision {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram addition",
                            bin_pos,
                        );
                    }
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during addition",
                            bin_pos,
                        );
                    }
                    Some(SampleValue::Histogram(hl))
                }
                Err(_) => {
                    annos.warn_at(
                        "PromQL warning: incompatible bucket layout encountered for binary operator +",
                        bin_pos,
                    );
                    None
                }
            },
            BinOp::Sub => match hl.sub(&hr) {
                Ok((reconciled, collision)) => {
                    if collision {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram subtraction",
                            bin_pos,
                        );
                    }
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during subtraction",
                            bin_pos,
                        );
                    }
                    Some(SampleValue::Histogram(hl))
                }
                Err(_) => {
                    annos.warn_at(
                        "PromQL warning: incompatible bucket layout encountered for binary operator -",
                        bin_pos,
                    );
                    None
                }
            },
            BinOp::Div => {
                annos.info_at(
                    "PromQL info: incompatible sample types encountered for binary operator \"/\": histogram / histogram",
                    bin_pos,
                );
                None
            }
            BinOp::Eq => {
                let eq = *hl == *hr;
                if return_bool {
                    Some(SampleValue::Float(f64::from(eq)))
                } else if eq {
                    Some(SampleValue::Histogram(hl))
                } else {
                    None
                }
            }
            BinOp::Neq => {
                let neq = *hl != *hr;
                if return_bool {
                    Some(SampleValue::Float(f64::from(neq)))
                } else if neq {
                    Some(SampleValue::Histogram(hl))
                } else {
                    None
                }
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: histogram {s} histogram"
                    ),
                    bin_pos,
                );
                None
            }
        },
    }
}

fn extend_direct_matrix(
    mat: &mut Vec<Series>,
    mint: i64,
    maxt: i64,
    lookback_ms: i64,
    smoothed: bool,
    _use_st: bool,
) {
    let lookback_start = mint.saturating_sub(lookback_ms);
    let _ = lookback_start;
    for s in mat.iter_mut() {
        if !s.floats.is_empty() {
            let f = &s.floats;
            let last_idx = if smoothed {
                f.partition_point(|p| p.ts < maxt).min(f.len() - 1)
            } else {
                f.len() - 1
            };
            let first_idx = f.partition_point(|p| p.ts <= mint).saturating_sub(1);
            if f[last_idx].ts <= mint {
                s.floats.clear();
            } else {
                let left = if smoothed && f[first_idx].ts < mint && first_idx + 1 < f.len() {
                    let p1 = f[first_idx];
                    let p2 = f[first_idx + 1];
                    p1.val + (p2.val - p1.val) * ((mint - p1.ts) as f64) / ((p2.ts - p1.ts) as f64)
                } else {
                    f[first_idx].val
                };
                let right = if smoothed && last_idx > 0 && f[last_idx].ts > maxt {
                    let p1 = f[last_idx - 1];
                    let p2 = f[last_idx];
                    p1.val + (p2.val - p1.val) * ((maxt - p1.ts) as f64) / ((p2.ts - p1.ts) as f64)
                } else {
                    f[last_idx].val
                };
                let mut lo = first_idx;
                if f[lo].ts <= mint {
                    lo += 1;
                }
                let mut hi = last_idx;
                let has_inner = if f[hi].ts >= maxt {
                    if hi == 0 {
                        false
                    } else {
                        hi -= 1;
                        lo <= hi
                    }
                } else {
                    lo <= hi
                };
                let mut out = Vec::with_capacity(if has_inner { hi - lo + 3 } else { 2 });
                out.push(FPoint {
                    ts: mint,
                    val: left,
                    st: 0,
                });
                if has_inner {
                    out.extend_from_slice(&f[lo..=hi]);
                }
                out.push(FPoint {
                    ts: maxt,
                    val: right,
                    st: 0,
                });
                s.floats = out;
            }
        }
    }
    mat.retain(|s| !s.floats.is_empty() || !s.histograms.is_empty());
}

fn map_select_error(e: anyhow::Error, cancelled: bool) -> EvalError {
    if cancelled {
        return EvalError::Canceled;
    }
    let msg = format!("{e:#}");
    if msg.contains("timed out") || msg.contains("deadline") {
        EvalError::Timeout
    } else if msg.contains("canceled") || msg.contains("cancelled") {
        EvalError::Canceled
    } else {
        EvalError::Execution(msg)
    }
}

/// Walk the AST top-down and register maximal subtrees eligible for direct storage batch pushdown.
/// Never descends into `Subquery` (which uses its own inner time range and step).
fn collect_batch_subtrees(
    expr: &Expr,
    start_ms: i64,
    end_ms: i64,
    step_ns: i64,
    lookback_ns: i64,
    out: &mut HashMap<usize, BatchPlan>,
) {
    if let Some(plan) = extract_batch_plan(expr, start_ms, end_ms, step_ns, lookback_ns) {
        out.insert(expr as *const Expr as usize, plan);
        return;
    }
    match expr {
        Expr::Paren(inner, _) | Expr::Unary { expr: inner, .. } => {
            collect_batch_subtrees(inner, start_ms, end_ms, step_ns, lookback_ns, out);
        }
        Expr::Binary { lhs, rhs, .. } => {
            collect_batch_subtrees(lhs, start_ms, end_ms, step_ns, lookback_ns, out);
            collect_batch_subtrees(rhs, start_ms, end_ms, step_ns, lookback_ns, out);
        }
        Expr::Aggregate { expr, param, .. } => {
            if let Some(p) = param {
                collect_batch_subtrees(p, start_ms, end_ms, step_ns, lookback_ns, out);
            }
            collect_batch_subtrees(expr, start_ms, end_ms, step_ns, lookback_ns, out);
        }
        Expr::Call { func, args, .. } => {
            // `timestamp(...)` needs the original stored sample_ts, which batch pushdown does not carry.
            if func == "timestamp" {
                return;
            }
            for a in args {
                collect_batch_subtrees(a, start_ms, end_ms, step_ns, lookback_ns, out);
            }
        }
        Expr::NumberLiteral(_, _)
        | Expr::StringLiteral(_, _, _)
        | Expr::VectorSelector(_)
        | Expr::MatrixSelector(_)
        | Expr::Subquery(_) => {}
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

fn extract_series_at_ts(matrix: &[Series], ts: i64) -> Vec<Sample> {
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

fn append_step_vector(
    res: Vec<Sample>,
    t: i64,
    temp_samples: usize,
    peak_samples: &mut usize,
    by_metric: &mut HashMap<Labels, usize>,
    out_matrix: &mut Vec<Series>,
) -> Result<(), EvalError> {
    let mut step_out_samples = 0usize;
    for s in res {
        step_out_samples += match &s.value {
            SampleValue::Float(_) => 1,
            SampleValue::Histogram(h) => h.sample_size(),
        };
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
    let peak_here = temp_samples + step_out_samples;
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

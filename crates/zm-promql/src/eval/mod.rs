//! Pure-Rust Prometheus 3.17.0 PromQL evaluator.
//! Unified general-purpose physical execution engine (SoA `SeriesBatch`, late label materialization,
//! compact integer grouping/joins, streaming Morsel parallelism, single-pass subqueries)
//! with 100% 0-ULP Prometheus 3.17.0 parity.
mod agg;
mod batch;
mod binary;
mod histogram;
mod join;
mod labels;
mod pointwise;
mod range;
mod scan;
mod selector;
mod subquery;

use crate::{
    aggregators::{AggPositions, evaluate_aggregation},
    ast::*,
    format::{encode_batch_floats_json, format_error_json, format_eval_json},
    functions::{FuncArg, FuncContext, FuncOut, eval_function},
    histogram::CounterResetHint,
    matcher::CompiledSelector,
    options::{DEFAULT_SUBQUERY_STEP_MS, EvalParams, SAMPLE_LIMIT},
    parser::{can_slide, cluster_window_plan, parse_expr},
    value::*,
};
use anyhow::Result;
use batch::EvalBatchOut;
use hashbrown::HashMap;
use std::time::{Duration, Instant};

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

    // Distributed cluster gateway shard pushdown ONLY (local storage returns `None` immediately
    // and executes every query through the unified general-purpose physical engine below!).
    let mut cluster_root_attempted = false;
    if stats_param.is_empty()
        && params.limit == 0
        && !db.is_cancelled()
        && db.catalog_view().is_none()
        && let Some(plan) = cluster_window_plan(
            &expr,
            params.start_ms,
            params.end_ms,
            params.step_ns,
            params.lookback_ns,
        )
        && let Ok(sel) = CompiledSelector::from_matchers(plan.matchers.clone())
    {
        cluster_root_attempted = true;
        if let Some(Ok(json_body)) = db.try_cluster_window_json(&plan, &sel)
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

    let is_local_morsel = db.catalog_view().is_some();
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
        collect_stats: !stats_param.is_empty(),
        allow_cluster_sub_pushdown: stats_param.is_empty()
            && !is_local_morsel
            && !cluster_root_attempted,
        prefetched_all: false,
        annos: Annotations::default(),
        prefetched: HashMap::new(),
    };

    // Fast unified execution path returning either zero-`Labels` JSON (when pure float & no annotations/stats)
    // or `EvalValue` with late label materialization ONLY on final output series!
    let result = engine.exec_to_output(
        &expr,
        is_range,
        params.limit.max(0) as usize,
        stats_param,
        slidable,
        start_wall,
    );
    match result {
        Ok(out) => out,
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

pub(super) struct Evaluator<'a> {
    pub(super) db: &'a dyn Queryable,
    pub(super) expr_text: &'a str,
    pub(super) start_ms: i64,
    pub(super) end_ms: i64,
    pub(super) step_ms: i64,
    pub(super) lookback_ms: i64,
    pub(super) use_start_timestamps: bool,
    pub(super) deadline: Instant,
    pub(super) samples_used: usize,
    pub(super) peak_samples: usize,
    pub(super) total_queryable: usize,
    pub(super) samples_read: usize,
    pub(super) series_touched: usize,
    pub(super) range_step_idx: usize,
    pub(super) stats_hint_mode: bool,
    pub(super) collect_stats: bool,
    pub(super) allow_cluster_sub_pushdown: bool,
    pub(super) prefetched_all: bool,
    pub(super) annos: Annotations,
    /// Keyed by pointer address of `VectorSelector` in the immutable AST (lazy fallback only).
    pub(super) prefetched: HashMap<usize, Vec<SelectedSeries>>,
}

impl<'a> Evaluator<'a> {
    pub(super) fn check(&self) -> Result<(), EvalError> {
        if self.db.is_cancelled() {
            return Err(EvalError::Canceled);
        }
        if Instant::now() >= self.deadline {
            return Err(EvalError::Timeout);
        }
        Ok(())
    }

    pub(super) fn charge_samples(&mut self, n: usize) -> Result<(), EvalError> {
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

    fn ensure_prefetched(&mut self, expr: &Expr) -> Result<(), EvalError> {
        if !self.prefetched_all {
            self.prefetch(expr, self.start_ms, self.end_ms, 0, 0)?;
            self.prefetched_all = true;
        }
        Ok(())
    }

    fn exec_to_output(
        &mut self,
        expr: &Expr,
        is_range: bool,
        limit: usize,
        stats_param: &str,
        slidable: bool,
        start_wall: Instant,
    ) -> Result<EvalOutput, EvalError> {
        self.check()?;
        let grid = if is_range {
            StepGrid::range(self.start_ms, self.end_ms, self.step_ms)
        } else {
            StepGrid::instant(self.start_ms)
        };

        // Standalone instant Subquery (`inner[range:step]`): single-pass grid execution!
        let mut inner_unwrapped = expr;
        while let Expr::Paren(p, _) = inner_unwrapped {
            inner_unwrapped = p;
        }
        if !is_range
            && let Expr::Subquery(sq) = inner_unwrapped
            && let Some(val) = self.eval_standalone_subquery_batch(sq, self.start_ms)?
        {
            return Ok(self.render_eval_value(val, limit, stats_param, slidable, start_wall));
        }

        // Primary unified physical execution pipeline (handles BOTH instant AND range queries!).
        if let Some(batch_out) = self.eval_expr_batch(expr, grid)? {
            let catalog = self.db.catalog_view();
            match batch_out {
                EvalBatchOut::Batch(batch) => {
                    // Direct zero-`Labels` JSON serialization when pure float & no annotations/stats!
                    if stats_param.is_empty()
                        && self.annos.is_empty()
                        && batch.is_pure_float()
                        && let Some((mut rows, truncated)) =
                            batch.to_batch_rows(catalog, limit, is_range)
                        && !truncated
                        && let Ok(body) = encode_batch_floats_json(&mut rows, is_range)
                    {
                        return Ok(EvalOutput {
                            status: 200,
                            body,
                            slide_limit: if slidable { SAMPLE_LIMIT } else { 0 },
                        });
                    }
                    let val = batch.to_eval_value(catalog, is_range)?;
                    return Ok(self.render_eval_value(
                        val,
                        limit,
                        stats_param,
                        slidable,
                        start_wall,
                    ));
                }
                EvalBatchOut::ConstScalar(s) => {
                    let val = if is_range {
                        let floats = (0..grid.count)
                            .map(|i| FPoint {
                                ts: grid.ts(i),
                                val: s,
                                st: 0,
                            })
                            .collect();
                        EvalValue::Matrix(vec![Series {
                            metric: Labels::empty(),
                            floats,
                            histograms: Vec::new(),
                        }])
                    } else {
                        EvalValue::Scalar(self.start_ms, s)
                    };
                    return Ok(self.render_eval_value(
                        val,
                        limit,
                        stats_param,
                        slidable,
                        start_wall,
                    ));
                }
                EvalBatchOut::StepScalar(vs) => {
                    let val = if is_range {
                        let floats = vs
                            .into_iter()
                            .enumerate()
                            .map(|(i, v)| FPoint {
                                ts: grid.ts(i),
                                val: v,
                                st: 0,
                            })
                            .collect();
                        EvalValue::Matrix(vec![Series {
                            metric: Labels::empty(),
                            floats,
                            histograms: Vec::new(),
                        }])
                    } else {
                        EvalValue::Scalar(self.start_ms, vs[0])
                    };
                    return Ok(self.render_eval_value(
                        val,
                        limit,
                        stats_param,
                        slidable,
                        start_wall,
                    ));
                }
            }
        }

        // Exotic expression fallback (`timestamp(vs)`, `StringLiteral`, direct `MatrixSelector`,
        // dynamic non-const scalar args): lazily prefetch once and run exact `eval_at` / stepwise!
        let val = self.exec_fallback(expr, is_range)?;
        Ok(self.render_eval_value(val, limit, stats_param, slidable, start_wall))
    }

    fn render_eval_value(
        &mut self,
        mut val: EvalValue,
        limit: usize,
        stats_param: &str,
        slidable: bool,
        start_wall: Instant,
    ) -> EvalOutput {
        if !stats_param.is_empty() && stats_param != "true" && stats_param != "all" {
            self.annos.warn(format!(
                "value {stats_param:?} for parameter \"stats\" is deprecated and will be rejected in the next major release, use \"true\" or \"all\""
            ));
        }
        if limit > 0 {
            match &mut val {
                EvalValue::Vector(v) if v.len() > limit => {
                    v.truncate(limit);
                    self.annos.warn("results truncated due to limit");
                }
                EvalValue::Matrix(m) if m.len() > limit => {
                    m.truncate(limit);
                    self.annos.warn("results truncated due to limit");
                }
                _ => {}
            }
        }
        let elapsed = start_wall.elapsed().as_secs_f64();
        let stats = (!stats_param.is_empty()).then_some(QueryStats {
            total_queryable_samples: self.total_queryable as i64,
            samples_read: self.samples_read as i64,
            series_touched: self.series_touched as i64,
            peak_samples: self.peak_samples as i64,
            eval_total_time_secs: elapsed,
            exec_total_time_secs: elapsed,
        });
        let slide_limit = if slidable && self.annos.is_empty() {
            SAMPLE_LIMIT
        } else {
            0
        };
        EvalOutput {
            status: 200,
            body: format_eval_json(&val, &self.annos, self.expr_text, stats.as_ref()),
            slide_limit,
        }
    }

    fn exec_fallback(&mut self, expr: &Expr, is_range: bool) -> Result<EvalValue, EvalError> {
        self.check()?;
        self.ensure_prefetched(expr)?;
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
                selector::extend_direct_matrix(
                    mat,
                    range_start,
                    eval_ts,
                    self.lookback_ms,
                    ms.vector.smoothed,
                    self.use_start_timestamps,
                )?;
            }
            return Ok(val);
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

    pub(super) fn resolve_at(
        &self,
        ts_opt: Option<i64>,
        soe: Option<StartOrEnd>,
        fallback: i64,
    ) -> i64 {
        match (ts_opt, soe) {
            (Some(t), _) => t,
            (None, Some(StartOrEnd::Start)) => self.start_ms,
            (None, Some(StartOrEnd::End)) => self.end_ms,
            (None, None) => fallback,
        }
    }

    /// Recursively pre-fetch every selector in the AST once with exact Prometheus bounds
    /// (ONLY used by the exotic `eval_at` fallback when an expression cannot run on `SeriesBatch`).
    pub(super) fn prefetch(
        &mut self,
        expr: &Expr,
        start: i64,
        end: i64,
        extra_range: i64,
        extra_offset: i64,
    ) -> Result<(), EvalError> {
        self.check()?;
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
                let pinned = sq.timestamp_ms.is_some() || sq.start_or_end.is_some();
                let step = if sq.step_ms > 0 {
                    sq.step_ms
                } else {
                    DEFAULT_SUBQUERY_STEP_MS
                };
                let offset = if pinned {
                    sq.offset_ms
                } else {
                    sq.offset_ms.saturating_add(extra_offset)
                };
                let sq_end = e.saturating_sub(offset);
                let sq_start = align_subquery_start(
                    s.saturating_sub(offset).saturating_sub(sq.range_ms),
                    step,
                );
                self.prefetch(&sq.expr, sq_start, sq_end, extra_range, 0)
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
        if self.prefetched.contains_key(&key) {
            return Ok(());
        }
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

    pub(super) fn eval_at(&mut self, expr: &Expr, ts: i64) -> Result<EvalValue, EvalError> {
        self.check()?;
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
            Expr::VectorSelector(vs) => self.eval_vector_selector(vs, ts),
            Expr::MatrixSelector(ms) => self.eval_matrix_selector(ms, ts),
            Expr::Subquery(sq) => self.eval_subquery(sq, ts),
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
            Expr::Call { func, args, pos } => self.eval_call(func, args, *pos, ts),
        }
    }

    fn eval_subquery(&mut self, sq: &SubqueryExpr, ts: i64) -> Result<EvalValue, EvalError> {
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
                            ts: cur,
                            val: v,
                            st: 0,
                        }),
                        SampleValue::Histogram(mut h) => {
                            if matches!(
                                h.counter_reset_hint,
                                CounterResetHint::NotCounterReset | CounterResetHint::CounterReset
                            ) {
                                h.counter_reset_hint = CounterResetHint::Unknown;
                            }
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

    fn eval_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        ts: i64,
    ) -> Result<EvalValue, EvalError> {
        // Direct `timestamp(vs)` matches Prometheus `rangeEvalTimestampFunctionOverVectorSelector`:
        // unwraps outer parens and reads the stored sample timestamp directly (ignoring `smoothed`).
        if func == "timestamp" && args.len() == 1 {
            let mut inner = &args[0];
            while let Expr::Paren(p, _) = inner {
                inner = p;
            }
            if let Expr::VectorSelector(vs) = inner {
                let v = self.eval_timestamp_vector_selector(vs, ts)?;
                ensure_unique_labels(&v)?;
                return Ok(EvalValue::Vector(v));
            }
        }

        // Validate anchored/smoothed modifier restrictions at evaluation time (422 execution).
        for a in args {
            let mut e = a;
            while let Expr::Paren(inner, _) = e {
                e = inner;
            }
            if let Expr::MatrixSelector(ms) = e {
                if ms.vector.smoothed && !matches!(func, "delta" | "increase" | "rate") {
                    return Err(EvalError::Execution(format!(
                        "smoothed modifier can only be used with: delta, increase, rate - not with {func}"
                    )));
                }
                if ms.vector.anchored
                    && !matches!(func, "changes" | "delta" | "increase" | "rate" | "resets")
                {
                    return Err(EvalError::Execution(format!(
                        "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {func}"
                    )));
                }
            }
        }

        let prev_stats_hint = self.stats_hint_mode;
        if matches!(func, "histogram_count" | "histogram_sum" | "histogram_avg")
            && args.len() == 1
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
            call_pos: pos,
            raw_args: args,
            annos: &mut self.annos,
        };
        match eval_function(func, evaluated, &mut fctx)
            .map_err(|e| EvalError::Execution(e.to_string()))?
        {
            FuncOut::Vector(v) => {
                if !matches!(func, "sort" | "sort_desc") {
                    ensure_unique_labels(&v)?;
                }
                Ok(EvalValue::Vector(v))
            }
            FuncOut::Scalar(s) => Ok(EvalValue::Scalar(ts, s)),
        }
    }
}

pub(super) fn count_samples_after(floats: &[FPoint], histograms: &[HPoint], cutoff: i64) -> usize {
    let f_start = floats.partition_point(|p| p.ts <= cutoff);
    let h_start = histograms.partition_point(|p| p.ts <= cutoff);
    (floats.len() - f_start)
        + histograms[h_start..]
            .iter()
            .map(|h| h.hist.sample_size())
            .sum::<usize>()
}

pub(super) fn ensure_unique_labels(samples: &[Sample]) -> Result<(), EvalError> {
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

pub(super) fn align_subquery_start(start: i64, step: i64) -> i64 {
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

pub(super) fn is_stats_hint_eligible(expr: &Expr) -> bool {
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

pub(super) fn map_select_error(e: anyhow::Error, cancelled: bool) -> EvalError {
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

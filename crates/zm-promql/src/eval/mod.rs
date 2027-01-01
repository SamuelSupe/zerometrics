//! Pure-Rust Prometheus 3.17.0 PromQL evaluator (100% unified SoA `SeriesBatch` engine).
mod agg;
mod batch;
mod histogram;
mod join;
mod pointwise;
mod scan;
mod subquery;

pub(crate) use batch::SeriesBatch;
pub use batch::pack_step_rows_auto;
pub use scan::matrix_window_bounds;

use crate::{
    ast::*,
    format::{
        encode_raw_matrix_json, encode_scalar_or_string_json, encode_series_batch_json,
        format_error_json,
    },
    matcher::CompiledSelector,
    options::{EvalParams, SAMPLE_LIMIT},
    parser::{can_slide, cluster_window_plan, parse_expr},
    value::*,
};
use anyhow::Result;
use batch::{EvalBatchOut, check_sample_limit};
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

#[derive(Default)]
struct EvalCounters {
    samples_used: usize,
    peak_samples: usize,
    total_queryable: usize,
    samples_read: usize,
    series_touched: usize,
}

struct ExecCtx<'a> {
    expr_text: &'a str,
    is_range: bool,
    step_ms: i64,
    limit: usize,
    stats_param: &'a str,
    slidable: bool,
    start_wall: Instant,
}

struct Evaluator<'a> {
    db: &'a dyn Queryable,
    start_ms: i64,
    end_ms: i64,
    lookback_ms: i64,
    use_start_timestamps: bool,
    deadline: Instant,
    counts: EvalCounters,
    stats_hint_mode: bool,
    collect_stats: bool,
    allow_cluster_sub_pushdown: bool,
    annos: Annotations,
}

pub fn evaluate_http(
    db: &dyn Queryable,
    expr_text: &str,
    params: &EvalParams,
    stats_param: &str,
) -> EvalOutput {
    let start_wall = Instant::now();
    let err = |status, kind, msg: &str| EvalOutput {
        status,
        body: format_error_json(kind, msg),
        slide_limit: 0,
    };
    let bad_q = |e: &dyn std::fmt::Display| {
        err(
            400,
            "bad_data",
            &format!("invalid parameter \"query\": {e}"),
        )
    };
    let mut expr = match parse_expr(expr_text) {
        Ok(e) => e,
        Err(e) => return bad_q(&e),
    };
    let is_range = params.step_ns > 0;
    if is_range && matches!(expr.value_type(), ValueType::Matrix | ValueType::String) {
        let ty = expr.value_type().as_str();
        let msg = format!(
            "invalid expression type {ty:?} for range query, must be Scalar or instant Vector"
        );
        return err(400, "bad_data", &msg);
    }
    let step_ms = if is_range {
        (params.step_ns / 1_000_000).max(1)
    } else {
        0
    };
    let slidable =
        is_range && stats_param.is_empty() && params.limit == 0 && can_slide(&expr, step_ms);
    let mut root_pushed = false;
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
        root_pushed = true;
        if let Some(Ok(body)) = db.try_cluster_window_json(&plan, &sel)
            && !db.is_cancelled()
        {
            return EvalOutput {
                status: 200,
                body,
                slide_limit: if slidable { SAMPLE_LIMIT } else { 0 },
            };
        }
    }
    if let Err(e) = resolve_dynamic_durations(
        &mut expr,
        step_ms,
        params.end_ms.saturating_sub(params.start_ms),
    ) {
        return bad_q(&e);
    }
    let mut engine = Evaluator {
        db,
        start_ms: params.start_ms,
        end_ms: params.end_ms,
        lookback_ms: params.effective_lookback_ms(),
        use_start_timestamps: params.use_start == 1,
        deadline: start_wall + Duration::from_nanos(params.timeout_ns.max(1) as u64),
        counts: EvalCounters::default(),
        stats_hint_mode: false,
        collect_stats: !stats_param.is_empty(),
        allow_cluster_sub_pushdown: stats_param.is_empty()
            && db.catalog_view().is_none()
            && !root_pushed,
        annos: Annotations::default(),
    };
    let req = ExecCtx {
        expr_text,
        is_range,
        step_ms,
        limit: params.limit.max(0) as usize,
        stats_param,
        slidable,
        start_wall,
    };
    match engine.exec_to_output(&expr, &req) {
        Ok(out) => out,
        Err(EvalError::Timeout) => err(503, "timeout", "query timed out"),
        Err(EvalError::Canceled) => err(499, "canceled", "query was canceled"),
        Err(EvalError::BadData(msg)) => err(400, "bad_data", &msg),
        Err(EvalError::Execution(msg)) => err(422, "execution", &msg),
    }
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

    pub(super) fn resolve_at_opt(&self, ts: Option<i64>, soe: Option<StartOrEnd>) -> Option<i64> {
        match (ts, soe) {
            (Some(t), _) => Some(t),
            (None, Some(StartOrEnd::Start)) => Some(self.start_ms),
            (None, Some(StartOrEnd::End)) => Some(self.end_ms),
            (None, None) => None,
        }
    }

    pub(super) fn resolve_at(
        &self,
        ts: Option<i64>,
        soe: Option<StartOrEnd>,
        fallback: i64,
    ) -> i64 {
        self.resolve_at_opt(ts, soe).unwrap_or(fallback)
    }

    fn finish_json(
        &mut self,
        req: &ExecCtx<'_>,
        build: impl FnOnce(&mut Annotations, Option<&QueryStats>) -> Result<Vec<u8>, EvalError>,
    ) -> Result<EvalOutput, EvalError> {
        let stats = (!req.stats_param.is_empty()).then(|| {
            if !matches!(req.stats_param, "true" | "all") {
                let s = req.stats_param;
                self.annos.warn(format!(
                    "value {s:?} for parameter \"stats\" is deprecated and will be rejected in the next major release, use \"true\" or \"all\""
                ));
            }
            let elapsed = req.start_wall.elapsed().as_secs_f64();
            let c = &self.counts;
            QueryStats {
                total_queryable_samples: c.total_queryable as i64,
                samples_read: c.samples_read as i64,
                series_touched: c.series_touched as i64,
                peak_samples: c.peak_samples as i64,
                eval_total_time_secs: elapsed,
                exec_total_time_secs: elapsed,
            }
        });
        let body = build(&mut self.annos, stats.as_ref())?;
        let slide_limit = if req.slidable && self.annos.is_empty() {
            SAMPLE_LIMIT
        } else {
            0
        };
        Ok(EvalOutput {
            status: 200,
            body,
            slide_limit,
        })
    }

    fn render_batch(
        &mut self,
        batch: &SeriesBatch,
        is_range: bool,
        req: &ExecCtx<'_>,
    ) -> Result<EvalOutput, EvalError> {
        let cat = self.db.catalog_view();
        self.finish_json(req, |a, st| {
            encode_series_batch_json(batch, cat, is_range, req.limit, a, req.expr_text, st)
                .map_err(|e| EvalError::Execution(e.to_string()))
        })
    }

    fn exec_to_output(&mut self, expr: &Expr, req: &ExecCtx<'_>) -> Result<EvalOutput, EvalError> {
        self.check()?;
        let grid = if req.is_range {
            StepGrid::range(self.start_ms, self.end_ms, req.step_ms)
        } else {
            StepGrid::instant(self.start_ms)
        };
        let ts = self.start_ms;
        if !req.is_range {
            match unwrap_parens(expr) {
                Expr::StringLiteral(s, _, _) => {
                    return self.finish_json(req, |a, st| {
                        Ok(encode_scalar_or_string_json(
                            ts,
                            Err(s),
                            a,
                            req.expr_text,
                            st,
                        ))
                    });
                }
                Expr::MatrixSelector(ms) => {
                    let mut series = self.eval_direct_matrix_selector(ms, ts)?;
                    if req.limit > 0 && series.len() > req.limit {
                        series.truncate(req.limit);
                        self.annos.warn("results truncated due to limit");
                    }
                    return self.finish_json(req, |a, st| {
                        Ok(encode_raw_matrix_json(&series, a, req.expr_text, st))
                    });
                }
                Expr::Subquery(sq) => {
                    let b = self.eval_standalone_subquery_batch(sq, ts)?;
                    return self.render_batch(&b, true, req);
                }
                _ => {}
            }
        }
        match self.eval_expr_batch(expr, grid)? {
            EvalBatchOut::Batch(batch) => self.render_batch(&batch, req.is_range, req),
            out => {
                let src = out.as_scalar_source().unwrap();
                if req.is_range {
                    let vals = (0..grid.count).map(|i| src.at(i)).collect();
                    return self.render_batch(
                        &pointwise::single_empty_series(grid, vals, false),
                        true,
                        req,
                    );
                }
                let v = src.at(0);
                self.finish_json(req, |a, st| {
                    Ok(encode_scalar_or_string_json(
                        ts,
                        Ok(v),
                        a,
                        req.expr_text,
                        st,
                    ))
                })
            }
        }
    }

    fn eval_expr_batch(&mut self, expr: &Expr, grid: StepGrid) -> Result<EvalBatchOut, EvalError> {
        self.check()?;
        let saved = self.counts.samples_used;
        let (out, in_place) = self.eval_expr_batch_inner(unwrap_parens(expr), grid)?;
        let out_samples = out.sample_count();
        if !in_place {
            let peak = self.counts.samples_used.saturating_add(out_samples);
            self.counts.peak_samples = self.counts.peak_samples.max(peak);
            check_sample_limit(peak)?;
        }
        self.counts.samples_used = saved.saturating_add(out_samples);
        self.counts.peak_samples = self.counts.peak_samples.max(self.counts.samples_used);
        check_sample_limit(self.counts.samples_used)?;
        Ok(out)
    }

    fn eval_expr_batch_inner(
        &mut self,
        expr: &Expr,
        grid: StepGrid,
    ) -> Result<(EvalBatchOut, bool), EvalError> {
        if self.allow_cluster_sub_pushdown
            && !self.db.is_cancelled()
            && !matches!(expr, Expr::NumberLiteral(_, _))
            && let Some(plan) = cluster_window_plan(
                expr,
                grid.start_ms,
                grid.end_ms,
                grid.step_ms.saturating_mul(1_000_000),
                self.lookback_ms.saturating_mul(1_000_000),
            )
            && let Ok(sel) = CompiledSelector::from_matchers(plan.matchers.clone())
            && let Some(Ok(bm)) = self.db.try_cluster_window(&plan, &sel)
            && !self.db.is_cancelled()
        {
            self.counts.series_touched += bm.series_touched;
            return Ok((
                EvalBatchOut::Batch(SeriesBatch::from_series_vec(grid, bm.series)),
                false,
            ));
        }
        match expr {
            Expr::NumberLiteral(v, _) => Ok((EvalBatchOut::ConstScalar(*v), true)),
            Expr::Unary { op, expr, .. } => self.eval_batch_unary(*op, expr, grid),
            Expr::VectorSelector(_) => {
                let spec = scan::extract_scan_spec(expr, self.lookback_ms)?
                    .ok_or_else(|| EvalError::Execution("invalid vector selector".into()))?;
                Ok((self.eval_batch_step_scan(&spec, grid)?, false))
            }
            Expr::Aggregate {
                op,
                expr,
                param,
                grouping,
                without,
                pos,
            } => Ok((
                self.eval_batch_aggregate(
                    *op,
                    expr,
                    param.as_deref(),
                    grouping,
                    *without,
                    *pos,
                    grid,
                )?,
                false,
            )),
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
                return_bool,
                pos,
            } => self.eval_batch_binary(*op, lhs, rhs, matching.as_ref(), *return_bool, *pos, grid),
            Expr::Call { func, args, pos } => {
                if let Some(spec) = scan::extract_scan_spec(expr, self.lookback_ms)? {
                    return Ok((self.eval_batch_step_scan(&spec, grid)?, false));
                }
                if args
                    .iter()
                    .any(|e| matches!(unwrap_parens(e), Expr::Subquery(_)))
                {
                    return Ok((self.eval_batch_subquery_call(func, args, grid)?, false));
                }
                match func.as_str() {
                    "label_replace" | "label_join" => {
                        Ok((self.eval_batch_label_transform(func, args, grid)?, true))
                    }
                    "histogram_quantile" | "histogram_fraction" => {
                        Ok((self.eval_batch_histogram_call(func, args, grid)?, false))
                    }
                    _ => self.eval_batch_pointwise_call(func, args, *pos, grid),
                }
            }
            _ => Err(EvalError::Execution(
                "unexpected expression type in evaluator".into(),
            )),
        }
    }
}

pub(crate) fn unwrap_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(inner, _) = expr {
        expr = inner;
    }
    expr
}

pub(crate) fn align_subquery_start(start: i64, step: i64) -> Option<i64> {
    if step <= 0 {
        return None;
    }
    let (s, st) = (i128::from(start), i128::from(step));
    i64::try_from(s - s.rem_euclid(st) + st).ok()
}

fn resolve_dur(
    slot: &mut i64,
    expr: &Option<DurationExpr>,
    s: i64,
    r: i64,
    pos_msg: Option<&str>,
) -> Result<()> {
    if let Some(d) = expr {
        *slot = d.eval_ms(s, r)?;
        if let Some(msg) = pos_msg {
            anyhow::ensure!(*slot > 0, "{msg}");
        }
    }
    Ok(())
}

fn resolve_dynamic_durations(expr: &mut Expr, s: i64, r: i64) -> Result<()> {
    const POS: Option<&str> = Some("duration must be greater than 0");
    match expr {
        Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _) => Ok(()),
        Expr::VectorSelector(vs) => resolve_dur(&mut vs.offset_ms, &vs.offset_expr, s, r, None),
        Expr::MatrixSelector(ms) => {
            resolve_dur(&mut ms.range_ms, &ms.range_expr, s, r, POS)?;
            resolve_dur(&mut ms.vector.offset_ms, &ms.vector.offset_expr, s, r, None)
        }
        Expr::Subquery(sq) => {
            resolve_dur(&mut sq.range_ms, &sq.range_expr, s, r, POS)?;
            resolve_dur(
                &mut sq.step_ms,
                &sq.step_expr,
                s,
                r,
                Some("subquery step must be greater than 0"),
            )?;
            resolve_dur(&mut sq.offset_ms, &sq.offset_expr, s, r, None)?;
            resolve_dynamic_durations(&mut sq.expr, s, r)
        }
        Expr::Paren(i, _) | Expr::Unary { expr: i, .. } => resolve_dynamic_durations(i, s, r),
        Expr::Binary { lhs, rhs, .. } => {
            resolve_dynamic_durations(lhs, s, r)?;
            resolve_dynamic_durations(rhs, s, r)
        }
        Expr::Aggregate { expr, param, .. } => {
            if let Some(p) = param {
                resolve_dynamic_durations(p, s, r)?;
            }
            resolve_dynamic_durations(expr, s, r)
        }
        Expr::Call { args, .. } => args
            .iter_mut()
            .try_for_each(|a| resolve_dynamic_durations(a, s, r)),
    }
}

pub(super) fn is_stats_hint_eligible(expr: &Expr) -> bool {
    match unwrap_parens(expr) {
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

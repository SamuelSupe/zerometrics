//! Unified composable physical execution dispatcher over `SeriesBatch`.
//! Replaces the old fragmented AST-specialized `eval/range.rs` fast paths (`clamp`/`div_scalar`/
//! `try_eval_range_binary_aligned`/`eval_range_matrix_borrowed`) with ONE general-purpose
//! physical pipeline covering BOTH instant (`grid.count == 1`) AND range (`grid.count >= 1`)
//! AND subquery grids seamlessly.
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit},
    scan::extract_scan_spec,
};
use crate::{ast::*, matcher::CompiledSelector, value::StepGrid};

impl<'a> Evaluator<'a> {
    /// Evaluate ANY PromQL expression over `grid` (instant, range, or subquery) through the
    /// unified general-purpose physical operator DAG, returning `Ok(None)` only for exotic
    /// expressions that delegate to `eval_at` (e.g. `timestamp(vs)`, `StringLiteral`,
    /// direct `MatrixSelector`, or non-constant dynamic scalar arguments).
    pub(super) fn eval_expr_batch(
        &mut self,
        expr: &Expr,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        self.check()?;

        // Distributed cluster shard pushdown (ONLY active when `db` is a cluster gateway;
        // local storage returns `None` immediately and executes on the unified Morsel engine!).
        if self.allow_cluster_sub_pushdown
            && grid.start_ms == self.start_ms
            && grid.end_ms == self.end_ms
            && grid.step_ms == self.step_ms
        {
            let step_ns = grid.step_ms.saturating_mul(1_000_000);
            let lookback_ns = self.lookback_ms.saturating_mul(1_000_000);
            if let Some(plan) = crate::parser::cluster_window_plan(
                expr,
                grid.start_ms,
                grid.end_ms,
                step_ns,
                lookback_ns,
            ) && let Ok(sel) = CompiledSelector::from_matchers(plan.matchers.clone())
                && let Some(Ok(mut bm)) = self.db.try_cluster_window(&plan, &sel)
            {
                self.check()?;
                let pts: usize = bm.series.iter().map(|s| s.floats.len()).sum();
                self.peak_samples = self.peak_samples.max(self.samples_used.saturating_add(pts));
                check_sample_limit(self.peak_samples)?;
                self.samples_used = self.samples_used.saturating_add(pts);
                self.series_touched += bm.series_touched;
                bm.series.sort_by(|a, b| a.metric.cmp(&b.metric));
                return Ok(Some(EvalBatchOut::Batch(SeriesBatch::from_series_vec(
                    grid, bm.series,
                ))));
            }
        }

        match expr {
            Expr::NumberLiteral(v, _) => Ok(Some(EvalBatchOut::ConstScalar(*v))),
            Expr::StringLiteral(_, _, _) | Expr::MatrixSelector(_) | Expr::Subquery(_) => Ok(None),
            Expr::Paren(inner, _) => self.eval_expr_batch(inner, grid),
            Expr::Unary {
                op, expr: inner, ..
            } => self.eval_batch_unary(*op, inner, grid),
            Expr::VectorSelector(_) => {
                if let Some(spec) = extract_scan_spec(expr, self.lookback_ms)? {
                    self.eval_batch_step_scan(&spec, grid).map(Some)
                } else {
                    Ok(None)
                }
            }
            Expr::Aggregate {
                op,
                expr: inner,
                param,
                grouping,
                without,
                pos,
            } => self.eval_batch_aggregate(
                *op,
                inner,
                param.as_deref(),
                grouping,
                *without,
                *pos,
                grid,
            ),
            Expr::Binary {
                op,
                lhs,
                rhs,
                matching,
                return_bool,
                pos,
            } => self.eval_batch_binary(*op, lhs, rhs, matching.as_ref(), *return_bool, *pos, grid),
            Expr::Call { func, args, pos } => self.eval_batch_call(expr, func, args, *pos, grid),
        }
    }

    fn eval_batch_call(
        &mut self,
        expr: &Expr,
        func: &str,
        args: &[Expr],
        pos: usize,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        // 1. Unified `StepScan` for ALL `MatrixSelector` functions (`rate`, `increase`, `delta`,
        //    `irate`, `idelta`, `resets`, `changes`, ALL `*_over_time`, `deriv`, `predict_linear`,
        //    `stddev/stdvar_over_time`, `quantile_over_time`, `absent_over_time`).
        if let Some(spec) = extract_scan_spec(expr, self.lookback_ms)? {
            return self.eval_batch_step_scan(&spec, grid).map(Some);
        }

        // 2. Single-pass unified-grid `Subquery` calls (`max_over_time(inner[30m:1m])`,
        //    `avg_over_time(inner[15m:1m])`, `rate(inner[5m:30s])`, `absent_over_time(...)`, etc.).
        if let Some(out) = self.eval_batch_subquery_call(func, args, pos, grid)? {
            return Ok(Some(out));
        }

        // 3. Topology-reused `HistogramQuantile` & `HistogramFraction`.
        if matches!(func, "histogram_quantile" | "histogram_fraction") {
            return self.eval_batch_histogram_call(func, args, grid);
        }

        // 4. Deduplicated `LabelTransform` (`label_replace` / `label_join`).
        if matches!(func, "label_replace" | "label_join") {
            return self.eval_batch_label_transform(func, args, grid);
        }

        // 5. Unified pointwise math/trig/clamp/round/sort/absent/histogram_*/vector/scalar/time/calendar.
        self.eval_batch_pointwise_call(func, args, pos, grid)
    }
}

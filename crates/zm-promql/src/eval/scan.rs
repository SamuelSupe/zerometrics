//! Unified `StepScan` physical operator supporting BOTH bare `Expr::VectorSelector`
//! and ALL `MatrixSelector` functions (`rate`, `increase`, `delta`, `irate`, `idelta`,
//! `resets`, `changes`, ALL `*_over_time`, `deriv`, `predict_linear`, `stddev/stdvar_over_time`,
//! `quantile_over_time`, `absent_over_time`) in ONE single-pass sliding-window cursor engine.
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit, pack_step_rows_auto},
    count_samples_after, map_select_error,
    selector::matrix_window_bounds,
};
use crate::{
    ast::{Expr, VectorSelector},
    functions::{
        BorrowedRangeScratch, FuncArg, FuncContext, FuncOut, absent_labels, eval_function,
        eval_window_float_slice, interpolate_histograms, maybe_warn_not_counter_name,
    },
    histogram::CounterResetHint,
    matcher::CompiledSelector,
    value::{
        Annotations, BatchValues, FPoint, HPoint, HistOverlay, KeyArena, Labels, MorselEval,
        MorselSource, SampleValue, SelectedSeries, Series, SeriesKey, StepGrid, WindowMorselReq,
        WindowOp, canonical_from_labels, go_quote_bytes, is_stale_nan,
    },
};
use rayon::prelude::*;
use std::{borrow::Cow, time::Instant};

/// Parsed scan specification extracted uniformly from any `VectorSelector` or `func(MatrixSelector, ...)`.
pub(super) struct ScanSpec<'a> {
    pub vs: &'a VectorSelector,
    pub op: WindowOp,
    pub window_ms: i64,
    pub arg_pos: usize,
    pub param_pos: usize,
    pub raw_expr: &'a Expr,
    pub raw_args: &'a [Expr],
    pub matrix_arg_idx: usize,
    pub is_absent_over_time: bool,
}

pub(super) fn unwrap_const_scalar(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Paren(inner, _) => unwrap_const_scalar(inner),
        Expr::NumberLiteral(v, _) => Some(*v),
        Expr::Unary { op, expr, .. } => {
            let v = unwrap_const_scalar(expr)?;
            Some(if *op == crate::ast::UnaryOp::Sub {
                -v
            } else {
                v
            })
        }
        _ => None,
    }
}

/// Match ANY `VectorSelector` or `func(MatrixSelector, ...)` uniformly — ZERO metric-name or query specialization!
pub(super) fn extract_scan_spec<'a>(
    expr: &'a Expr,
    lookback_ms: i64,
) -> Result<Option<ScanSpec<'a>>, EvalError> {
    let mut e = expr;
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    match e {
        Expr::VectorSelector(vs) => Ok(Some(ScanSpec {
            vs,
            op: WindowOp::VectorSelector { lookback_ms },
            window_ms: lookback_ms,
            arg_pos: vs.pos,
            param_pos: vs.pos,
            raw_expr: e,
            raw_args: &[],
            matrix_arg_idx: 0,
            is_absent_over_time: false,
        })),
        Expr::Call { func, args, .. } => {
            let mut m_idx = None;
            let mut scalar_param: Option<(f64, usize)> = None;
            for (i, a) in args.iter().enumerate() {
                let mut inner = a;
                while let Expr::Paren(p, _) = inner {
                    inner = p;
                }
                if matches!(inner, Expr::MatrixSelector(_)) {
                    if m_idx.is_some() {
                        return Ok(None);
                    }
                    m_idx = Some(i);
                } else if let Some(v) = unwrap_const_scalar(inner) {
                    if scalar_param.is_some() {
                        return Ok(None);
                    }
                    scalar_param = Some((v, a.pos()));
                } else {
                    return Ok(None);
                }
            }
            let Some(m_idx) = m_idx else {
                return Ok(None);
            };
            let mut inner_ms = &args[m_idx];
            while let Expr::Paren(p, _) = inner_ms {
                inner_ms = p;
            }
            let Expr::MatrixSelector(ms) = inner_ms else {
                return Ok(None);
            };
            // Validate anchored/smoothed modifier restrictions at evaluation time (422 execution).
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
            if func == "absent_over_time" {
                return Ok(Some(ScanSpec {
                    vs: &ms.vector,
                    op: WindowOp::PresentOverTime,
                    window_ms: ms.range_ms,
                    arg_pos: args[m_idx].pos(),
                    param_pos: args[m_idx].pos(),
                    raw_expr: e,
                    raw_args: args,
                    matrix_arg_idx: m_idx,
                    is_absent_over_time: true,
                }));
            }
            let Some(op) = WindowOp::from_matrix_func(func, scalar_param.map(|(v, _)| v)) else {
                return Ok(None);
            };
            let param_pos = scalar_param.map_or(args[m_idx].pos(), |(_, p)| p);
            Ok(Some(ScanSpec {
                vs: &ms.vector,
                op,
                window_ms: ms.range_ms,
                arg_pos: args[m_idx].pos(),
                param_pos,
                raw_expr: e,
                raw_args: args,
                matrix_arg_idx: m_idx,
                is_absent_over_time: false,
            }))
        }
        _ => Ok(None),
    }
}

/// Compute exact storage selection `[lo_ms, hi_ms]` for a `ScanSpec` over `grid`.
pub(super) fn scan_time_bounds(
    eval: &Evaluator<'_>,
    spec: &ScanSpec<'_>,
    grid: StepGrid,
) -> (i64, i64, Option<i64>) {
    let vs = spec.vs;
    let pinned_ts = match (vs.timestamp_ms, vs.start_or_end) {
        (Some(t), _) => Some(t),
        (None, Some(crate::ast::StartOrEnd::Start)) => Some(eval.start_ms),
        (None, Some(crate::ast::StartOrEnd::End)) => Some(eval.end_ms),
        (None, None) => None,
    };
    let s_first = pinned_ts.unwrap_or(grid.start_ms);
    let s_last = pinned_ts.unwrap_or(grid.end_ms);
    let (lo, hi) = if matches!(spec.op, WindowOp::VectorSelector { .. }) {
        let lo = s_first
            .saturating_sub(vs.offset_ms)
            .saturating_sub(eval.lookback_ms)
            .saturating_add(1);
        let hi = if vs.smoothed {
            s_last
                .saturating_sub(vs.offset_ms)
                .saturating_add(eval.lookback_ms)
        } else {
            s_last.saturating_sub(vs.offset_ms)
        };
        (lo, hi)
    } else {
        let lb = if vs.anchored || vs.smoothed {
            eval.lookback_ms
        } else {
            0
        };
        let lo = s_first
            .saturating_sub(vs.offset_ms)
            .saturating_sub(spec.window_ms)
            .saturating_sub(lb);
        let hi = if vs.smoothed {
            s_last
                .saturating_sub(vs.offset_ms)
                .saturating_add(eval.lookback_ms)
        } else {
            s_last.saturating_sub(vs.offset_ms)
        };
        (lo, hi)
    };
    (lo, hi, pinned_ts)
}

pub(super) fn build_morsel_req(
    eval: &Evaluator<'_>,
    spec: &ScanSpec<'_>,
    grid: StepGrid,
    pinned_ts: Option<i64>,
) -> WindowMorselReq {
    WindowMorselReq {
        op: spec.op,
        grid,
        window_ms: spec.window_ms,
        offset_ms: spec.vs.offset_ms,
        pinned_ts,
        lookback_ms: eval.lookback_ms,
        anchored: spec.vs.anchored,
        smoothed: spec.vs.smoothed,
        use_start_timestamps: eval.use_start_timestamps,
        stats_hint_mode: eval.stats_hint_mode,
        collect_stats: eval.collect_stats,
        arg_pos: spec.arg_pos,
        param_pos: spec.param_pos,
    }
}

/// Adaptive Morsel chunk size & parallelism decision.
/// Balances multi-core CPU saturation against `Blocks::visit` per-morsel page-lookup overhead:
/// - Heavy per-window math (`stddev/stdvar/quantile/deriv/predict_linear`) fans out even on
///   moderate series counts (`>= 64` series).
/// - High-cardinality scans (`65k–1M+` series) size morsels proportionally to Rayon thread count
///   so every core stays busy while cutting repeated page visits 8–15×!
#[inline]
pub(super) fn morsel_schedule(
    total_series: usize,
    steps: usize,
    op: WindowOp,
    active_concurrency: usize,
) -> (usize, bool) {
    let heavy_window = matches!(
        op,
        WindowOp::StddevOverTime
            | WindowOp::StdvarOverTime
            | WindowOp::QuantileOverTime(_)
            | WindowOp::Deriv
            | WindowOp::PredictLinear(_)
    );
    let work = total_series.saturating_mul(steps);
    let should_par = active_concurrency <= 4
        && total_series >= 64
        && (total_series >= 2048 || work >= 8_192 || (heavy_window && work >= 2_048));
    if !should_par {
        return (total_series.max(1), false);
    }
    let threads = rayon::current_num_threads().clamp(2, 16);
    let chunk_size = if total_series >= 65_536 {
        if steps <= 4 {
            (total_series / (threads * 2)).clamp(4096, 32_768)
        } else if steps <= 40 {
            (total_series / (threads * 3)).clamp(4096, 32_768)
        } else {
            (total_series / (threads * 2)).clamp(4096, 16_384)
        }
    } else if total_series >= 4096 {
        (total_series / (threads * 2)).clamp(1024, 4096)
    } else if heavy_window {
        (total_series / threads).clamp(64, 512)
    } else {
        (total_series / (threads * 2)).clamp(256, 1024)
    };
    (chunk_size, total_series > chunk_size)
}

impl<'a> Evaluator<'a> {
    /// Unified `StepScan` execution: returns compact SoA `SeriesBatch` with late label materialization.
    pub(super) fn eval_batch_step_scan(
        &mut self,
        spec: &ScanSpec<'_>,
        grid: StepGrid,
    ) -> Result<EvalBatchOut, EvalError> {
        self.check()?;
        let (lo, hi, pinned_ts) = scan_time_bounds(self, spec, grid);

        // Try local storage-backed MorselSource first (zero eager `Labels`, `Blocks` page cache, parallel morsels!).
        let sel = CompiledSelector::from_matchers(spec.vs.matchers.clone())
            .map_err(|e| EvalError::BadData(e.to_string()))?;

        if !self.collect_stats
            && let Some(src_res) = self.db.open_morsel_source(&sel, lo, hi)
        {
            let source = src_res.map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            let batch =
                self.eval_morsel_source_to_batch(&*source, spec, grid, lo, hi, pinned_ts)?;
            return self.finish_scan_batch(spec, grid, batch);
        }

        // General path (`MemDb` unit tests or Cluster remote `select`): use prefetched or fetch on demand.
        let vs_key = spec.vs as *const VectorSelector as usize;
        let (selected, was_prefetched) = if let Some(p) = self.prefetched.remove(&vs_key) {
            (p, true)
        } else {
            let rows = self
                .db
                .select(lo, hi, &sel)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            self.series_touched += rows.len();
            (rows, false)
        };
        let batch_res = self.eval_selected_series_to_batch(&selected, spec, grid, pinned_ts);
        if was_prefetched {
            self.prefetched.insert(vs_key, selected);
        }
        let batch = batch_res?;
        self.finish_scan_batch(spec, grid, batch)
    }

    fn finish_scan_batch(
        &mut self,
        spec: &ScanSpec<'_>,
        grid: StepGrid,
        batch: SeriesBatch,
    ) -> Result<EvalBatchOut, EvalError> {
        if !spec.is_absent_over_time {
            return Ok(EvalBatchOut::Batch(batch));
        }
        // `absent_over_time`: emit 1.0 with `absent_labels` on steps where NO series was present.
        let mut present_any = vec![false; grid.count];
        for si in 0..batch.len() {
            batch.values.for_each_present(si, |sidx, _| {
                present_any[sidx as usize] = true;
            });
        }
        if let Some(hists) = &batch.histograms {
            for (_, pts) in hists {
                for &(sidx, _) in pts {
                    present_any[sidx as usize] = true;
                }
            }
        }
        let mut step_idx = Vec::new();
        let mut vals = Vec::new();
        for (s, &has) in present_any.iter().enumerate() {
            if !has {
                step_idx.push(s as u32);
                vals.push(1.0);
            }
        }
        if step_idx.is_empty() {
            return Ok(EvalBatchOut::Batch(SeriesBatch::empty(grid)));
        }
        let lbls = absent_labels(spec.raw_args.first());
        let mut kbuf = Vec::new();
        canonical_from_labels(&lbls, &mut kbuf);
        let mut arena = KeyArena::with_capacity(1, kbuf.len());
        let kidx = arena.push(&kbuf);
        let offsets = vec![0u32, step_idx.len() as u32];
        Ok(EvalBatchOut::Batch(SeriesBatch {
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
        }))
    }

    fn eval_morsel_source_to_batch(
        &mut self,
        source: &dyn MorselSource,
        spec: &ScanSpec<'_>,
        grid: StepGrid,
        lo: i64,
        hi: i64,
        pinned_ts: Option<i64>,
    ) -> Result<SeriesBatch, EvalError> {
        let total = source.total_series();
        self.series_touched += total;
        let req = build_morsel_req(self, spec, grid, pinned_ts);
        let (chunk_size, parallel) =
            morsel_schedule(total, grid.count, spec.op, self.db.active_concurrency());

        let ranges: Vec<std::ops::Range<usize>> = (0..total)
            .step_by(chunk_size)
            .map(|start| start..(start + chunk_size).min(total))
            .collect();

        let morsels: Vec<MorselEval> = if parallel {
            ranges
                .par_iter()
                .map(|r| {
                    source
                        .eval_window_morsel(r.clone(), &req)
                        .map_err(|e| map_select_error(e, self.db.is_cancelled()))
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            ranges
                .iter()
                .map(|r| {
                    self.check()?;
                    source
                        .eval_window_morsel(r.clone(), &req)
                        .map_err(|e| map_select_error(e, self.db.is_cancelled()))
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut total_active = 0usize;
        let mut total_pts = 0usize;
        let mut any_used_spans = false;
        let mut any_fell_back = false;
        let mut all_safe = true;
        let mut any_hists = false;
        let base_samples = self.samples_used;

        for m in &morsels {
            total_active += m.active_ids.len();
            total_pts += m.values.total_points();
            any_used_spans |= m.stats.used_float_spans;
            any_fell_back |= m.stats.fell_back;
            all_safe &= m.all_safe_finite;
            if m.histograms.as_ref().is_some_and(|h| !h.is_empty()) {
                any_hists = true;
            }
            self.total_queryable += m.stats.total_queryable;
            self.samples_read += m.stats.samples_read;
            let cur_peak = base_samples
                .saturating_add(total_pts)
                .saturating_add(m.stats.max_win_samples);
            if cur_peak > self.peak_samples {
                self.peak_samples = cur_peak;
            }
            check_sample_limit(cur_peak)?;
        }

        // Counter-name info annotation (`rate` / `increase` on non-counter float metrics):
        // Detailed morsels already emit this strictly for pure-float windows in `eval_window_float_slice`
        // (never for Native Histograms!), so only span-evaluated pure-float morsels need it here.
        if spec.op.is_counter_rate() && total_active > 0 {
            let mut warned_exact = false;
            for m in &morsels {
                if !m.stats.used_float_spans || m.active_ids.is_empty() {
                    continue;
                }
                if let Some(mname) = source.exact_single_metric_name() {
                    if !warned_exact {
                        maybe_warn_not_counter_name(mname, spec.arg_pos, &mut self.annos);
                        warned_exact = true;
                    }
                } else {
                    for name in source.catalog().collect_non_counter_names(&m.active_ids) {
                        maybe_warn_not_counter_name(&name, spec.arg_pos, &mut self.annos);
                    }
                }
            }
        }

        let drop_name = !spec.op.keeps_name();
        let mut keys = Vec::with_capacity(total_active);
        let mut active_ids_flat = Vec::with_capacity(total_active);
        let mut hists_out: HistOverlay = Vec::new();

        // Decide Dense vs CSR Sparse for merged batch.
        let dense_slots = total_active.saturating_mul(grid.count);
        let use_dense = !any_hists
            && (grid.count == 1 && total_pts == total_active
                || (dense_slots <= 1_000_000
                    && total_pts.saturating_mul(3) >= dense_slots.saturating_mul(2)));

        let values = if use_dense && grid.count == 1 && total_pts == total_active {
            let mut vals = Vec::with_capacity(total_active);
            for m in morsels {
                self.annos.merge(m.annotations);
                for (local_si, &id) in m.active_ids.iter().enumerate() {
                    keys.push(SeriesKey::Storage { id, drop_name });
                    active_ids_flat.push(id);
                    vals.push(m.values.value_at(local_si, 0).unwrap_or(0.0));
                }
            }
            BatchValues::Dense {
                vals,
                present: Vec::new(),
                steps: 1,
            }
        } else if use_dense {
            let mut vals = vec![0.0f64; dense_slots];
            let all_present = total_pts == dense_slots;
            let mut present = if all_present {
                Vec::new()
            } else {
                vec![0u64; dense_slots.div_ceil(64)]
            };
            let mut out_si = 0usize;
            for m in morsels {
                self.annos.merge(m.annotations);
                for (local_si, &id) in m.active_ids.iter().enumerate() {
                    keys.push(SeriesKey::Storage { id, drop_name });
                    active_ids_flat.push(id);
                    let base = out_si * grid.count;
                    m.values.for_each_present(local_si, |sidx, v| {
                        let idx = base + sidx as usize;
                        vals[idx] = v;
                        if !all_present {
                            present[idx >> 6] |= 1u64 << (idx & 63);
                        }
                    });
                    out_si += 1;
                }
            }
            BatchValues::Dense {
                vals,
                present,
                steps: grid.count,
            }
        } else {
            let mut offsets = Vec::with_capacity(total_active + 1);
            offsets.push(0u32);
            let mut step_idx = Vec::with_capacity(total_pts);
            let mut vals = Vec::with_capacity(total_pts);
            for m in morsels {
                self.annos.merge(m.annotations);
                let base_si = keys.len();
                for (local_si, &id) in m.active_ids.iter().enumerate() {
                    keys.push(SeriesKey::Storage { id, drop_name });
                    active_ids_flat.push(id);
                    m.values.for_each_present(local_si, |sidx, v| {
                        step_idx.push(sidx);
                        vals.push(v);
                    });
                    offsets.push(step_idx.len() as u32);
                }
                if let Some(ov) = m.histograms {
                    for (local_si, hpts) in ov {
                        hists_out.push((base_si + local_si, hpts));
                    }
                }
            }
            BatchValues::Sparse {
                offsets,
                step_idx,
                vals,
            }
        };

        self.db.record_columnar_scan(
            total_active,
            hi,
            any_used_spans && !any_fell_back && !source.has_derived(),
            any_fell_back,
        );

        let keys_guaranteed_unique = !drop_name
            || (source.exact_single_metric_name().is_some()
                && !source.catalog().has_any_metadata_labels(&active_ids_flat));

        let mut batch = SeriesBatch {
            grid,
            keys,
            arena: KeyArena::default(),
            values,
            histograms: (!hists_out.is_empty()).then_some(hists_out),
            keys_guaranteed_unique,
            all_safe_finite: all_safe,
        };

        // Append derived rollup series if storage has rollup tiers configured.
        if source.has_derived() {
            let derived = source
                .derived_series(lo, hi)
                .map_err(|e| map_select_error(e, self.db.is_cancelled()))?;
            if !derived.is_empty() {
                let d_batch =
                    self.eval_selected_series_to_batch(&derived, spec, grid, pinned_ts)?;
                batch = concat_batches(batch, d_batch);
            }
        }

        if !batch.keys_guaranteed_unique && !spec.is_absent_over_time {
            batch.merge_same_key(Some(source.catalog()))?;
        }
        let out_samples = batch.sample_count();
        self.samples_used = base_samples.saturating_add(out_samples);
        self.peak_samples = self.peak_samples.max(self.samples_used);
        check_sample_limit(self.peak_samples)?;
        Ok(batch)
    }

    /// General single-pass sliding-window scan over `Vec<SelectedSeries>` (`MemDb`, cluster, derived rollups).
    pub(super) fn eval_selected_series_to_batch(
        &mut self,
        selected: &[SelectedSeries],
        spec: &ScanSpec<'_>,
        grid: StepGrid,
        pinned_ts: Option<i64>,
    ) -> Result<SeriesBatch, EvalError> {
        if selected.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }
        let vs = spec.vs;
        let op = spec.op;
        let drop_name = !op.keeps_name();
        let all_pure_float = selected.iter().all(|s| s.histograms.is_empty());

        if all_pure_float && !vs.smoothed {
            return self.eval_selected_pure_float(selected, spec, grid, pinned_ts, drop_name);
        }

        // General path with histograms or smoothed vector selector.
        let mut out_keys = Vec::with_capacity(selected.len());
        let mut out_arena =
            KeyArena::with_capacity(selected.len(), selected.len().saturating_mul(64));
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(selected.len());
        let mut out_hists: HistOverlay = Vec::new();
        let mut key_buf = Vec::with_capacity(128);
        let base_samples = self.samples_used;
        let mut accum_out = 0usize;

        for s in selected {
            self.check()?;
            let mut f_row: Vec<(u32, f64)> = Vec::new();
            let mut h_row: Vec<(u32, HPoint)> = Vec::new();
            let mut out_metric: Option<Labels> = None;

            for step in 0..grid.count {
                if step % 64 == 0 {
                    self.check()?;
                }
                let ts = grid.ts(step);
                let eval_ts = pinned_ts.unwrap_or(ts).saturating_sub(vs.offset_ms);

                if matches!(op, WindowOp::VectorSelector { .. }) {
                    let lo = eval_ts.saturating_sub(self.lookback_ms);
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
                            let h_opt = if i < h_in_win.len() && h_in_win[i].ts == eval_ts {
                                Some(h_in_win[i].hist.clone())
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
                                    None
                                } else {
                                    let is_counter = prev.hist.counter_reset_hint
                                        != CounterResetHint::GaugeType
                                        || next.hist.counter_reset_hint
                                            != CounterResetHint::GaugeType;
                                    interpolate_histograms(
                                        &prev.hist, prev.ts, &next.hist, next.ts, eval_ts,
                                        is_counter,
                                    )
                                    .ok()
                                    .map(|mut h| {
                                        h.counter_reset_hint = CounterResetHint::Unknown;
                                        h
                                    })
                                }
                            } else if i > 0 {
                                let mut h = h_in_win[i - 1].hist.clone();
                                h.counter_reset_hint = CounterResetHint::Unknown;
                                Some(h)
                            } else {
                                None
                            };
                            if let Some(h) = h_opt {
                                self.total_queryable += h.sample_size();
                                self.samples_read += h.sample_size();
                                h_row.push((
                                    step as u32,
                                    HPoint {
                                        ts,
                                        hist: h,
                                        st: 0,
                                        reset_from_prior: false,
                                    },
                                ));
                            }
                        } else if !f_in_win.is_empty() {
                            let i = f_in_win.partition_point(|p| p.ts < eval_ts);
                            let v_opt = if i < f_in_win.len() && f_in_win[i].ts == eval_ts {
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
                            if let Some(v) = v_opt {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                f_row.push((step as u32, v));
                            }
                        }
                        continue;
                    }
                    let f_idx = s.floats.partition_point(|p| p.ts <= eval_ts);
                    let f_cand = (f_idx > 0)
                        .then(|| s.floats[f_idx - 1])
                        .filter(|p| p.ts > lo);
                    let h_idx = s.histograms.partition_point(|p| p.ts <= eval_ts);
                    let h_cand = (h_idx > 0)
                        .then(|| &s.histograms[h_idx - 1])
                        .filter(|p| p.ts > lo);
                    match (f_cand, h_cand) {
                        (Some(fp), Some(hp)) if fp.ts >= hp.ts => {
                            if !is_stale_nan(fp.val) {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                f_row.push((step as u32, fp.val));
                            }
                        }
                        (Some(_), Some(hp)) | (None, Some(hp)) => {
                            if !hp.hist.is_stale() {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                let mut hist = hp.hist.clone();
                                if self.stats_hint_mode
                                    && hp.reset_from_prior
                                    && hist.counter_reset_hint == CounterResetHint::Unknown
                                {
                                    hist.counter_reset_hint = CounterResetHint::CounterReset;
                                }
                                h_row.push((
                                    step as u32,
                                    HPoint {
                                        ts,
                                        hist,
                                        st: 0,
                                        reset_from_prior: false,
                                    },
                                ));
                            }
                        }
                        (Some(fp), None) => {
                            if !is_stale_nan(fp.val) {
                                self.total_queryable += 1;
                                self.samples_read += 1;
                                f_row.push((step as u32, fp.val));
                            }
                        }
                        (None, None) => {}
                    }
                } else {
                    // Matrix function over mixed float/histogram series.
                    let range_start = eval_ts.saturating_sub(spec.window_ms);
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
                    let win_samples = floats.len()
                        + histograms
                            .iter()
                            .map(|h| h.hist.sample_size())
                            .sum::<usize>();
                    if win_samples == 0 {
                        continue;
                    }
                    let cur_peak = base_samples + accum_out + win_samples;
                    self.peak_samples = self.peak_samples.max(cur_peak);
                    check_sample_limit(cur_peak)?;
                    self.total_queryable += win_samples;
                    if step == 0 || pinned_ts.is_none() {
                        if step == 0 {
                            self.samples_read += win_samples;
                        } else {
                            self.samples_read += count_samples_after(
                                &floats,
                                &histograms,
                                eval_ts.saturating_sub(grid.step_ms),
                            );
                        }
                    }
                    let mut evaluated = Vec::with_capacity(spec.raw_args.len());
                    for (ai, a) in spec.raw_args.iter().enumerate() {
                        if ai == spec.matrix_arg_idx {
                            evaluated.push(FuncArg::Matrix(vec![Series {
                                metric: s.metric.clone(),
                                floats: floats.clone(),
                                histograms: histograms.clone(),
                            }]));
                        } else if let Some(v) = unwrap_const_scalar(a) {
                            evaluated.push(FuncArg::Scalar(v));
                        } else {
                            return Err(EvalError::Execution("non-constant arg in scan".into()));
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
                        call_pos: spec.raw_expr.pos(),
                        raw_args: spec.raw_args,
                        annos: &mut self.annos,
                    };
                    if let FuncOut::Vector(mut vec) =
                        eval_function(op.as_func_name(), evaluated, &mut fctx)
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
            }

            if !f_row.is_empty() || !h_row.is_empty() {
                let series_samples = f_row.len()
                    + h_row
                        .iter()
                        .map(|(_, h)| h.hist.sample_size())
                        .sum::<usize>();
                accum_out += series_samples;
                self.samples_used = base_samples + accum_out;
                self.peak_samples = self.peak_samples.max(self.samples_used);
                check_sample_limit(self.peak_samples)?;

                let metric = out_metric.unwrap_or_else(|| {
                    if drop_name {
                        s.metric.drop_name()
                    } else {
                        s.metric.clone()
                    }
                });
                key_buf.clear();
                canonical_from_labels(&metric, &mut key_buf);
                let kidx = out_arena.push(&key_buf);
                let si = out_keys.len();
                out_keys.push(SeriesKey::Derived(kidx));
                out_rows.push(f_row);
                if !h_row.is_empty() {
                    out_hists.push((si, h_row));
                }
            }
        }

        let (values, all_safe) = pack_step_rows_auto(grid.count, &out_rows);
        let mut batch = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        if !spec.is_absent_over_time {
            batch.merge_same_key(None)?;
        }
        Ok(batch)
    }

    fn eval_selected_pure_float(
        &mut self,
        selected: &[SelectedSeries],
        spec: &ScanSpec<'_>,
        grid: StepGrid,
        pinned_ts: Option<i64>,
        drop_name: bool,
    ) -> Result<SeriesBatch, EvalError> {
        let vs = spec.vs;
        let op = spec.op;
        let db = self.db;
        let deadline = self.deadline;
        let lookback_ms = self.lookback_ms;
        let use_st = self.use_start_timestamps;
        let monotonic = pinned_ts.is_none() && !vs.anchored && !vs.smoothed;
        let is_selector = matches!(op, WindowOp::VectorSelector { .. });

        struct SeriesEvalOut {
            si: usize,
            pts: Vec<(u32, f64)>,
            max_win: usize,
            total_q: usize,
            samples_rd: usize,
            annos: Annotations,
        }

        let eval_one = |(si, s): (usize, &SelectedSeries)| -> Result<SeriesEvalOut, EvalError> {
            if db.is_cancelled() {
                return Err(EvalError::Canceled);
            }
            if Instant::now() >= deadline {
                return Err(EvalError::Timeout);
            }
            let mut pts = Vec::with_capacity(grid.count.min(256));
            let mut local_annos = Annotations::default();
            let mut max_win = 0usize;
            let mut total_q = 0usize;
            let mut samples_rd = 0usize;

            if is_selector {
                let raw = &s.floats;
                let n = raw.len();
                let mut hi = 0usize;
                for step in 0..grid.count {
                    if step % 64 == 0 {
                        if db.is_cancelled() {
                            return Err(EvalError::Canceled);
                        }
                        if Instant::now() >= deadline {
                            return Err(EvalError::Timeout);
                        }
                    }
                    let eval_ts = pinned_ts
                        .unwrap_or_else(|| grid.ts(step))
                        .saturating_sub(vs.offset_ms);
                    let lo_ts = eval_ts.saturating_sub(lookback_ms);
                    let idx = if monotonic {
                        while hi < n && raw[hi].ts <= eval_ts {
                            hi += 1;
                        }
                        hi
                    } else {
                        raw.partition_point(|p| p.ts <= eval_ts)
                    };
                    if idx > 0 {
                        let fp = raw[idx - 1];
                        if fp.ts > lo_ts && !is_stale_nan(fp.val) {
                            total_q += 1;
                            samples_rd += 1;
                            max_win = 1;
                            pts.push((step as u32, fp.val));
                        }
                    }
                }
            } else {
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
                let mut scratch = BorrowedRangeScratch::default();
                let mut stale_tmp: Vec<FPoint> = Vec::new();
                let mut warned_counter = false;
                let mut f_lo = 0usize;
                let mut f_hi = 0usize;
                let metric_name = s.metric.get("__name__");

                for step in 0..grid.count {
                    if step % 64 == 0 {
                        if db.is_cancelled() {
                            return Err(EvalError::Canceled);
                        }
                        if Instant::now() >= deadline {
                            return Err(EvalError::Timeout);
                        }
                    }
                    let ts = grid.ts(step);
                    let eval_ts = pinned_ts.unwrap_or(ts).saturating_sub(vs.offset_ms);
                    let range_start = eval_ts.saturating_sub(spec.window_ms);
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
                    if win_samples > max_win {
                        max_win = win_samples;
                        check_sample_limit(win_samples)?;
                    }
                    total_q += win_samples;
                    if step == 0 || pinned_ts.is_none() {
                        if step == 0 {
                            samples_rd += win_samples;
                        } else {
                            samples_rd += count_samples_after(
                                slice,
                                &[],
                                eval_ts.saturating_sub(grid.step_ms),
                            );
                        }
                    }
                    if let Some(v) = eval_window_float_slice(
                        op,
                        slice,
                        metric_name,
                        spec.arg_pos,
                        spec.param_pos,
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
                        pts.push((step as u32, v));
                    }
                }
            }

            Ok(SeriesEvalOut {
                si,
                pts,
                max_win,
                total_q,
                samples_rd,
                annos: local_annos,
            })
        };

        let use_par = selected.len() >= 16 && selected.len().saturating_mul(grid.count) >= 2048;
        let outcomes: Vec<SeriesEvalOut> = if use_par {
            selected
                .par_iter()
                .enumerate()
                .map(eval_one)
                .collect::<Result<Vec<_>, _>>()?
        } else {
            selected
                .iter()
                .enumerate()
                .map(eval_one)
                .collect::<Result<Vec<_>, _>>()?
        };

        let base_samples = self.samples_used;
        let mut accum_out = 0usize;
        let mut out_keys = Vec::with_capacity(outcomes.len());
        let mut out_arena =
            KeyArena::with_capacity(outcomes.len(), outcomes.len().saturating_mul(64));
        let mut out_rows = Vec::with_capacity(outcomes.len());
        let mut key_buf = Vec::with_capacity(128);

        for item in outcomes {
            let cur_peak = base_samples + accum_out + item.max_win;
            self.peak_samples = self.peak_samples.max(cur_peak);
            check_sample_limit(cur_peak)?;
            self.total_queryable += item.total_q;
            self.samples_read += item.samples_rd;
            self.annos.merge(item.annos);
            if !item.pts.is_empty() {
                accum_out += item.pts.len();
                self.samples_used = base_samples + accum_out;
                self.peak_samples = self.peak_samples.max(self.samples_used);
                check_sample_limit(self.samples_used)?;

                let metric = if drop_name {
                    selected[item.si].metric.drop_name()
                } else {
                    selected[item.si].metric.clone()
                };
                key_buf.clear();
                canonical_from_labels(&metric, &mut key_buf);
                let kidx = out_arena.push(&key_buf);
                out_keys.push(SeriesKey::Derived(kidx));
                out_rows.push(item.pts);
            }
        }

        let (values, all_safe) = pack_step_rows_auto(grid.count, &out_rows);
        let mut batch = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: None,
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        if !spec.is_absent_over_time {
            batch.merge_same_key(None)?;
        }
        Ok(batch)
    }
}

/// Concatenate two `SeriesBatch`es on the same `StepGrid` (used when merging storage + derived rollups).
fn concat_batches(mut a: SeriesBatch, b: SeriesBatch) -> SeriesBatch {
    if b.is_empty() {
        return a;
    }
    if a.is_empty() {
        return b;
    }
    let grid = a.grid;
    let total = a.len() + b.len();
    let mut keys = Vec::with_capacity(total);
    let mut arena = KeyArena::with_capacity(
        a.arena.len() + b.arena.len(),
        a.arena.byte_len() + b.arena.byte_len(),
    );
    for &k in &a.keys {
        match k {
            SeriesKey::Storage { .. } => keys.push(k),
            SeriesKey::Derived(idx) => keys.push(SeriesKey::Derived(arena.push(a.arena.get(idx)))),
        }
    }
    let a_len = a.len();
    for &k in &b.keys {
        match k {
            SeriesKey::Storage { .. } => keys.push(k),
            SeriesKey::Derived(idx) => keys.push(SeriesKey::Derived(arena.push(b.arena.get(idx)))),
        }
    }
    let mut offsets = Vec::with_capacity(total + 1);
    offsets.push(0u32);
    let total_pts = a.values.total_points() + b.values.total_points();
    let mut step_idx = Vec::with_capacity(total_pts);
    let mut vals = Vec::with_capacity(total_pts);
    for si in 0..a.len() {
        a.values.for_each_present(si, |s, v| {
            step_idx.push(s);
            vals.push(v);
        });
        offsets.push(step_idx.len() as u32);
    }
    for si in 0..b.len() {
        b.values.for_each_present(si, |s, v| {
            step_idx.push(s);
            vals.push(v);
        });
        offsets.push(step_idx.len() as u32);
    }
    let mut hists = a.histograms.take().unwrap_or_default();
    if let Some(bh) = b.histograms {
        for (si, pts) in bh {
            hists.push((a_len + si, pts));
        }
    }
    SeriesBatch {
        grid,
        keys,
        arena,
        values: BatchValues::Sparse {
            offsets,
            step_idx,
            vals,
        },
        histograms: (!hists.is_empty()).then_some(hists),
        keys_guaranteed_unique: false,
        all_safe_finite: a.all_safe_finite && b.all_safe_finite,
    }
}

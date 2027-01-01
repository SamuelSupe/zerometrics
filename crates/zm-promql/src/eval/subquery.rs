//! Unified-grid & chunked `Subquery` physical operator over `SeriesBatch` (zero scalar fallback).
use super::{
    EvalError, Evaluator, align_subquery_start,
    batch::{EvalBatchOut, KeyInterner, RowAcc, SeriesBatch, check_sample_limit, hist_map_of},
    pointwise::{batch_step_presence, build_absent_batch},
    scan::unwrap_const_scalar,
    unwrap_parens,
};
use crate::{
    ast::{Expr, SubqueryExpr},
    functions::{BorrowedRangeScratch, SeriesWindowOut, eval_series_window_slice},
    histogram::CounterResetHint,
    options::DEFAULT_SUBQUERY_STEP_MS,
    value::{
        CatalogView, FPoint, HPoint, HistOverlay, KeyArena, ScalarSource, SeriesKey, StepGrid,
        WindowMorselReq, WindowOp, canonical_drop_name, canonical_label,
    },
};
use hashbrown::HashMap;
use rayon::prelude::*;

const MAX_UNIFIED_SUBQUERY_STEPS: usize = 11_001;

fn reset_subquery_hist_hints(b: &mut SeriesBatch) {
    if let Some(hists) = &mut b.histograms {
        for (_, hp) in hists.iter_mut().flat_map(|(_, pts)| pts) {
            if matches!(
                hp.hist.counter_reset_hint,
                CounterResetHint::NotCounterReset | CounterResetHint::CounterReset
            ) {
                hp.hist.counter_reset_hint = CounterResetHint::Unknown;
            }
        }
    }
}

fn step_count_u128(start: i64, end: i64, step: i64) -> u128 {
    if start > end || step <= 0 {
        0
    } else {
        ((i128::from(end) - i128::from(start)) as u128) / (step as u128) + 1
    }
}

struct ChunkMerger {
    interner: KeyInterner,
    rows: Vec<Vec<(u32, f64)>>,
    hists: HashMap<usize, Vec<(u32, HPoint)>>,
    accum_samples: usize,
}
impl ChunkMerger {
    fn new(base: usize) -> Self {
        Self {
            interner: KeyInterner::with_capacity(64, 4096),
            rows: Vec::new(),
            hists: HashMap::new(),
            accum_samples: base,
        }
    }
    fn absorb(&mut self, batch: &SeriesBatch, base_step: u32, catalog: Option<&dyn CatalogView>) {
        let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);
        let hm = hist_map_of(&batch.histograms);
        for (si, &kidx) in key_map.iter().enumerate().take(batch.len()) {
            let (osi, is_new) = self.interner.intern(resolved.get(kidx));
            if is_new {
                self.rows.push(Vec::new());
            }
            batch.values.for_each_present(si, |s, v| {
                self.rows[osi].push((base_step + s, v));
                self.accum_samples = self.accum_samples.saturating_add(1);
            });
            if let Some(&hi) = hm.get(&si)
                && let Some(ov) = &batch.histograms
            {
                let entry = self.hists.entry(osi).or_default();
                for &(s, ref hp) in &ov[hi].1 {
                    self.accum_samples = self.accum_samples.saturating_add(hp.hist.sample_size());
                    entry.push((base_step + s, hp.clone()));
                }
            }
        }
    }
    fn finish(self, grid: StepGrid) -> SeriesBatch {
        let keys = (0..self.rows.len())
            .map(|i| SeriesKey::Derived(i as u32))
            .collect();
        let mut hists: HistOverlay = self.hists.into_iter().collect();
        hists.sort_unstable_by_key(|(si, _)| *si);
        SeriesBatch::from_rows(grid, keys, self.interner.arena, &self.rows, hists, true)
    }
}

struct SqSpec<'a> {
    sq: &'a SubqueryExpr,
    args: &'a [Expr],
    sq_idx: usize,
    op: WindowOp,
    is_absent: bool,
    param_pos: usize,
    sq_step: i64,
}

impl<'a> Evaluator<'a> {
    fn absorb_into_merger(
        &mut self,
        merger: &mut ChunkMerger,
        batch: &SeriesBatch,
        base_step: u32,
    ) -> Result<(), EvalError> {
        merger.absorb(batch, base_step, self.db.catalog_view());
        self.counts.peak_samples = self.counts.peak_samples.max(merger.accum_samples);
        check_sample_limit(self.counts.peak_samples)?;
        self.counts.samples_used = merger.accum_samples;
        Ok(())
    }

    fn eval_subquery_inner_range(
        &mut self,
        sq: &SubqueryExpr,
        sq_start: i64,
        eval_end: i64,
        sq_step: i64,
    ) -> Result<SeriesBatch, EvalError> {
        let total = step_count_u128(sq_start, eval_end, sq_step);
        if total == 0 {
            return Ok(SeriesBatch::empty(StepGrid::instant(sq_start)));
        }
        let eval_chunk =
            |this: &mut Self, c_start: i64, len: usize| -> Result<SeriesBatch, EvalError> {
                let c_end = (i128::from(c_start)
                    + i128::from((len - 1) as u64) * i128::from(sq_step))
                    as i64;
                let g = StepGrid {
                    start_ms: c_start,
                    end_ms: c_end,
                    step_ms: sq_step,
                    count: len,
                };
                let EvalBatchOut::Batch(mut b) = this.eval_expr_batch(&sq.expr, g)? else {
                    return Err(EvalError::Execution("expected vector in subquery".into()));
                };
                reset_subquery_hist_hints(&mut b);
                Ok(b)
            };
        if total <= MAX_UNIFIED_SUBQUERY_STEPS as u128 {
            return eval_chunk(self, sq_start, total as usize);
        }
        let full_last = (i128::from(sq_start) + (total - 1) as i128 * i128::from(sq_step))
            .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let full_grid = StepGrid {
            start_ms: sq_start,
            end_ms: full_last,
            step_ms: sq_step,
            count: usize::try_from(total).unwrap_or(usize::MAX),
        };
        let mut merger = ChunkMerger::new(self.counts.samples_used);
        let mut cs = 0u128;
        while cs < total {
            self.check()?;
            let len = (total - cs).min(MAX_UNIFIED_SUBQUERY_STEPS as u128) as usize;
            let c_start = (i128::from(sq_start) + cs as i128 * i128::from(sq_step)) as i64;
            let cb = eval_chunk(self, c_start, len)?;
            self.absorb_into_merger(&mut merger, &cb, cs as u32)?;
            cs += len as u128;
        }
        Ok(merger.finish(full_grid))
    }

    pub(super) fn eval_batch_subquery_call(
        &mut self,
        func: &str,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<EvalBatchOut, EvalError> {
        let sq_idx = args
            .iter()
            .position(|a| matches!(unwrap_parens(a), Expr::Subquery(_)))
            .ok_or_else(|| EvalError::Execution(format!("expected subquery in {func}()")))?;
        let scalar_idx = (0..args.len()).find(|&i| i != sq_idx);
        let Expr::Subquery(sq) = unwrap_parens(&args[sq_idx]) else {
            unreachable!()
        };
        let is_absent = func == "absent_over_time";
        let scalar_out = scalar_idx
            .map(|si| self.eval_expr_batch(&args[si], grid))
            .transpose()?;
        let scalar_src = scalar_out
            .as_ref()
            .map(|o| {
                o.as_scalar_source()
                    .ok_or_else(|| EvalError::Execution(format!("expected scalar in {func}()")))
            })
            .transpose()?;
        let const_val =
            scalar_idx
                .and_then(|si| unwrap_const_scalar(&args[si]))
                .or(match scalar_src {
                    Some(ScalarSource::Const(v)) => Some(v),
                    _ => None,
                });
        let op = if is_absent {
            WindowOp::PresentOverTime
        } else {
            WindowOp::from_matrix_func(func, const_val).ok_or_else(|| {
                EvalError::Execution(format!("unsupported subquery function {func}"))
            })?
        };
        let spec = SqSpec {
            sq,
            args,
            sq_idx,
            op,
            is_absent,
            param_pos: scalar_idx.map_or(args[sq_idx].pos(), |si| args[si].pos()),
            sq_step: if sq.step_ms > 0 {
                sq.step_ms
            } else {
                DEFAULT_SUBQUERY_STEP_MS
            },
        };
        let raw_pinned = self.resolve_at_opt(sq.timestamp_ms, sq.start_or_end);
        let pinned_end = raw_pinned.map(|t| t.saturating_sub(sq.offset_ms));
        let first_end = pinned_end.unwrap_or_else(|| grid.start_ms.saturating_sub(sq.offset_ms));
        let last_end = pinned_end.unwrap_or_else(|| grid.end_ms.saturating_sub(sq.offset_ms));
        let global_start =
            align_subquery_start(first_end.saturating_sub(sq.range_ms), spec.sq_step);
        let total = global_start.map_or(0, |gs| step_count_u128(gs, last_end, spec.sq_step));
        let disjoint =
            (grid.count as u128).saturating_mul(((sq.range_ms / spec.sq_step).max(0) as u128) + 2);
        let sparse_outer = grid.count > 1
            && pinned_end.is_none()
            && (total > MAX_UNIFIED_SUBQUERY_STEPS as u128
                || (total > 2_048 && total > disjoint.saturating_mul(8)));
        if sparse_outer {
            let mut merger = ChunkMerger::new(self.counts.samples_used);
            for step in 0..grid.count {
                self.check()?;
                let ts = grid.ts(step);
                let eval_end = ts.saturating_sub(sq.offset_ms);
                let win_start =
                    align_subquery_start(eval_end.saturating_sub(sq.range_ms), spec.sq_step);
                let inner_b = match win_start {
                    Some(ws) if ws <= eval_end => {
                        self.eval_subquery_inner_range(sq, ws, eval_end, spec.sq_step)?
                    }
                    _ => SeriesBatch::empty(StepGrid::instant(eval_end)),
                };
                let sc = scalar_src.map(|sc| ScalarSource::Const(sc.at(step)));
                let EvalBatchOut::Batch(sb) = self.eval_subquery_over_inner(
                    &spec,
                    sc,
                    (StepGrid::instant(ts), None, win_start, eval_end),
                    inner_b,
                )?
                else {
                    unreachable!()
                };
                self.absorb_into_merger(&mut merger, &sb, step as u32)?;
            }
            return Ok(EvalBatchOut::Batch(merger.finish(grid)));
        }
        let inner_batch = match global_start {
            Some(gs) if gs <= last_end => {
                self.eval_subquery_inner_range(sq, gs, last_end, spec.sq_step)?
            }
            _ => SeriesBatch::empty(StepGrid::instant(first_end)),
        };
        self.eval_subquery_over_inner(
            &spec,
            scalar_src,
            (grid, raw_pinned, global_start, last_end),
            inner_batch,
        )
    }

    fn eval_subquery_over_inner(
        &mut self,
        spec: &SqSpec<'_>,
        scalar_src: Option<ScalarSource<'_>>,
        (grid, raw_pinned, global_start, last_end): (StepGrid, Option<i64>, Option<i64>, i64),
        inner_batch: SeriesBatch,
    ) -> Result<EvalBatchOut, EvalError> {
        let sq = spec.sq;
        if spec.is_absent {
            let has_pt = batch_step_presence(&inner_batch);
            let mut prefix = vec![0usize; inner_batch.grid.count + 1];
            for (i, &h) in has_pt.iter().enumerate() {
                prefix[i + 1] = prefix[i] + usize::from(h);
            }
            let present_any: Vec<bool> = (0..grid.count)
                .map(|step| {
                    let eval_end = raw_pinned
                        .unwrap_or_else(|| grid.ts(step))
                        .saturating_sub(sq.offset_ms);
                    let win_start =
                        align_subquery_start(eval_end.saturating_sub(sq.range_ms), spec.sq_step);
                    match (global_start, win_start) {
                        (Some(gs), Some(ws)) if gs <= last_end && ws <= eval_end => {
                            let st = i128::from(spec.sq_step);
                            let lo = ((i128::from(ws) - i128::from(gs)) / st).max(0) as usize;
                            let hi = (((i128::from(eval_end) - i128::from(gs)) / st) + 1)
                                .clamp(0, inner_batch.grid.count as i128)
                                as usize;
                            lo < hi && prefix[hi] > prefix[lo]
                        }
                        _ => false,
                    }
                })
                .collect();
            return Ok(EvalBatchOut::Batch(build_absent_batch(
                grid,
                &present_any,
                spec.args.first(),
            )));
        }
        if inner_batch.is_empty() {
            return Ok(EvalBatchOut::Batch(SeriesBatch::empty(grid)));
        }

        let catalog = self.db.catalog_view();
        let (resolved, key_map) = inner_batch.resolve_all_canonical_keys(catalog);
        let (hm, inner_grid, drop_name) = (
            hist_map_of(&inner_batch.histograms),
            inner_batch.grid,
            !spec.op.keeps_name(),
        );
        let op = match (spec.op, scalar_src) {
            (WindowOp::PredictLinear(_), Some(ScalarSource::Const(v))) => {
                WindowOp::PredictLinear(v)
            }
            (WindowOp::QuantileOverTime(_), Some(ScalarSource::Const(v))) => {
                WindowOp::QuantileOverTime(v)
            }
            (base, _) => base,
        };
        let req = WindowMorselReq {
            grid,
            op,
            window_ms: sq.range_ms,
            offset_ms: sq.offset_ms,
            lookback_ms: self.lookback_ms,
            pinned_ts: raw_pinned,
            anchored: false,
            smoothed: false,
            use_start_timestamps: self.use_start_timestamps,
            stats_hint_mode: false,
            collect_stats: false,
            arg_pos: if spec.op.is_counter_rate() {
                0
            } else {
                spec.args[spec.sq_idx].pos()
            },
            param_pos: spec.param_pos,
            step_params: match scalar_src {
                Some(ScalarSource::Steps(s)) => Some(s.to_vec()),
                _ => None,
            },
        };

        let eval_series = |si: usize| -> (usize, SeriesWindowOut) {
            let metric_name = canonical_label(resolved.get(key_map[si]), "__name__");
            let mut fpts = Vec::with_capacity(inner_grid.count.min(256));
            inner_batch.values.for_each_present(si, |s, v| {
                fpts.push(FPoint {
                    ts: inner_grid.ts(s as usize),
                    val: v,
                    st: 0,
                })
            });
            let hpts: Vec<HPoint> = hm
                .get(&si)
                .and_then(|&hi| inner_batch.histograms.as_ref().map(|ov| &ov[hi].1))
                .map(|sl| {
                    sl.iter()
                        .map(|&(s, ref hp)| HPoint {
                            ts: inner_grid.ts(s as usize),
                            ..hp.clone()
                        })
                        .collect()
                })
                .unwrap_or_default();
            let mut scratch = BorrowedRangeScratch::default();
            let mut out = SeriesWindowOut::with_capacity(grid.count);
            let _ = eval_series_window_slice(
                &fpts,
                &hpts,
                &req,
                &mut || metric_name.to_owned(),
                &mut scratch,
                &mut out,
                &mut || Ok(()),
            );
            (si, out)
        };

        let results: Vec<_> = if inner_batch.len() >= 16 && inner_batch.len() * grid.count >= 2_048
        {
            (0..inner_batch.len())
                .into_par_iter()
                .map(eval_series)
                .collect()
        } else {
            (0..inner_batch.len()).map(eval_series).collect()
        };
        let mut arena = KeyArena::with_capacity(inner_batch.len(), resolved.byte_len());
        let mut acc = RowAcc::with_cap(inner_batch.len());
        let mut kbuf = Vec::with_capacity(128);
        for (si, out) in results {
            self.annos.merge(out.annos);
            if !out.f_out.is_empty() || !out.h_out.is_empty() {
                let kb = resolved.get(key_map[si]);
                kbuf.clear();
                if drop_name {
                    canonical_drop_name(kb, &mut kbuf);
                } else {
                    kbuf.extend_from_slice(kb);
                }
                acc.push(SeriesKey::Derived(arena.push(&kbuf)), out.f_out, out.h_out);
            }
        }
        let mut out = acc.finish(grid, arena, false);
        out.merge_same_key(catalog)?;
        Ok(EvalBatchOut::Batch(out))
    }

    pub(super) fn eval_standalone_subquery_batch(
        &mut self,
        sq: &SubqueryExpr,
        ts: i64,
    ) -> Result<SeriesBatch, EvalError> {
        let eval_end = self
            .resolve_at(sq.timestamp_ms, sq.start_or_end, ts)
            .saturating_sub(sq.offset_ms);
        let sq_step = if sq.step_ms > 0 {
            sq.step_ms
        } else {
            DEFAULT_SUBQUERY_STEP_MS
        };
        let Some(sq_start) = align_subquery_start(eval_end.saturating_sub(sq.range_ms), sq_step)
        else {
            return Ok(SeriesBatch::empty(StepGrid::instant(eval_end)));
        };
        self.eval_subquery_inner_range(sq, sq_start, eval_end, sq_step)
    }
}

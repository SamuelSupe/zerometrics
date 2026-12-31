//! Unified general-purpose pointwise vector operators over `SeriesBatch`
//! (all 27 float math/trig/clamp/round functions, unary `-`, `sort`/`sort_desc`,
//! `absent`, `histogram_count/sum/avg/stddev/stdvar`, `vector`, `scalar`, `time`, `pi`, calendar).
//! Replaces isolated `clamp`/`abs` AST branches with one uniform operator.
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit},
};
use crate::{
    ast::{Expr, UnaryOp},
    format::compare_canonical_keys,
    functions::{absent_labels, calendar_field_from_unix_secs, go_max, go_min},
    histogram::FloatHistogram,
    value::{BatchValues, KeyArena, SeriesKey, StepGrid, canonical_from_labels},
};
use rayon::prelude::*;

impl<'a> Evaluator<'a> {
    pub(super) fn eval_batch_unary(
        &mut self,
        op: UnaryOp,
        inner: &Expr,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let Some(child) = self.eval_expr_batch(inner, grid)? else {
            return Ok(None);
        };
        if op == UnaryOp::Add {
            return Ok(Some(child));
        }
        match child {
            EvalBatchOut::ConstScalar(s) => Ok(Some(EvalBatchOut::ConstScalar(-s))),
            EvalBatchOut::StepScalar(mut v) => {
                for x in &mut v {
                    *x = -*x;
                }
                Ok(Some(EvalBatchOut::StepScalar(v)))
            }
            EvalBatchOut::Batch(mut batch) => {
                match &mut batch.values {
                    BatchValues::Dense { vals, .. } | BatchValues::Sparse { vals, .. } => {
                        if vals.len() >= 16_384 {
                            vals.par_iter_mut().for_each(|v| *v = -*v);
                        } else {
                            for v in vals {
                                *v = -*v;
                            }
                        }
                    }
                }
                if let Some(hists) = &mut batch.histograms {
                    for (_, pts) in hists {
                        for (_, hp) in pts {
                            hp.hist.mul(-1.0);
                        }
                    }
                }
                let catalog = self.db.catalog_view();
                batch.drop_names_in_place(catalog);
                batch.merge_same_key(catalog)?;
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
        }
    }

    pub(super) fn eval_batch_pointwise_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        match func {
            "pi" if args.is_empty() => Ok(Some(EvalBatchOut::ConstScalar(std::f64::consts::PI))),
            "time" if args.is_empty() => {
                if grid.count == 1 {
                    Ok(Some(EvalBatchOut::ConstScalar(
                        (grid.start_ms as f64) / 1000.0,
                    )))
                } else {
                    let vals = (0..grid.count)
                        .map(|i| (grid.ts(i) as f64) / 1000.0)
                        .collect();
                    Ok(Some(EvalBatchOut::StepScalar(vals)))
                }
            }
            "vector" if args.len() == 1 => {
                let Some(arg) = self.eval_expr_batch(&args[0], grid)? else {
                    return Ok(None);
                };
                let vals = match arg {
                    EvalBatchOut::ConstScalar(s) => vec![s; grid.count],
                    EvalBatchOut::StepScalar(v) => v,
                    EvalBatchOut::Batch(_) => return Ok(None),
                };
                let all_safe = vals.iter().all(|v| v.is_finite() && v.abs() < 1e290);
                let mut arena = KeyArena::with_capacity(1, 0);
                let kidx = arena.push(&[]);
                Ok(Some(EvalBatchOut::Batch(SeriesBatch {
                    grid,
                    keys: vec![SeriesKey::Derived(kidx)],
                    arena,
                    values: BatchValues::Dense {
                        vals,
                        present: Vec::new(),
                        steps: grid.count,
                    },
                    histograms: None,
                    keys_guaranteed_unique: true,
                    all_safe_finite: all_safe,
                })))
            }
            "scalar" if args.len() == 1 => {
                let Some(EvalBatchOut::Batch(batch)) = self.eval_expr_batch(&args[0], grid)? else {
                    return Ok(None);
                };
                let mut out = vec![f64::NAN; grid.count];
                let mut counts = vec![0u32; grid.count];
                for si in 0..batch.len() {
                    batch.values.for_each_present(si, |sidx, v| {
                        let s = sidx as usize;
                        counts[s] += 1;
                        if counts[s] == 1 {
                            out[s] = v;
                        } else {
                            out[s] = f64::NAN;
                        }
                    });
                }
                if grid.count == 1 {
                    Ok(Some(EvalBatchOut::ConstScalar(out[0])))
                } else {
                    Ok(Some(EvalBatchOut::StepScalar(out)))
                }
            }
            "absent" if args.len() == 1 => {
                let Some(EvalBatchOut::Batch(batch)) = self.eval_expr_batch(&args[0], grid)? else {
                    return Ok(None);
                };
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
                    return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
                }
                let lbls = absent_labels(args.first());
                let mut kbuf = Vec::new();
                canonical_from_labels(&lbls, &mut kbuf);
                let mut arena = KeyArena::with_capacity(1, kbuf.len());
                let kidx = arena.push(&kbuf);
                let offsets = vec![0u32, step_idx.len() as u32];
                Ok(Some(EvalBatchOut::Batch(SeriesBatch {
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
                })))
            }
            "sort" | "sort_desc" if args.len() == 1 => {
                let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                if grid.is_range() {
                    self.annos.warn_at(
                        "PromQL warning: sort is ineffective for range queries since results are always ordered by labels",
                        pos,
                    );
                }
                // `sort`/`sort_desc` filter out histograms (matching Prometheus `filterFloats`).
                batch.histograms = None;
                let catalog = self.db.catalog_view();
                if !grid.is_range() && batch.len() > 1 {
                    let desc = func == "sort_desc";
                    let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);
                    let mut active: Vec<(usize, f64)> = Vec::with_capacity(batch.len());
                    for si in 0..batch.len() {
                        if let Some(v) = batch.values.value_at(si, 0) {
                            active.push((si, v));
                        }
                    }
                    active.sort_by(|&(ai, va), &(bi, vb)| match (va.is_nan(), vb.is_nan()) {
                        (true, true) => compare_canonical_keys(
                            resolved.get(key_map[ai]),
                            resolved.get(key_map[bi]),
                        ),
                        (true, false) => std::cmp::Ordering::Greater,
                        (false, true) => std::cmp::Ordering::Less,
                        (false, false) => {
                            let ord = if desc {
                                vb.total_cmp(&va)
                            } else {
                                va.total_cmp(&vb)
                            };
                            ord.then_with(|| {
                                compare_canonical_keys(
                                    resolved.get(key_map[ai]),
                                    resolved.get(key_map[bi]),
                                )
                            })
                        }
                    });
                    let mut new_keys = Vec::with_capacity(active.len());
                    let mut new_vals = Vec::with_capacity(active.len());
                    for (si, v) in active {
                        new_keys.push(batch.keys[si]);
                        new_vals.push(v);
                    }
                    batch.keys = new_keys;
                    batch.values = BatchValues::Dense {
                        vals: new_vals,
                        present: Vec::new(),
                        steps: 1,
                    };
                }
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
            "histogram_count" | "histogram_sum" | "histogram_avg" | "histogram_stddev"
            | "histogram_stdvar"
                if args.len() == 1 =>
            {
                let prev_stats_hint = self.stats_hint_mode;
                if matches!(func, "histogram_count" | "histogram_sum" | "histogram_avg")
                    && super::is_stats_hint_eligible(&args[0])
                {
                    self.stats_hint_mode = true;
                }
                let child = self.eval_expr_batch(&args[0], grid);
                self.stats_hint_mode = prev_stats_hint;
                let Some(EvalBatchOut::Batch(batch)) = child? else {
                    return Ok(None);
                };
                let Some(hists) = batch.histograms else {
                    return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
                };
                let f: fn(&FloatHistogram) -> f64 = match func {
                    "histogram_count" => |h| h.count,
                    "histogram_sum" => |h| h.sum,
                    "histogram_avg" => FloatHistogram::avg,
                    "histogram_stddev" => FloatHistogram::stddev,
                    "histogram_stdvar" => FloatHistogram::stdvar,
                    _ => unreachable!(),
                };
                let mut keys = Vec::with_capacity(hists.len());
                let mut offsets = Vec::with_capacity(hists.len() + 1);
                offsets.push(0u32);
                let mut step_idx = Vec::new();
                let mut vals = Vec::new();
                let mut all_safe = true;
                for (si, pts) in hists {
                    if pts.is_empty() {
                        continue;
                    }
                    keys.push(batch.keys[si]);
                    for (sidx, hp) in pts {
                        let v = f(&hp.hist);
                        if !v.is_finite() || v.abs() >= 1e290 {
                            all_safe = false;
                        }
                        step_idx.push(sidx);
                        vals.push(v);
                    }
                    offsets.push(step_idx.len() as u32);
                }
                let mut out = SeriesBatch {
                    grid,
                    keys,
                    arena: batch.arena,
                    values: BatchValues::Sparse {
                        offsets,
                        step_idx,
                        vals,
                    },
                    histograms: None,
                    keys_guaranteed_unique: false,
                    all_safe_finite: all_safe,
                };
                let catalog = self.db.catalog_view();
                out.drop_names_in_place(catalog);
                out.merge_same_key(catalog)?;
                Ok(Some(EvalBatchOut::Batch(out)))
            }
            "day_of_month" | "day_of_week" | "day_of_year" | "days_in_month" | "hour"
            | "minute" | "month" | "year"
                if args.len() <= 1 =>
            {
                if args.is_empty() {
                    let vals: Vec<f64> = (0..grid.count)
                        .map(|i| calendar_field_from_unix_secs(func, grid.ts(i).div_euclid(1000)))
                        .collect();
                    let mut arena = KeyArena::with_capacity(1, 0);
                    let kidx = arena.push(&[]);
                    return Ok(Some(EvalBatchOut::Batch(SeriesBatch {
                        grid,
                        keys: vec![SeriesKey::Derived(kidx)],
                        arena,
                        values: BatchValues::Dense {
                            vals,
                            present: Vec::new(),
                            steps: grid.count,
                        },
                        histograms: None,
                        keys_guaranteed_unique: true,
                        all_safe_finite: true,
                    })));
                }
                let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                batch.histograms = None;
                apply_unary_float_in_place(&mut batch, |v| {
                    calendar_field_from_unix_secs(func, v.floor() as i64)
                });
                let catalog = self.db.catalog_view();
                batch.drop_names_in_place(catalog);
                batch.merge_same_key(catalog)?;
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
            "abs" | "ceil" | "floor" | "exp" | "ln" | "log2" | "log10" | "sqrt" | "sgn" | "deg"
            | "rad" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh"
            | "tanh" | "asinh" | "acosh" | "atanh"
                if args.len() == 1 =>
            {
                let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                batch.histograms = None;
                let f: fn(f64) -> f64 = match func {
                    "abs" => f64::abs,
                    "ceil" => f64::ceil,
                    "floor" => f64::floor,
                    "exp" => f64::exp,
                    "ln" => f64::ln,
                    "log2" => f64::log2,
                    "log10" => f64::log10,
                    "sqrt" => f64::sqrt,
                    "sgn" => |v| {
                        if v < 0.0 {
                            -1.0
                        } else if v > 0.0 {
                            1.0
                        } else {
                            v
                        }
                    },
                    "deg" => |v| v * (180.0 / std::f64::consts::PI),
                    "rad" => |v| v * (std::f64::consts::PI / 180.0),
                    "sin" => f64::sin,
                    "cos" => f64::cos,
                    "tan" => f64::tan,
                    "asin" => f64::asin,
                    "acos" => f64::acos,
                    "atan" => f64::atan,
                    "sinh" => f64::sinh,
                    "cosh" => f64::cosh,
                    "tanh" => f64::tanh,
                    "asinh" => f64::asinh,
                    "acosh" => f64::acosh,
                    "atanh" => f64::atanh,
                    _ => unreachable!(),
                };
                apply_unary_float_in_place(&mut batch, f);
                let catalog = self.db.catalog_view();
                batch.drop_names_in_place(catalog);
                batch.merge_same_key(catalog)?;
                let out_pts = batch.sample_count();
                self.peak_samples = self
                    .peak_samples
                    .max(self.samples_used.saturating_add(out_pts));
                check_sample_limit(self.peak_samples)?;
                self.samples_used = out_pts;
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
            "round" if args.len() == 1 || args.len() == 2 => {
                let to_nearest = if args.len() == 2 {
                    match self.eval_expr_batch(&args[1], grid)? {
                        Some(EvalBatchOut::ConstScalar(s)) => s,
                        _ => return Ok(None),
                    }
                } else {
                    1.0
                };
                let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                batch.histograms = None;
                let inv = 1.0 / to_nearest;
                apply_unary_float_in_place(&mut batch, |x| (x * inv + 0.5).floor() / inv);
                let catalog = self.db.catalog_view();
                batch.drop_names_in_place(catalog);
                batch.merge_same_key(catalog)?;
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
            "clamp" | "clamp_min" | "clamp_max" => {
                let (min_v, max_v) = match func {
                    "clamp" if args.len() == 3 => {
                        let Some(EvalBatchOut::ConstScalar(lo)) =
                            self.eval_expr_batch(&args[1], grid)?
                        else {
                            return Ok(None);
                        };
                        let Some(EvalBatchOut::ConstScalar(hi)) =
                            self.eval_expr_batch(&args[2], grid)?
                        else {
                            return Ok(None);
                        };
                        (lo, hi)
                    }
                    "clamp_min" if args.len() == 2 => {
                        let Some(EvalBatchOut::ConstScalar(lo)) =
                            self.eval_expr_batch(&args[1], grid)?
                        else {
                            return Ok(None);
                        };
                        (lo, f64::INFINITY)
                    }
                    "clamp_max" if args.len() == 2 => {
                        let Some(EvalBatchOut::ConstScalar(hi)) =
                            self.eval_expr_batch(&args[1], grid)?
                        else {
                            return Ok(None);
                        };
                        (f64::NEG_INFINITY, hi)
                    }
                    _ => return Ok(None),
                };
                let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                if func == "clamp" && max_v < min_v {
                    return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
                }
                batch.histograms = None;
                apply_unary_float_in_place(&mut batch, |x| go_max(min_v, go_min(max_v, x)));
                let catalog = self.db.catalog_view();
                batch.drop_names_in_place(catalog);
                batch.merge_same_key(catalog)?;
                Ok(Some(EvalBatchOut::Batch(batch)))
            }
            _ => Ok(None),
        }
    }
}

fn apply_unary_float_in_place(batch: &mut SeriesBatch, f: impl Fn(f64) -> f64 + Sync) {
    match &mut batch.values {
        BatchValues::Dense {
            vals,
            present,
            steps,
        } => {
            if present.is_empty() {
                if vals.len() >= 16_384 {
                    vals.par_iter_mut().for_each(|v| *v = f(*v));
                } else {
                    for v in vals.iter_mut() {
                        *v = f(*v);
                    }
                }
            } else {
                let s_count = *steps;
                let n = vals.len().checked_div(s_count).unwrap_or(0);
                for si in 0..n {
                    let base = si * s_count;
                    for s in 0..s_count {
                        let idx = base + s;
                        if (present[idx >> 6] >> (idx & 63)) & 1 != 0 {
                            vals[idx] = f(vals[idx]);
                        }
                    }
                }
            }
        }
        BatchValues::Sparse { vals, .. } => {
            if vals.len() >= 16_384 {
                vals.par_iter_mut().for_each(|v| *v = f(*v));
            } else {
                for v in vals.iter_mut() {
                    *v = f(*v);
                }
            }
        }
    }
    batch.all_safe_finite = false;
}

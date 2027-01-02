//! Unified pointwise vector & label-transform (`label_replace`/`label_join`) operators over `SeriesBatch`.
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, RowAcc, SeriesBatch, hist_map_of},
    unwrap_parens,
};
use crate::{
    ast::{Expr, UnaryOp},
    format::compare_canonical_keys,
    functions::{
        absent_labels, calendar_field_from_unix_secs, expand_go_replacement, go_min_max,
        is_valid_utf8_label_name, raw_string_bytes,
    },
    histogram::FloatHistogram,
    matcher::normalize_re2_pattern,
    value::{
        BatchValues, CatalogView, KeyArena, ScalarSource, SeriesKey, StepGrid,
        canonical_from_labels, canonical_label, canonical_set_label, cmp_prom_float,
    },
};
use hashbrown::HashMap;
use rayon::prelude::*;
use regex::Regex;

fn lookup_unary_math(func: &str) -> Option<fn(f64) -> f64> {
    Some(match func {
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
        _ => return None,
    })
}

pub(super) fn single_empty_series(grid: StepGrid, vals: Vec<f64>, safe: bool) -> SeriesBatch {
    let mut arena = KeyArena::with_capacity(1, 0);
    SeriesBatch {
        grid,
        keys: vec![SeriesKey::Derived(arena.push(&[]))],
        arena,
        values: BatchValues::Dense {
            vals,
            present: Vec::new(),
            steps: grid.count,
        },
        histograms: None,
        keys_guaranteed_unique: true,
        all_safe_finite: safe,
    }
}

pub(super) fn build_absent_batch(
    grid: StepGrid,
    present_any: &[bool],
    arg: Option<&Expr>,
) -> SeriesBatch {
    let step_idx: Vec<u32> = present_any
        .iter()
        .enumerate()
        .filter_map(|(s, &h)| (!h).then_some(s as u32))
        .collect();
    if step_idx.is_empty() {
        return SeriesBatch::empty(grid);
    }
    let mut kbuf = Vec::new();
    canonical_from_labels(&absent_labels(arg), &mut kbuf);
    let mut arena = KeyArena::with_capacity(1, kbuf.len());
    let len = step_idx.len();
    SeriesBatch {
        grid,
        keys: vec![SeriesKey::Derived(arena.push(&kbuf))],
        arena,
        values: BatchValues::Sparse {
            offsets: vec![0, len as u32],
            step_idx,
            vals: vec![1.0; len],
        },
        histograms: None,
        keys_guaranteed_unique: true,
        all_safe_finite: true,
    }
}

pub(super) fn batch_step_presence(batch: &SeriesBatch) -> Vec<bool> {
    let mut present_any = vec![false; batch.grid.count];
    for si in 0..batch.len() {
        batch
            .values
            .for_each_present(si, |s, _| present_any[s as usize] = true);
    }
    if let Some(hists) = &batch.histograms {
        hists
            .iter()
            .flat_map(|(_, pts)| pts)
            .for_each(|&(s, _)| present_any[s as usize] = true);
    }
    present_any
}

fn finish_float_transform(
    mut batch: SeriesBatch,
    catalog: Option<&dyn CatalogView>,
    f: impl Fn(usize, f64) -> f64 + Sync,
) -> Result<(EvalBatchOut, bool), EvalError> {
    batch.drop_histograms();
    batch.values.map_in_place(f);
    batch.all_safe_finite = false;
    batch.drop_names_in_place();
    batch.merge_same_key(catalog)?;
    Ok((EvalBatchOut::Batch(batch), true))
}

fn finish_acc_drop_name(
    acc: RowAcc,
    grid: StepGrid,
    arena: KeyArena,
    unique: bool,
    catalog: Option<&dyn CatalogView>,
) -> Result<(EvalBatchOut, bool), EvalError> {
    let mut out = acc.finish(grid, arena, unique);
    out.drop_names_in_place();
    out.merge_same_key(catalog)?;
    Ok((EvalBatchOut::Batch(out), false))
}

fn const_str(expr: &Expr) -> Result<&str, EvalError> {
    match unwrap_parens(expr) {
        Expr::StringLiteral(s, _, _) => Ok(s.as_str()),
        _ => Err(EvalError::Execution("expected string literal".into())),
    }
}

fn check_label(name: &str, expr: Option<&Expr>, what: &str) -> Result<(), EvalError> {
    if is_valid_utf8_label_name(name, raw_string_bytes(expr)) {
        return Ok(());
    }
    Err(EvalError::Execution(format!("invalid {what}: {name}")))
}

impl<'a> Evaluator<'a> {
    fn eval_vector_arg(
        &mut self,
        expr: &Expr,
        grid: StepGrid,
        func: &str,
    ) -> Result<SeriesBatch, EvalError> {
        match self.eval_expr_batch(expr, grid)? {
            EvalBatchOut::Batch(b) => Ok(b),
            _ => Err(EvalError::Execution(format!("expected vector in {func}()"))),
        }
    }

    pub(super) fn eval_batch_unary(
        &mut self,
        op: UnaryOp,
        inner: &Expr,
        grid: StepGrid,
    ) -> Result<(EvalBatchOut, bool), EvalError> {
        let child = self.eval_expr_batch(inner, grid)?;
        if op == UnaryOp::Add {
            return Ok((child, true));
        }
        match child {
            EvalBatchOut::ConstScalar(s) => Ok((EvalBatchOut::ConstScalar(-s), true)),
            EvalBatchOut::StepScalar(mut v) => {
                v.iter_mut().for_each(|x| *x = -*x);
                Ok((EvalBatchOut::StepScalar(v), true))
            }
            EvalBatchOut::Batch(mut batch) => {
                batch.values.map_in_place(|_, v| -v);
                batch.all_safe_finite = false;
                if let Some(hists) = &mut batch.histograms {
                    hists
                        .iter_mut()
                        .flat_map(|(_, pts)| pts)
                        .for_each(|(_, hp)| hp.hist.mul(-1.0));
                }
                batch.drop_names_in_place();
                batch.merge_same_key(self.db.catalog_view())?;
                Ok((EvalBatchOut::Batch(batch), true))
            }
        }
    }

    pub(super) fn eval_batch_label_transform(
        &mut self,
        func: &str,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<EvalBatchOut, EvalError> {
        let is_replace = match (func, args.len()) {
            ("label_replace", 5) => true,
            ("label_join", n) if n >= 3 => false,
            _ => {
                return Err(EvalError::Execution(format!(
                    "invalid arguments to {func}()"
                )));
            }
        };
        let dst = const_str(&args[1])?;
        let mut batch = self.eval_vector_arg(&args[0], grid, func)?;
        let (mut repl_cfg, mut join_cfg) = (None, None);
        if is_replace {
            let (repl, src, rx) = (
                const_str(&args[2])?,
                const_str(&args[3])?,
                const_str(&args[4])?,
            );
            let re = Regex::new(&normalize_re2_pattern(rx)).map_err(|_| {
                EvalError::Execution(format!(
                    "invalid regular expression in label_replace(): {rx}"
                ))
            })?;
            check_label(
                dst,
                args.get(1),
                "destination label name in label_replace()",
            )?;
            repl_cfg = Some((re, repl, src));
        } else {
            let sep = const_str(&args[2])?;
            let srcs: Vec<&str> = args[3..].iter().map(const_str).collect::<Result<_, _>>()?;
            for (i, s) in srcs.iter().enumerate() {
                check_label(s, args.get(3 + i), "source label name in label_join()")?;
            }
            check_label(dst, args.get(1), "destination label name in label_join()")?;
            join_cfg = Some((sep, srcs));
        }
        if batch.is_empty() {
            return Ok(EvalBatchOut::Batch(batch));
        }
        let catalog = self.db.catalog_view();
        let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);
        let run_chunk = |kslice: &[u32]| -> KeyArena {
            let mut local = KeyArena::with_capacity(kslice.len(), kslice.len() * 64);
            let mut scratch = Vec::with_capacity(128);
            if let Some((re, repl, src)) = &repl_cfg {
                let mut cache = HashMap::<String, Option<String>>::new();
                let (mut use_cache, mut probed, mut hits) = (true, 0usize, 0usize);
                for &kidx in kslice {
                    let orig = resolved.get(kidx);
                    let sv = canonical_label(orig, src);
                    let kb = if use_cache {
                        probed += 1;
                        if let Some(exp) = cache.get(sv) {
                            hits += 1;
                            if let Some(nv) = exp {
                                scratch.clear();
                                canonical_set_label(orig, dst, nv, &mut scratch);
                                scratch.as_slice()
                            } else {
                                orig
                            }
                        } else {
                            let res = re.captures(sv).map(|c| expand_go_replacement(repl, &c));
                            let slice = if let Some(ref nv) = res {
                                scratch.clear();
                                canonical_set_label(orig, dst, nv, &mut scratch);
                                scratch.as_slice()
                            } else {
                                orig
                            };
                            if probed == 256 && hits.saturating_mul(5) < probed {
                                use_cache = false;
                                cache.clear();
                                cache.shrink_to_fit();
                            } else {
                                cache.insert(sv.to_owned(), res);
                            }
                            slice
                        }
                    } else if let Some(c) = re.captures(sv) {
                        let nv = expand_go_replacement(repl, &c);
                        scratch.clear();
                        canonical_set_label(orig, dst, &nv, &mut scratch);
                        scratch.as_slice()
                    } else {
                        orig
                    };
                    local.push(kb);
                }
            } else {
                let (sep, srcs) = join_cfg.as_ref().unwrap();
                let mut joined = String::with_capacity(64);
                for &kidx in kslice {
                    let orig = resolved.get(kidx);
                    joined.clear();
                    for (i, src) in srcs.iter().enumerate() {
                        if i > 0 {
                            joined.push_str(sep);
                        }
                        joined.push_str(canonical_label(orig, src));
                    }
                    scratch.clear();
                    canonical_set_label(orig, dst, &joined, &mut scratch);
                    local.push(&scratch);
                }
            }
            local
        };
        let na = if batch.len() >= 2_048 {
            let chunk_sz = (batch.len() / rayon::current_num_threads().max(1)).clamp(512, 4_096);
            let arenas: Vec<KeyArena> = key_map.par_chunks(chunk_sz).map(run_chunk).collect();
            let total_bytes: usize = arenas.iter().map(KeyArena::byte_len).sum();
            let mut merged = KeyArena::with_capacity(batch.len(), total_bytes);
            for a in &arenas {
                merged.append_arena(a);
            }
            merged
        } else {
            run_chunk(&key_map)
        };
        for (si, k) in batch.keys.iter_mut().enumerate() {
            *k = SeriesKey::Derived(si as u32);
        }
        batch.arena = na;
        batch.keys_guaranteed_unique = false;
        batch.merge_same_key(catalog)?;
        Ok(EvalBatchOut::Batch(batch))
    }

    pub(super) fn eval_batch_pointwise_call(
        &mut self,
        func: &str,
        args: &[Expr],
        pos: usize,
        grid: StepGrid,
    ) -> Result<(EvalBatchOut, bool), EvalError> {
        let catalog = self.db.catalog_view();
        match func {
            "pi" if args.is_empty() => Ok((EvalBatchOut::ConstScalar(std::f64::consts::PI), true)),
            "time" if args.is_empty() => Ok((
                if grid.count == 1 {
                    EvalBatchOut::ConstScalar((grid.start_ms as f64) / 1000.0)
                } else {
                    EvalBatchOut::StepScalar(
                        (0..grid.count)
                            .map(|i| (grid.ts(i) as f64) / 1000.0)
                            .collect(),
                    )
                },
                true,
            )),
            "vector" if args.len() == 1 => {
                let vals = match self.eval_expr_batch(&args[0], grid)? {
                    EvalBatchOut::ConstScalar(s) => vec![s; grid.count],
                    EvalBatchOut::StepScalar(v) => v,
                    EvalBatchOut::Batch(_) => {
                        return Err(EvalError::Execution("expected scalar in vector()".into()));
                    }
                };
                let safe = vals.iter().all(|v| v.is_finite() && v.abs() < 1e290);
                Ok((
                    EvalBatchOut::Batch(single_empty_series(grid, vals, safe)),
                    false,
                ))
            }
            // Prometheus 3.17.0 `funcScalar` (`promql/functions.go:1407-1429`, `functions.test:2434`):
            // counts float samples only (`s.H == nil`), returning the single float if found else NaN.
            "scalar" if args.len() == 1 => {
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                let mut out = vec![f64::NAN; grid.count];
                let mut cnt = vec![0u32; grid.count];
                for si in 0..batch.len() {
                    batch.values.for_each_present(si, |s, v| {
                        let s = s as usize;
                        cnt[s] += 1;
                        out[s] = if cnt[s] == 1 { v } else { f64::NAN };
                    });
                }
                Ok((
                    if grid.count == 1 {
                        EvalBatchOut::ConstScalar(out[0])
                    } else {
                        EvalBatchOut::StepScalar(out)
                    },
                    true,
                ))
            }
            "timestamp" if args.len() == 1 => {
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                let hm = hist_map_of(&batch.histograms);
                let mut acc = RowAcc::with_cap(batch.len());
                for si in 0..batch.len() {
                    let mut row = Vec::new();
                    batch.values.for_each_present(si, |s, _| {
                        row.push((s, (grid.ts(s as usize) as f64) / 1000.0))
                    });
                    if let Some(&hi) = hm.get(&si)
                        && let Some(ov) = &batch.histograms
                    {
                        let had_f = !row.is_empty();
                        row.extend(
                            ov[hi]
                                .1
                                .iter()
                                .map(|&(s, _)| (s, (grid.ts(s as usize) as f64) / 1000.0)),
                        );
                        if had_f {
                            row.sort_unstable_by_key(|&(s, _)| s);
                        }
                    }
                    acc.push_f(batch.keys[si], row);
                }
                finish_acc_drop_name(
                    acc,
                    grid,
                    batch.arena,
                    batch.keys_guaranteed_unique,
                    catalog,
                )
            }
            "absent" if args.len() == 1 => {
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                Ok((
                    EvalBatchOut::Batch(build_absent_batch(
                        grid,
                        &batch_step_presence(&batch),
                        args.first(),
                    )),
                    false,
                ))
            }
            "sort" | "sort_desc" if args.len() == 1 => {
                let mut batch = self.eval_vector_arg(&args[0], grid, func)?;
                if grid.is_range() {
                    self.annos.warn_at("PromQL warning: sort is ineffective for range queries since results are always ordered by labels", pos);
                }
                batch.drop_histograms();
                if !grid.is_range() && batch.len() > 1 {
                    let desc = func == "sort_desc";
                    let (resolved, km) = batch.resolve_all_canonical_keys(catalog);
                    let mut active: Vec<_> = (0..batch.len())
                        .filter_map(|si| batch.values.value_at(si, 0).map(|v| (si, v)))
                        .collect();
                    active.sort_by(|&(a, va), &(b, vb)| {
                        cmp_prom_float(va, vb, desc).then_with(|| {
                            compare_canonical_keys(resolved.get(km[a]), resolved.get(km[b]))
                        })
                    });
                    batch.keys = active.iter().map(|&(si, _)| batch.keys[si]).collect();
                    batch.values = BatchValues::Dense {
                        vals: active.into_iter().map(|(_, v)| v).collect(),
                        present: Vec::new(),
                        steps: 1,
                    };
                }
                Ok((EvalBatchOut::Batch(batch), true))
            }
            "histogram_count" | "histogram_sum" | "histogram_avg" | "histogram_stddev"
            | "histogram_stdvar"
                if args.len() == 1 =>
            {
                let prev = self.stats_hint_mode;
                if matches!(func, "histogram_count" | "histogram_sum" | "histogram_avg")
                    && super::is_stats_hint_eligible(&args[0])
                {
                    self.stats_hint_mode = true;
                }
                let child = self.eval_vector_arg(&args[0], grid, func);
                self.stats_hint_mode = prev;
                let batch = child?;
                let Some(hists) = batch.histograms else {
                    return Ok((EvalBatchOut::Batch(SeriesBatch::empty(grid)), false));
                };
                let f: fn(&FloatHistogram) -> f64 = match func {
                    "histogram_count" => |h| h.count,
                    "histogram_sum" => |h| h.sum,
                    "histogram_avg" => FloatHistogram::avg,
                    "histogram_stddev" => FloatHistogram::stddev,
                    _ => FloatHistogram::stdvar,
                };
                let mut acc = RowAcc::with_cap(hists.len());
                hists.into_iter().for_each(|(si, pts)| {
                    acc.push_f(
                        batch.keys[si],
                        pts.into_iter().map(|(s, hp)| (s, f(&hp.hist))).collect(),
                    )
                });
                finish_acc_drop_name(acc, grid, batch.arena, false, catalog)
            }
            "day_of_month" | "day_of_week" | "day_of_year" | "days_in_month" | "hour"
            | "minute" | "month" | "year"
                if args.len() <= 1 =>
            {
                if args.is_empty() {
                    let vals = (0..grid.count)
                        .map(|i| calendar_field_from_unix_secs(func, grid.ts(i).div_euclid(1000)))
                        .collect();
                    return Ok((
                        EvalBatchOut::Batch(single_empty_series(grid, vals, true)),
                        false,
                    ));
                }
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                finish_float_transform(batch, catalog, |_, v| {
                    calendar_field_from_unix_secs(func, v.floor() as i64)
                })
            }
            "round" if args.len() == 1 || args.len() == 2 => {
                let tn_out = if args.len() == 2 {
                    self.eval_expr_batch(&args[1], grid)?
                } else {
                    EvalBatchOut::ConstScalar(1.0)
                };
                let tn = tn_out
                    .as_scalar_source()
                    .ok_or_else(|| EvalError::Execution("expected scalar in round()".into()))?;
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                finish_float_transform(batch, catalog, |s, x| {
                    let inv = 1.0 / tn.at(s);
                    (x * inv + 0.5).floor() / inv
                })
            }
            "clamp" | "clamp_min" | "clamp_max" => {
                let (min_out, max_out) = match (func, args.len()) {
                    ("clamp", 3) => (
                        self.eval_expr_batch(&args[1], grid)?,
                        self.eval_expr_batch(&args[2], grid)?,
                    ),
                    ("clamp_min", 2) => (
                        self.eval_expr_batch(&args[1], grid)?,
                        EvalBatchOut::ConstScalar(f64::INFINITY),
                    ),
                    ("clamp_max", 2) => (
                        EvalBatchOut::ConstScalar(f64::NEG_INFINITY),
                        self.eval_expr_batch(&args[1], grid)?,
                    ),
                    _ => return Err(EvalError::Execution(format!("invalid args to {func}()"))),
                };
                let err_s = || EvalError::Execution(format!("expected scalar in {func}()"));
                let (min_src, max_src) = (
                    min_out.as_scalar_source().ok_or_else(err_s)?,
                    max_out.as_scalar_source().ok_or_else(err_s)?,
                );
                let mut batch = self.eval_vector_arg(&args[0], grid, func)?;
                if let (ScalarSource::Const(lo), ScalarSource::Const(hi)) = (min_src, max_src) {
                    if func == "clamp" && hi < lo {
                        return Ok((EvalBatchOut::Batch(SeriesBatch::empty(grid)), false));
                    }
                    return finish_float_transform(batch, catalog, |_, x| {
                        go_min_max(lo, go_min_max(hi, x, false), true)
                    });
                }
                batch.drop_histograms();
                let mut acc = RowAcc::with_cap(batch.len());
                for si in 0..batch.len() {
                    let mut row = Vec::new();
                    batch.values.for_each_present(si, |s, x| {
                        let (lo, hi) = (min_src.at(s as usize), max_src.at(s as usize));
                        if !(func == "clamp" && hi < lo) {
                            row.push((s, go_min_max(lo, go_min_max(hi, x, false), true)));
                        }
                    });
                    acc.push_f(batch.keys[si], row);
                }
                finish_acc_drop_name(
                    acc,
                    grid,
                    batch.arena,
                    batch.keys_guaranteed_unique,
                    catalog,
                )
            }
            _ => {
                let Some(f) = lookup_unary_math(func) else {
                    return Err(EvalError::Execution(format!("unknown function {func:?}")));
                };
                if args.len() != 1 {
                    return Err(EvalError::Execution(format!(
                        "invalid argument count for {func}()"
                    )));
                }
                let batch = self.eval_vector_arg(&args[0], grid, func)?;
                finish_float_transform(batch, catalog, |_, x| f(x))
            }
        }
    }
}

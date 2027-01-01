//! Topology-reused `HistogramQuantile` & `HistogramFraction` over `SeriesBatch`.
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, KeyInterner, RowAcc, SeriesBatch, hist_map_of, warn_quantile_source},
};
use crate::{
    ast::Expr,
    histogram::{
        FloatHistogram, QuantileNanInfo, classic_bucket_fraction, classic_bucket_quantile, parse_le,
    },
    value::{
        Annotations, HPoint, ScalarSource, SeriesKey, StepGrid, canonical_drop_name,
        canonical_iter, canonical_label, go_quote_bytes,
    },
};
use hashbrown::HashMap;
use rayon::prelude::*;

enum HistOp<'a> {
    Quantile {
        q: ScalarSource<'a>,
        q_pos: usize,
    },
    Fraction {
        lower: ScalarSource<'a>,
        upper: ScalarSource<'a>,
    },
}

struct ClassicGroup {
    key_idx: u32,
    buckets: Vec<(f64, usize, Vec<u8>)>,
    has_dup_le: bool,
}

fn hist_at<'a>(
    ov: &'a [(usize, Vec<(u32, HPoint)>)],
    hm: &HashMap<usize, usize>,
    si: usize,
    step: u32,
) -> Option<&'a FloatHistogram> {
    let pts = &ov[hm[&si]].1;
    pts.binary_search_by_key(&step, |&(s, _)| s)
        .ok()
        .map(|p| &pts[p].1.hist)
}

type ClassicGroupOut = (u32, Vec<(u32, f64)>, Annotations);

fn eval_classic_group(
    g: &ClassicGroup,
    batch: &SeriesBatch,
    op: &HistOp<'_>,
    grid: StepGrid,
    vec_pos: usize,
    skip: impl Fn(usize) -> bool,
) -> Result<ClassicGroupOut, EvalError> {
    let mut annos = Annotations::default();
    let mut out = Vec::with_capacity(grid.count.min(256));
    let mut buf = Vec::with_capacity(g.buckets.len());
    let mut seen = Vec::<&[u8]>::new();
    for step in 0..grid.count {
        buf.clear();
        if g.has_dup_le {
            seen.clear();
        }
        for (bound, si, le_raw) in &g.buckets {
            if let Some(v) = batch.values.value_at(*si, step) {
                if g.has_dup_le {
                    if seen.contains(&le_raw.as_slice()) {
                        return Err(EvalError::Execution(
                            "vector cannot contain metrics with the same labelset".into(),
                        ));
                    }
                    seen.push(le_raw.as_slice());
                }
                buf.push((*bound, v));
            }
        }
        if buf.is_empty() || skip(step) {
            continue;
        }
        let val = match op {
            HistOp::Quantile { q, .. } => {
                let (v, fix) = classic_bucket_quantile(q.at(step), &mut buf);
                if let Some(f) = fix {
                    annos.add_mono_fix(
                        vec_pos,
                        grid.ts(step),
                        f.min_bucket,
                        f.max_bucket,
                        f.max_diff,
                    );
                }
                v
            }
            HistOp::Fraction { lower, upper } => {
                classic_bucket_fraction(lower.at(step), upper.at(step), &mut buf)
            }
        };
        out.push((step as u32, val));
    }
    Ok((g.key_idx, out, annos))
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_batch_histogram_call(
        &mut self,
        func: &str,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<EvalBatchOut, EvalError> {
        let (p0, p1, vec_idx) = match (func, args.len()) {
            ("histogram_quantile", 2) => (self.eval_expr_batch(&args[0], grid)?, None, 1),
            ("histogram_fraction", 3) => (
                self.eval_expr_batch(&args[0], grid)?,
                Some(self.eval_expr_batch(&args[1], grid)?),
                2,
            ),
            _ => return Err(EvalError::Execution(format!("invalid args to {func}()"))),
        };
        let err_s = || EvalError::Execution(format!("expected scalar in {func}()"));
        let op = match (&p0, &p1) {
            (q_out, None) => HistOp::Quantile {
                q: q_out.as_scalar_source().ok_or_else(err_s)?,
                q_pos: args[0].pos(),
            },
            (lo, Some(hi)) => HistOp::Fraction {
                lower: lo.as_scalar_source().ok_or_else(err_s)?,
                upper: hi.as_scalar_source().ok_or_else(err_s)?,
            },
        };
        let vec_pos = args[vec_idx].pos();
        let EvalBatchOut::Batch(batch) = self.eval_expr_batch(&args[vec_idx], grid)? else {
            return Err(EvalError::Execution(format!("expected vector in {func}()")));
        };
        if let HistOp::Quantile { q, q_pos } = op {
            warn_quantile_source(q, q_pos, &mut self.annos);
        }
        if batch.is_empty() {
            return Ok(EvalBatchOut::Batch(SeriesBatch::empty(grid)));
        }

        let catalog = self.db.catalog_view();
        let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);
        let hm = hist_map_of(&batch.histograms);
        let mut out_int = KeyInterner::with_capacity(batch.len() / 8 + 4, 256);
        let mut by_k = Vec::<(Option<usize>, Option<usize>)>::new();
        let mut c_groups = Vec::<ClassicGroup>::new();
        let mut n_groups = Vec::<(u32, Vec<usize>)>::new();
        let mut kbuf = Vec::with_capacity(128);
        for (si, &kidx) in key_map.iter().enumerate().take(batch.len()) {
            let full = resolved.get(kidx);
            if let Some(&hi) = hm.get(&si)
                && batch
                    .histograms
                    .as_ref()
                    .is_some_and(|ov| !ov[hi].1.is_empty())
            {
                kbuf.clear();
                canonical_drop_name(full, &mut kbuf);
                let (kid, is_new) = out_int.intern(&kbuf);
                if is_new {
                    by_k.push((None, None));
                }
                match by_k[kid].1 {
                    Some(ngi) => n_groups[ngi].1.push(si),
                    None => {
                        by_k[kid].1 = Some(n_groups.len());
                        n_groups.push((kid as u32, vec![si]));
                    }
                }
            }
            if !batch.values.series_has_any(si) {
                continue;
            }
            let le_str = canonical_label(full, "le");
            let bound = match parse_le(le_str) {
                Ok(b) if !b.is_nan() => b,
                _ => {
                    let ql = go_quote_bytes(le_str.as_bytes());
                    self.annos.warn_at(format!("PromQL warning: bucket label \"le\" is missing or has a malformed value of {ql}"), vec_pos);
                    continue;
                }
            };
            kbuf.clear();
            for (k, _, e) in canonical_iter(full) {
                if !matches!(k, b"__name__" | b"__type__" | b"__unit__" | b"le") {
                    kbuf.extend_from_slice(e);
                }
            }
            let (kid, is_new) = out_int.intern(&kbuf);
            if is_new {
                by_k.push((None, None));
            }
            let cgi = *by_k[kid].0.get_or_insert_with(|| {
                let gi = c_groups.len();
                c_groups.push(ClassicGroup {
                    key_idx: kid as u32,
                    buckets: Vec::with_capacity(16),
                    has_dup_le: false,
                });
                gi
            });
            let g = &mut c_groups[cgi];
            g.has_dup_le |= g
                .buckets
                .iter()
                .any(|(_, _, raw)| raw.as_slice() == le_str.as_bytes());
            g.buckets.push((bound, si, le_str.as_bytes().to_vec()));
        }
        c_groups
            .iter_mut()
            .for_each(|g| g.buckets.sort_by(|a, b| a.0.total_cmp(&b.0)));

        let (steps, ov_opt, has_native) =
            (grid.count, batch.histograms.as_ref(), !n_groups.is_empty());
        let mut acc = RowAcc::with_cap(c_groups.len() + n_groups.len());
        if let Some(ov) = ov_opt {
            for &(kidx, ref members) in &n_groups {
                let m_classic = by_k[kidx as usize].0;
                let mut row = Vec::new();
                for step in 0..steps {
                    let mut found = None;
                    for &si in members {
                        if let Some(h) = hist_at(ov, &hm, si, step as u32) {
                            if found.is_some() {
                                return Err(EvalError::Execution(
                                    "vector cannot contain metrics with the same labelset".into(),
                                ));
                            }
                            found = Some(h);
                        }
                    }
                    let Some(h) = found else { continue };
                    if m_classic.is_some_and(|cgi| {
                        c_groups[cgi]
                            .buckets
                            .iter()
                            .any(|&(_, si, _)| batch.values.is_present(si, step))
                    }) {
                        self.annos.warn_at("PromQL warning: vector contains a mix of classic and native histograms", vec_pos);
                        continue;
                    }
                    let val = match op {
                        HistOp::Quantile { q, .. } => {
                            let (v, info) = h.quantile(q.at(step));
                            match info {
                                QuantileNanInfo::NanResult => self.annos.info_at("PromQL info: input to histogram_quantile has NaN observations, result is NaN", vec_pos),
                                QuantileNanInfo::NanSkew => self.annos.info_at("PromQL info: input to histogram_quantile has NaN observations, result is skewed higher", vec_pos),
                                QuantileNanInfo::None => {}
                            }
                            v
                        }
                        HistOp::Fraction { lower, upper } => {
                            let (v, has_nan) = h.fraction(lower.at(step), upper.at(step));
                            if has_nan {
                                self.annos.info_at("PromQL info: input to histogram_fraction has NaN observations, which are excluded from all fractions", vec_pos);
                            }
                            v
                        }
                    };
                    row.push((step as u32, val));
                }
                acc.push_f(SeriesKey::Derived(kidx), row);
            }
        }
        let run_c = |g: &ClassicGroup| {
            let m_nat = by_k[g.key_idx as usize].1;
            eval_classic_group(g, &batch, &op, grid, vec_pos, |step| {
                m_nat.is_some_and(|ngi| {
                    ov_opt.is_some_and(|ov| {
                        n_groups[ngi]
                            .1
                            .iter()
                            .any(|&si| hist_at(ov, &hm, si, step as u32).is_some())
                    })
                })
            })
        };
        let c_res: Vec<_> = if !has_native && c_groups.len() >= 4 && c_groups.len() * steps >= 512 {
            c_groups.par_iter().map(run_c).collect::<Result<_, _>>()?
        } else {
            c_groups.iter().map(run_c).collect::<Result<_, _>>()?
        };
        for (kidx, row, annos) in c_res {
            self.annos.merge(annos);
            acc.push_f(SeriesKey::Derived(kidx), row);
        }
        let mut out = acc.finish(grid, out_int.arena, !has_native);
        if has_native {
            out.merge_same_key(catalog)?;
        }
        Ok(EvalBatchOut::Batch(out))
    }
}

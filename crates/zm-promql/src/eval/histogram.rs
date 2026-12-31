//! Topology-reused `HistogramQuantile` & `HistogramFraction` physical operator over `SeriesBatch`.
//! Parses `le` bounds and groups classic buckets ONCE per query (instead of rebuilding 3 HashMaps
//! and re-parsing `le` strings on every range step), while preserving 100% Prometheus 3.17.0
//! semantics (classic + native histograms, mix warnings, `MonoFix` info annotations, duplicate checks).
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit, pack_step_rows_auto},
};
use crate::{
    ast::Expr,
    functions::parse_le,
    histogram::{QuantileNanInfo, classic_bucket_fraction, classic_bucket_quantile},
    value::{
        Annotations, KeyArena, SeriesKey, StepGrid, canonical_drop_name, canonical_iter,
        canonical_label, format_go_g, go_quote_bytes,
    },
};
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::hash::BuildHasher;

enum HistOp {
    Quantile { q: f64, q_pos: usize },
    Fraction { lower: f64, upper: f64 },
}

struct ClassicBucketRef {
    bound: f64,
    series_idx: usize,
    le_raw: Vec<u8>,
}

struct ClassicGroup {
    key_idx: u32,
    buckets: Vec<ClassicBucketRef>,
    has_dup_le: bool,
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_batch_histogram_call(
        &mut self,
        func: &str,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let (op, vec_idx) = match func {
            "histogram_quantile" if args.len() == 2 => {
                let Some(EvalBatchOut::ConstScalar(q)) = self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                (
                    HistOp::Quantile {
                        q,
                        q_pos: args[0].pos(),
                    },
                    1,
                )
            }
            "histogram_fraction" if args.len() == 3 => {
                let Some(EvalBatchOut::ConstScalar(lower)) =
                    self.eval_expr_batch(&args[0], grid)?
                else {
                    return Ok(None);
                };
                let Some(EvalBatchOut::ConstScalar(upper)) =
                    self.eval_expr_batch(&args[1], grid)?
                else {
                    return Ok(None);
                };
                (HistOp::Fraction { lower, upper }, 2)
            }
            _ => return Ok(None),
        };

        let vec_pos = args[vec_idx].pos();
        let Some(EvalBatchOut::Batch(batch)) = self.eval_expr_batch(&args[vec_idx], grid)? else {
            return Ok(None);
        };

        if let HistOp::Quantile { q, q_pos } = op
            && (q.is_nan() || !(0.0..=1.0).contains(&q))
        {
            self.annos.warn_at(
                format!(
                    "PromQL warning: quantile value should be between 0 and 1, got {}",
                    format_go_g(q)
                ),
                q_pos,
            );
        }

        if batch.is_empty() {
            return Ok(Some(EvalBatchOut::Batch(SeriesBatch::empty(grid))));
        }

        let catalog = self.db.catalog_view();
        let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);

        // Build histogram overlay map `series_idx -> &[(step_idx, HPoint)]`.
        let hist_map: HashMap<usize, usize> = batch
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        let hasher = foldhash::fast::RandomState::default();
        let mut out_arena = KeyArena::with_capacity(batch.len() / 8 + 4, 256);

        // 1. Group classic float bucket series ONCE for the entire query!
        let mut classic_table: HashTable<usize> = HashTable::new();
        let mut classic_groups: Vec<ClassicGroup> = Vec::new();
        let mut malformed_le_series: Vec<(usize, String)> = Vec::new();

        // 2. Group native histogram series ONCE for the entire query!
        let mut native_table: HashTable<usize> = HashTable::new();
        let mut native_groups: Vec<(u32, Vec<usize>)> = Vec::new();

        let mut group_key_buf = Vec::with_capacity(128);

        for si in 0..batch.len() {
            let full_key = resolved.get(key_map[si]);

            // Native histograms for this series (if any).
            if let Some(&hi) = hist_map.get(&si)
                && let Some(ov) = &batch.histograms
                && !ov[hi].1.is_empty()
            {
                group_key_buf.clear();
                canonical_drop_name(full_key, &mut group_key_buf);
                let h = hasher.hash_one(group_key_buf.as_slice());
                if let Some(&ngi) =
                    native_table.find(h, |&gi| out_arena.get(native_groups[gi].0) == group_key_buf)
                {
                    native_groups[ngi].1.push(si);
                } else {
                    let kidx = out_arena.push(&group_key_buf);
                    let gi = native_groups.len();
                    native_groups.push((kidx, vec![si]));
                    native_table.insert_unique(h, gi, |&idx| {
                        hasher.hash_one(out_arena.get(native_groups[idx].0))
                    });
                }
            }

            // Classic float buckets for this series (check if it has any float points).
            let has_float_pts = match &batch.values {
                crate::value::BatchValues::Dense { present, steps, .. } => {
                    if present.is_empty() {
                        *steps > 0
                    } else {
                        let base = si * *steps;
                        (0..*steps).any(|s| {
                            let bit = base + s;
                            (present[bit >> 6] >> (bit & 63)) & 1 != 0
                        })
                    }
                }
                crate::value::BatchValues::Sparse { offsets, .. } => offsets[si] < offsets[si + 1],
            };
            if !has_float_pts {
                continue;
            }

            let le_str = canonical_label(full_key, "le");
            let bound = match parse_le(le_str) {
                Ok(b) if !b.is_nan() => b,
                _ => {
                    malformed_le_series.push((si, le_str.to_owned()));
                    continue;
                }
            };

            // Group key = canonical key minus __name__, __type__, __unit__, and `le`.
            group_key_buf.clear();
            for (k, _, entry) in canonical_iter(full_key) {
                if k != b"__name__" && k != b"__type__" && k != b"__unit__" && k != b"le" {
                    group_key_buf.extend_from_slice(entry);
                }
            }
            let h = hasher.hash_one(group_key_buf.as_slice());
            let cgi = if let Some(&gi) = classic_table.find(h, |&gi| {
                out_arena.get(classic_groups[gi].key_idx) == group_key_buf
            }) {
                gi
            } else {
                let kidx = out_arena.push(&group_key_buf);
                let gi = classic_groups.len();
                classic_groups.push(ClassicGroup {
                    key_idx: kidx,
                    buckets: Vec::with_capacity(16),
                    has_dup_le: false,
                });
                classic_table.insert_unique(h, gi, |&idx| {
                    hasher.hash_one(out_arena.get(classic_groups[idx].key_idx))
                });
                gi
            };
            let g = &mut classic_groups[cgi];
            let le_bytes = le_str.as_bytes();
            if g.buckets.iter().any(|b| b.le_raw.as_slice() == le_bytes) {
                g.has_dup_le = true;
            }
            g.buckets.push(ClassicBucketRef {
                bound,
                series_idx: si,
                le_raw: le_bytes.to_vec(),
            });
        }

        // Emit malformed `le` warnings (guaranteed present at ≥1 step because `has_float_pts == true`).
        for (_, le_str) in malformed_le_series {
            self.annos.warn_at(
                format!(
                    "PromQL warning: bucket label \"le\" is missing or has a malformed value of {}",
                    go_quote_bytes(le_str.as_bytes())
                ),
                vec_pos,
            );
        }

        // Sort buckets by `bound` ONCE per classic group (so per-step quantile doesn't re-sort unless tied).
        for g in &mut classic_groups {
            g.buckets.sort_by(|a, b| a.bound.total_cmp(&b.bound));
        }

        // Fast path: 100% classic histograms (no native histograms in batch) — zero mix tracking!
        if native_groups.is_empty() {
            type ClassicGroupOut = (u32, Vec<(u32, f64)>, Annotations);
            let steps = grid.count;
            let eval_classic_group = |g: &ClassicGroup| -> Result<ClassicGroupOut, EvalError> {
                let mut local_annos = Annotations::default();
                let mut out_pts: Vec<(u32, f64)> = Vec::with_capacity(steps.min(256));
                let mut buckets_buf: Vec<(f64, f64)> = Vec::with_capacity(g.buckets.len());
                let mut seen_le: Vec<&[u8]> = if g.has_dup_le {
                    Vec::with_capacity(g.buckets.len())
                } else {
                    Vec::new()
                };
                for step in 0..steps {
                    buckets_buf.clear();
                    if g.has_dup_le {
                        seen_le.clear();
                    }
                    for b in &g.buckets {
                        if let Some(v) = batch.values.value_at(b.series_idx, step) {
                            if g.has_dup_le {
                                if seen_le.contains(&b.le_raw.as_slice()) {
                                    return Err(EvalError::Execution(
                                        "vector cannot contain metrics with the same labelset"
                                            .into(),
                                    ));
                                }
                                seen_le.push(b.le_raw.as_slice());
                            }
                            buckets_buf.push((b.bound, v));
                        }
                    }
                    if buckets_buf.is_empty() {
                        continue;
                    }
                    let val = match op {
                        HistOp::Quantile { q, .. } => {
                            let (v, mono_fix) = classic_bucket_quantile(q, &mut buckets_buf);
                            if let Some(fix) = mono_fix {
                                local_annos.add_mono_fix(
                                    vec_pos,
                                    grid.ts(step),
                                    fix.min_bucket,
                                    fix.max_bucket,
                                    fix.max_diff,
                                );
                            }
                            v
                        }
                        HistOp::Fraction { lower, upper } => {
                            classic_bucket_fraction(lower, upper, &mut buckets_buf)
                        }
                    };
                    out_pts.push((step as u32, val));
                }
                Ok((g.key_idx, out_pts, local_annos))
            };

            let use_par =
                classic_groups.len() >= 4 && classic_groups.len().saturating_mul(steps) >= 512;
            let results: Vec<_> = if use_par {
                classic_groups
                    .par_iter()
                    .map(eval_classic_group)
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                classic_groups
                    .iter()
                    .map(eval_classic_group)
                    .collect::<Result<Vec<_>, _>>()?
            };

            let mut out_keys = Vec::with_capacity(results.len());
            let mut out_rows = Vec::with_capacity(results.len());
            for (kidx, pts, annos) in results {
                self.annos.merge(annos);
                if !pts.is_empty() {
                    out_keys.push(SeriesKey::Derived(kidx));
                    out_rows.push(pts);
                }
            }
            let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
            let out_pts = values.total_points();
            self.peak_samples = self
                .peak_samples
                .max(self.samples_used.saturating_add(out_pts));
            check_sample_limit(self.peak_samples)?;
            self.samples_used = out_pts;
            return Ok(Some(EvalBatchOut::Batch(SeriesBatch {
                grid,
                keys: out_keys,
                arena: out_arena,
                values,
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: all_safe,
            })));
        }

        // General path: batch contains native histograms (and possibly mixed classic buckets).
        let ov = batch.histograms.as_ref().unwrap();
        let steps = grid.count;
        let mut classic_by_key: HashMap<&[u8], usize> =
            HashMap::with_capacity(classic_groups.len());
        for (gi, g) in classic_groups.iter().enumerate() {
            classic_by_key.insert(out_arena.get(g.key_idx), gi);
        }
        let mut native_by_key: HashMap<&[u8], usize> = HashMap::with_capacity(native_groups.len());
        for (gi, &(kidx, _)) in native_groups.iter().enumerate() {
            native_by_key.insert(out_arena.get(kidx), gi);
        }

        let mut out_keys: Vec<SeriesKey> = Vec::new();
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::new();

        // Evaluate native groups (checking mix with classic at each step).
        for &(kidx, ref members) in &native_groups {
            let kb = out_arena.get(kidx);
            let matching_classic = classic_by_key.get(kb).copied();
            let mut row = Vec::new();
            for step in 0..steps {
                let mut found_hist = None;
                for &si in members {
                    let hi = hist_map[&si];
                    if let Ok(pos) = ov[hi].1.binary_search_by_key(&(step as u32), |&(s, _)| s) {
                        if found_hist.is_some() {
                            return Err(EvalError::Execution(
                                "vector cannot contain metrics with the same labelset".into(),
                            ));
                        }
                        found_hist = Some(&ov[hi].1[pos].1.hist);
                    }
                }
                let Some(h) = found_hist else {
                    continue;
                };
                if let Some(cgi) = matching_classic {
                    let classic_present = classic_groups[cgi]
                        .buckets
                        .iter()
                        .any(|b| batch.values.is_present(b.series_idx, step));
                    if classic_present {
                        self.annos.warn_at(
                            "PromQL warning: vector contains a mix of classic and native histograms",
                            vec_pos,
                        );
                        continue;
                    }
                }
                let val = match op {
                    HistOp::Quantile { q, .. } => {
                        let (v, nan_info) = h.quantile(q);
                        match nan_info {
                            QuantileNanInfo::NanResult => self.annos.info_at(
                                "PromQL info: input to histogram_quantile has NaN observations, result is NaN",
                                vec_pos,
                            ),
                            QuantileNanInfo::NanSkew => self.annos.info_at(
                                "PromQL info: input to histogram_quantile has NaN observations, result is skewed higher",
                                vec_pos,
                            ),
                            QuantileNanInfo::None => {}
                        }
                        v
                    }
                    HistOp::Fraction { lower, upper } => {
                        let (v, has_nan) = h.fraction(lower, upper);
                        if has_nan {
                            self.annos.info_at(
                                "PromQL info: input to histogram_fraction has NaN observations, which are excluded from all fractions",
                                vec_pos,
                            );
                        }
                        v
                    }
                };
                row.push((step as u32, val));
            }
            if !row.is_empty() {
                out_keys.push(SeriesKey::Derived(kidx));
                out_rows.push(row);
            }
        }

        // Evaluate classic groups (skipping any step where a native histogram also existed for the same key).
        let mut buckets_buf = Vec::new();
        let mut seen_le: Vec<&[u8]> = Vec::new();
        for g in &classic_groups {
            let kb = out_arena.get(g.key_idx);
            let matching_native = native_by_key.get(kb).copied();
            let mut row = Vec::new();
            for step in 0..steps {
                buckets_buf.clear();
                if g.has_dup_le {
                    seen_le.clear();
                }
                for b in &g.buckets {
                    if let Some(v) = batch.values.value_at(b.series_idx, step) {
                        if g.has_dup_le {
                            if seen_le.contains(&b.le_raw.as_slice()) {
                                return Err(EvalError::Execution(
                                    "vector cannot contain metrics with the same labelset".into(),
                                ));
                            }
                            seen_le.push(b.le_raw.as_slice());
                        }
                        buckets_buf.push((b.bound, v));
                    }
                }
                if buckets_buf.is_empty() {
                    continue;
                }
                if let Some(ngi) = matching_native {
                    let native_present = native_groups[ngi].1.iter().any(|&si| {
                        let hi = hist_map[&si];
                        ov[hi]
                            .1
                            .binary_search_by_key(&(step as u32), |&(s, _)| s)
                            .is_ok()
                    });
                    if native_present {
                        // Mix warning already emitted in native loop.
                        continue;
                    }
                }
                let val = match op {
                    HistOp::Quantile { q, .. } => {
                        let (v, mono_fix) = classic_bucket_quantile(q, &mut buckets_buf);
                        if let Some(fix) = mono_fix {
                            self.annos.add_mono_fix(
                                vec_pos,
                                grid.ts(step),
                                fix.min_bucket,
                                fix.max_bucket,
                                fix.max_diff,
                            );
                        }
                        v
                    }
                    HistOp::Fraction { lower, upper } => {
                        classic_bucket_fraction(lower, upper, &mut buckets_buf)
                    }
                };
                row.push((step as u32, val));
            }
            if !row.is_empty() {
                out_keys.push(SeriesKey::Derived(g.key_idx));
                out_rows.push(row);
            }
        }

        drop(classic_by_key);
        drop(native_by_key);
        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let mut out = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: None,
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        out.merge_same_key(catalog)?;
        let out_pts = out.sample_count();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(Some(EvalBatchOut::Batch(out)))
    }
}

//! Topology-reused `VectorizedHashJoin` physical operator over `SeriesBatch`.
//! Builds `on`/`ignoring`/`group_left`/`group_right` match maps ONCE per query using compact
//! integer/canonical keys across ALL binary ops (`+,-,*,/,%,^,atan2,bit*,==,!=,<,<=,>,>=`,
//! `and/or/unless`, `</`, `>/`, wide-label `group_left`/`group_right`, and Native Histograms).
use super::{
    EvalError, Evaluator,
    batch::{EvalBatchOut, SeriesBatch, check_sample_limit, pack_step_rows_auto},
    binary::{scalar_binop, should_drop_metric_name, vector_elem_binop},
};
use crate::{
    ast::{BinOp, Expr, MatchCardinality, VectorMatching},
    value::{
        BatchValues, CatalogView, ExtractedLabels, HPoint, HistOverlay, KeyArena, SampleValue,
        SeriesKey, StepGrid, canonical_drop_name, canonical_format_prom, canonical_label,
        canonical_project, canonical_set_label, push_canonical_entry,
    },
};
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::hash::BuildHasher;

enum OneBucket {
    Single(usize),
    Multi(Vec<usize>),
}

/// Extract canonical match signature bytes for every series in `batch` ONCE!
/// For `on(...)` on `Storage` keys, extracts ONLY the matching labels via ONE `catalog.extract_labels_batch`
/// call (never materializing wide 17-label series like `kube_pod_info`!).
fn build_match_sigs(
    batch: &SeriesBatch,
    m: &VectorMatching,
    catalog: Option<&dyn CatalogView>,
) -> (KeyArena, Vec<u32>) {
    let n = batch.len();
    let mut sig_arena = KeyArena::with_capacity(n, n.saturating_mul(32));
    let mut sig_idx = vec![0u32; n];
    if n == 0 {
        return (sig_arena, sig_idx);
    }

    if m.on && m.matching_labels.is_empty() {
        // `on()` — every series matches the empty key `[]`!
        let empty = sig_arena.push(&[]);
        sig_idx.fill(empty);
        return (sig_arena, sig_idx);
    }

    // Separate Storage keys from Derived keys so we lock the catalog ONCE.
    let mut storage_pos = Vec::new();
    let mut storage_ids = Vec::new();
    let mut storage_drops = Vec::new();
    let mut buf = Vec::with_capacity(128);

    for (si, &k) in batch.keys.iter().enumerate() {
        match k {
            SeriesKey::Derived(idx) => {
                buf.clear();
                canonical_project(
                    batch.arena.get(idx),
                    &m.matching_labels,
                    !m.on,
                    !m.on,
                    &mut buf,
                );
                sig_idx[si] = sig_arena.push(&buf);
            }
            SeriesKey::Storage { id, drop_name } => {
                storage_pos.push(si);
                storage_ids.push(id);
                storage_drops.push(drop_name);
            }
        }
    }

    if !storage_ids.is_empty()
        && let Some(cat) = catalog
    {
        if m.on {
            // Sort matching label names once so encoded canonical match keys stay in canonical order.
            let mut sorted_names: Vec<&str> =
                m.matching_labels.iter().map(String::as_str).collect();
            sorted_names.sort_unstable();
            sorted_names.dedup();
            let mut extracted = ExtractedLabels::default();
            cat.extract_labels_batch(&storage_ids, &sorted_names, &mut extracted);
            for (row, (&si, &dr)) in storage_pos.iter().zip(&storage_drops).enumerate() {
                buf.clear();
                for (col, &name) in sorted_names.iter().enumerate() {
                    if dr && matches!(name, "__name__" | "__type__" | "__unit__") {
                        continue;
                    }
                    let vid = extracted.get(row, col);
                    if vid != 0 {
                        push_canonical_entry(&mut buf, name.as_bytes(), extracted.val_bytes(vid));
                    }
                }
                sig_idx[si] = sig_arena.push(&buf);
            }
        } else {
            // `ignoring(...)`: always drops `__name__`, `__type__`, `__unit__` + `matching_labels`.
            let base = sig_arena.len() as u32;
            let _ = cat.project_batch(
                &storage_ids,
                &m.matching_labels,
                true,
                false,
                true,
                &mut sig_arena,
            );
            for (i, &si) in storage_pos.iter().enumerate() {
                sig_idx[si] = base + i as u32;
            }
        }
    }
    (sig_arena, sig_idx)
}

/// Check if a series `si` has ANY float or histogram value at `step`.
#[inline]
fn batch_present_at(
    batch: &SeriesBatch,
    hist_map: &HashMap<usize, usize>,
    si: usize,
    step: usize,
) -> bool {
    if batch.values.is_present(si, step) {
        return true;
    }
    if let Some(&hi) = hist_map.get(&si)
        && let Some(ov) = &batch.histograms
    {
        return ov[hi]
            .1
            .binary_search_by_key(&(step as u32), |&(s, _)| s)
            .is_ok();
    }
    false
}

/// Read `SampleValue` (float or histogram) at `(si, step)` from a `SeriesBatch`.
#[inline]
fn batch_sample_at(
    batch: &SeriesBatch,
    hist_map: &HashMap<usize, usize>,
    si: usize,
    step: usize,
) -> Option<SampleValue> {
    if let Some(v) = batch.values.value_at(si, step) {
        return Some(SampleValue::Float(v));
    }
    if let Some(&hi) = hist_map.get(&si)
        && let Some(ov) = &batch.histograms
        && let Ok(pos) = ov[hi].1.binary_search_by_key(&(step as u32), |&(s, _)| s)
    {
        return Some(SampleValue::Histogram(Box::new(
            ov[hi].1[pos].1.hist.clone(),
        )));
    }
    None
}

impl<'a> Evaluator<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval_batch_binary(
        &mut self,
        op: BinOp,
        lhs_expr: &Expr,
        rhs_expr: &Expr,
        matching: Option<&VectorMatching>,
        return_bool: bool,
        pos: usize,
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let Some(lhs) = self.eval_expr_batch(lhs_expr, grid)? else {
            return Ok(None);
        };
        let Some(rhs) = self.eval_expr_batch(rhs_expr, grid)? else {
            return Ok(None);
        };
        match (lhs, rhs) {
            (EvalBatchOut::ConstScalar(l), EvalBatchOut::ConstScalar(r)) => {
                Ok(Some(EvalBatchOut::ConstScalar(scalar_binop(op, l, r))))
            }
            (EvalBatchOut::ConstScalar(l), EvalBatchOut::StepScalar(rv)) => {
                let out = rv.into_iter().map(|r| scalar_binop(op, l, r)).collect();
                Ok(Some(EvalBatchOut::StepScalar(out)))
            }
            (EvalBatchOut::StepScalar(lv), EvalBatchOut::ConstScalar(r)) => {
                let out = lv.into_iter().map(|l| scalar_binop(op, l, r)).collect();
                Ok(Some(EvalBatchOut::StepScalar(out)))
            }
            (EvalBatchOut::StepScalar(lv), EvalBatchOut::StepScalar(rv)) => {
                let out = lv
                    .into_iter()
                    .zip(rv)
                    .map(|(l, r)| scalar_binop(op, l, r))
                    .collect();
                Ok(Some(EvalBatchOut::StepScalar(out)))
            }
            (EvalBatchOut::Batch(lb), EvalBatchOut::ConstScalar(r)) => self
                .eval_batch_scalar(op, lb, ScalarSource::Const(r), false, return_bool, pos)
                .map(|b| Some(EvalBatchOut::Batch(b))),
            (EvalBatchOut::Batch(lb), EvalBatchOut::StepScalar(rv)) => self
                .eval_batch_scalar(op, lb, ScalarSource::Steps(&rv), false, return_bool, pos)
                .map(|b| Some(EvalBatchOut::Batch(b))),
            (EvalBatchOut::ConstScalar(l), EvalBatchOut::Batch(rb)) => self
                .eval_batch_scalar(op, rb, ScalarSource::Const(l), true, return_bool, pos)
                .map(|b| Some(EvalBatchOut::Batch(b))),
            (EvalBatchOut::StepScalar(lv), EvalBatchOut::Batch(rb)) => self
                .eval_batch_scalar(op, rb, ScalarSource::Steps(&lv), true, return_bool, pos)
                .map(|b| Some(EvalBatchOut::Batch(b))),
            (EvalBatchOut::Batch(lb), EvalBatchOut::Batch(rb)) => {
                let default_m = VectorMatching::default();
                let m = matching.unwrap_or(&default_m);
                self.eval_batch_hash_join(op, lb, rb, m, return_bool, pos)
                    .map(|b| Some(EvalBatchOut::Batch(b)))
            }
        }
    }

    fn eval_batch_scalar(
        &mut self,
        op: BinOp,
        mut batch: SeriesBatch,
        scalar: ScalarSource<'_>,
        scalar_on_left: bool,
        return_bool: bool,
        pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = batch.grid;
        let drop = should_drop_metric_name(op, return_bool);
        let catalog = self.db.catalog_view();

        // Fast pure-float non-trim path.
        if batch.is_pure_float() && !op.is_trim() {
            if !op.is_comparison() || return_bool {
                // In-place transform over all present values — zero allocations!
                match (&mut batch.values, scalar) {
                    (BatchValues::Dense { vals, present, .. }, ScalarSource::Const(c))
                        if present.is_empty() =>
                    {
                        let apply = |v: &mut f64| {
                            let (l, r) = if scalar_on_left { (c, *v) } else { (*v, c) };
                            *v = scalar_binop(op, l, r);
                        };
                        if vals.len() >= 16_384 {
                            vals.par_iter_mut().for_each(apply);
                        } else {
                            for v in vals.iter_mut() {
                                apply(v);
                            }
                        }
                    }
                    (BatchValues::Sparse { vals, .. }, ScalarSource::Const(c)) => {
                        let apply = |v: &mut f64| {
                            let (l, r) = if scalar_on_left { (c, *v) } else { (*v, c) };
                            *v = scalar_binop(op, l, r);
                        };
                        if vals.len() >= 16_384 {
                            vals.par_iter_mut().for_each(apply);
                        } else {
                            for v in vals.iter_mut() {
                                apply(v);
                            }
                        }
                    }
                    (
                        BatchValues::Dense {
                            vals,
                            present,
                            steps,
                        },
                        sc,
                    ) => {
                        let s_cnt = *steps;
                        let n = vals.len().checked_div(s_cnt).unwrap_or(0);
                        for si in 0..n {
                            let base = si * s_cnt;
                            for s in 0..s_cnt {
                                let idx = base + s;
                                if present.is_empty()
                                    || ((present[idx >> 6] >> (idx & 63)) & 1 != 0)
                                {
                                    let c = sc.at(s);
                                    let (l, r) = if scalar_on_left {
                                        (c, vals[idx])
                                    } else {
                                        (vals[idx], c)
                                    };
                                    vals[idx] = scalar_binop(op, l, r);
                                }
                            }
                        }
                    }
                    (BatchValues::Sparse { step_idx, vals, .. }, ScalarSource::Steps(sc)) => {
                        for (&sidx, v) in step_idx.iter().zip(vals.iter_mut()) {
                            let c = sc[sidx as usize];
                            let (l, r) = if scalar_on_left { (c, *v) } else { (*v, c) };
                            *v = scalar_binop(op, l, r);
                        }
                    }
                }
                batch.all_safe_finite = false;
                if drop {
                    batch.drop_names_in_place(catalog);
                    batch.merge_same_key(catalog)?;
                }
                let out_pts = batch.sample_count();
                self.peak_samples = self
                    .peak_samples
                    .max(self.samples_used.saturating_add(out_pts));
                check_sample_limit(self.peak_samples)?;
                self.samples_used = out_pts;
                return Ok(batch);
            }

            // Comparison filter (`!return_bool`): keeps only points where comparison holds!
            let mut out_keys = Vec::with_capacity(batch.len());
            let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(batch.len());
            for si in 0..batch.len() {
                let mut row = Vec::new();
                batch.values.for_each_present(si, |sidx, v| {
                    let c = scalar.at(sidx as usize);
                    let (l, r) = if scalar_on_left { (c, v) } else { (v, c) };
                    if float_cmp(op, l, r) {
                        row.push((sidx, v));
                    }
                });
                if !row.is_empty() {
                    out_keys.push(batch.keys[si]);
                    out_rows.push(row);
                }
            }
            let (values, all_safe) = pack_step_rows_auto(grid.count, &out_rows);
            let mut out = SeriesBatch {
                grid,
                keys: out_keys,
                arena: batch.arena,
                values,
                histograms: None,
                keys_guaranteed_unique: batch.keys_guaranteed_unique,
                all_safe_finite: all_safe,
            };
            if drop {
                out.drop_names_in_place(catalog);
                out.merge_same_key(catalog)?;
            }
            let out_pts = out.sample_count();
            self.peak_samples = self
                .peak_samples
                .max(self.samples_used.saturating_add(out_pts));
            check_sample_limit(self.peak_samples)?;
            self.samples_used = out_pts;
            return Ok(out);
        }

        // General histogram / trim scalar path.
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

        let mut out_keys = Vec::with_capacity(batch.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(batch.len());
        let mut out_hists: HistOverlay = Vec::new();

        for si in 0..batch.len() {
            let mut f_row = Vec::new();
            let mut h_row = Vec::new();
            batch.values.for_each_present(si, |sidx, v| {
                let c = scalar.at(sidx as usize);
                let (lv, rv) = if scalar_on_left {
                    (SampleValue::Float(c), SampleValue::Float(v))
                } else {
                    (SampleValue::Float(v), SampleValue::Float(c))
                };
                if let Some(SampleValue::Float(out_v)) = vector_elem_binop(
                    op,
                    lv,
                    rv,
                    return_bool,
                    scalar_on_left,
                    pos,
                    &mut self.annos,
                )
                .value
                {
                    f_row.push((sidx, out_v));
                }
            });
            if let Some(&hi) = hist_map.get(&si)
                && let Some(ov) = &batch.histograms
            {
                for &(sidx, ref hp) in &ov[hi].1 {
                    let c = scalar.at(sidx as usize);
                    let (lv, rv) = if scalar_on_left {
                        (
                            SampleValue::Float(c),
                            SampleValue::Histogram(Box::new(hp.hist.clone())),
                        )
                    } else {
                        (
                            SampleValue::Histogram(Box::new(hp.hist.clone())),
                            SampleValue::Float(c),
                        )
                    };
                    if let Some(val) = vector_elem_binop(
                        op,
                        lv,
                        rv,
                        return_bool,
                        scalar_on_left,
                        pos,
                        &mut self.annos,
                    )
                    .value
                    {
                        match val {
                            SampleValue::Float(fv) => f_row.push((sidx, fv)),
                            SampleValue::Histogram(nh) => h_row.push((
                                sidx,
                                HPoint {
                                    ts: grid.ts(sidx as usize),
                                    hist: *nh,
                                    st: 0,
                                    reset_from_prior: false,
                                },
                            )),
                        }
                    }
                }
            }
            if !f_row.is_empty() || !h_row.is_empty() {
                let out_si = out_keys.len();
                out_keys.push(batch.keys[si]);
                out_rows.push(f_row);
                if !h_row.is_empty() {
                    out_hists.push((out_si, h_row));
                }
            }
        }
        let (values, all_safe) = pack_step_rows_auto(grid.count, &out_rows);
        let mut out = SeriesBatch {
            grid,
            keys: out_keys,
            arena: batch.arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        if drop {
            out.drop_names_in_place(catalog);
            out.merge_same_key(catalog)?;
        }
        let out_pts = out.sample_count();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(out)
    }

    /// Topology-reused Vector-Vector Hash Join over `SeriesBatch`:
    /// Builds match maps ONCE for the entire query across all steps!
    fn eval_batch_hash_join(
        &mut self,
        op: BinOp,
        lhs: SeriesBatch,
        rhs: SeriesBatch,
        m: &VectorMatching,
        return_bool: bool,
        pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = lhs.grid;
        let catalog = self.db.catalog_view();

        if op.is_set() {
            return self.eval_batch_set_op(op, lhs, rhs, m, catalog);
        }

        if lhs.is_empty() || rhs.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }

        let swap = m.card == MatchCardinality::OneToMany;
        let (many, one) = if swap { (&rhs, &lhs) } else { (&lhs, &rhs) };

        let one_hist_map: HashMap<usize, usize> = one
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();
        let many_hist_map: HashMap<usize, usize> = many
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        // 1. Extract match signatures ONCE for `one` and `many`!
        let (one_sig_arena, one_sigs) = build_match_sigs(one, m, catalog);
        let (many_sig_arena, many_sigs) = build_match_sigs(many, m, catalog);

        let hasher = foldhash::fast::RandomState::default();
        let mut one_table: HashTable<usize> = HashTable::with_capacity(one.len());
        let mut one_entries: Vec<(u32, OneBucket)> = Vec::with_capacity(one.len());

        for (oi, &sidx) in one_sigs.iter().enumerate() {
            let kb = one_sig_arena.get(sidx);
            let h = hasher.hash_one(kb);
            if let Some(&ei) = one_table.find(h, |&ei| one_sig_arena.get(one_entries[ei].0) == kb) {
                match &mut one_entries[ei].1 {
                    OneBucket::Single(first) => {
                        let f = *first;
                        one_entries[ei].1 = OneBucket::Multi(vec![f, oi]);
                    }
                    OneBucket::Multi(v) => v.push(oi),
                }
            } else {
                let ei = one_entries.len();
                one_entries.push((sidx, OneBucket::Single(oi)));
                one_table.insert_unique(h, ei, |&idx| {
                    hasher.hash_one(one_sig_arena.get(one_entries[idx].0))
                });
            }
        }

        // Verify no two `one_side` series in the same match group coexist at any step!
        // (Matches Prometheus `binary.rs:176-192`: checked across all steps even if unmatched!)
        let mut scratch_a = Vec::new();
        let mut scratch_b = Vec::new();
        for &(sidx, ref bucket) in &one_entries {
            if let OneBucket::Multi(members) = bucket {
                for step in 0..grid.count {
                    let mut first_present: Option<usize> = None;
                    for &oi in members {
                        if batch_present_at(one, &one_hist_map, oi, step) {
                            if let Some(prev_oi) = first_present {
                                let side = if swap { "left" } else { "right" };
                                let mut a = canonical_format_prom(one.key_bytes(
                                    prev_oi,
                                    catalog,
                                    &mut scratch_a,
                                ));
                                let mut b = canonical_format_prom(one.key_bytes(
                                    oi,
                                    catalog,
                                    &mut scratch_b,
                                ));
                                if a > b {
                                    std::mem::swap(&mut a, &mut b);
                                }
                                let k_str = canonical_format_prom(one_sig_arena.get(sidx));
                                return Err(EvalError::Execution(format!(
                                    "found duplicate series for the match group {k_str} on the {side} hand-side of the operation: [{a}, {b}];many-to-many matching not allowed: matching labels must be unique on one side"
                                )));
                            }
                            first_present = Some(oi);
                        }
                    }
                }
            }
        }

        // 2. Match `many_side` against `one_table` ONCE and precompute output keys!
        struct MatchedPair {
            mi: usize,
            oi: usize,
            out_key_idx: u32,
            one_entry_idx: usize,
        }

        let drop_name = should_drop_metric_name(op, return_bool);
        let mut pairs: Vec<MatchedPair> = Vec::with_capacity(many.len());

        // Pre-extract `m.include` labels from `one` in ONE batch if `group_left(inc)` / `group_right(inc)`!
        let has_include = m.card != MatchCardinality::OneToOne && !m.include.is_empty();
        let mut one_inc_extracted = ExtractedLabels::default();
        let mut one_storage_row = Vec::new();
        if has_include {
            let mut one_storage_ids = Vec::new();
            one_storage_row.resize(one.len(), u32::MAX);
            for (oi, &k) in one.keys.iter().enumerate() {
                if let SeriesKey::Storage { id, .. } = k {
                    one_storage_row[oi] = one_storage_ids.len() as u32;
                    one_storage_ids.push(id);
                }
            }
            if !one_storage_ids.is_empty()
                && let Some(cat) = catalog
            {
                let inc_names: Vec<&str> = m.include.iter().map(String::as_str).collect();
                cat.extract_labels_batch(&one_storage_ids, &inc_names, &mut one_inc_extracted);
            }
        }

        // First collect matched `(mi, oi, one_entry_idx)` so we ONLY resolve canonical keys for MATCHED `many` series!
        let mut raw_matches: Vec<(usize, usize, usize)> = Vec::with_capacity(many.len());
        let mut matched_many_flag = vec![false; many.len()];
        for (mi, &msidx) in many_sigs.iter().enumerate() {
            let kb = many_sig_arena.get(msidx);
            let h = hasher.hash_one(kb);
            let Some(&ei) = one_table.find(h, |&ei| one_sig_arena.get(one_entries[ei].0) == kb)
            else {
                continue;
            };
            matched_many_flag[mi] = true;
            match &one_entries[ei].1 {
                OneBucket::Single(oi) => raw_matches.push((mi, *oi, ei)),
                OneBucket::Multi(list) => {
                    for &oi in list {
                        raw_matches.push((mi, oi, ei));
                    }
                }
            }
        }

        if raw_matches.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }

        // Batch-resolve canonical keys ONLY for matched `many` series under ONE catalog lock!
        let mut many_key_arena = KeyArena::with_capacity(raw_matches.len(), raw_matches.len() * 64);
        let mut many_resolved_idx = vec![u32::MAX; many.len()];
        {
            let mut keep_pos = Vec::new();
            let mut keep_ids = Vec::new();
            let mut drop_pos = Vec::new();
            let mut drop_ids = Vec::new();
            for (mi, &matched) in matched_many_flag.iter().enumerate() {
                if !matched {
                    continue;
                }
                match many.keys[mi] {
                    SeriesKey::Derived(idx) => {
                        let kb = many.arena.get(idx);
                        if drop_name {
                            scratch_a.clear();
                            canonical_drop_name(kb, &mut scratch_a);
                            many_resolved_idx[mi] = many_key_arena.push(&scratch_a);
                        } else {
                            many_resolved_idx[mi] = many_key_arena.push(kb);
                        }
                    }
                    SeriesKey::Storage {
                        id,
                        drop_name: already_dropped,
                    } => {
                        if drop_name || already_dropped {
                            drop_pos.push(mi);
                            drop_ids.push(id);
                        } else {
                            keep_pos.push(mi);
                            keep_ids.push(id);
                        }
                    }
                }
            }
            if let Some(cat) = catalog {
                if !keep_ids.is_empty() {
                    let base = many_key_arena.len() as u32;
                    cat.materialize_keys(&keep_ids, false, &mut many_key_arena);
                    for (j, mi) in keep_pos.into_iter().enumerate() {
                        many_resolved_idx[mi] = base + j as u32;
                    }
                }
                if !drop_ids.is_empty() {
                    let base = many_key_arena.len() as u32;
                    cat.materialize_keys(&drop_ids, true, &mut many_key_arena);
                    for (j, mi) in drop_pos.into_iter().enumerate() {
                        many_resolved_idx[mi] = base + j as u32;
                    }
                }
            }
        }

        // Build output canonical keys ONCE per matched pair + detect any static key / OneToOne match collision!
        let mut out_arena =
            KeyArena::with_capacity(raw_matches.len(), raw_matches.len().saturating_mul(64));
        let mut out_key_table: HashTable<usize> = HashTable::with_capacity(raw_matches.len());
        let mut seen_one_entry = vec![false; one_entries.len()];
        let mut has_static_dup = false;

        for (mi, oi, ei) in raw_matches {
            if m.card == MatchCardinality::OneToOne {
                if seen_one_entry[ei] {
                    has_static_dup = true;
                }
                seen_one_entry[ei] = true;
            }
            let base_key = many_key_arena.get(many_resolved_idx[mi]);
            let out_kidx = if m.card == MatchCardinality::OneToOne {
                scratch_a.clear();
                canonical_project(base_key, &m.matching_labels, !m.on, false, &mut scratch_a);
                out_arena.push(&scratch_a)
            } else if !has_include {
                out_arena.push(base_key)
            } else {
                scratch_a.clear();
                scratch_a.extend_from_slice(base_key);
                for (col, inc) in m.include.iter().enumerate() {
                    let val_str: &str = match one.keys[oi] {
                        SeriesKey::Storage {
                            drop_name: one_dr, ..
                        } => {
                            if one_dr
                                && matches!(inc.as_str(), "__name__" | "__type__" | "__unit__")
                            {
                                ""
                            } else {
                                let row = one_storage_row[oi] as usize;
                                one_inc_extracted.val_str(one_inc_extracted.get(row, col))
                            }
                        }
                        SeriesKey::Derived(didx) => canonical_label(one.arena.get(didx), inc),
                    };
                    scratch_b.clear();
                    canonical_set_label(&scratch_a, inc, val_str, &mut scratch_b);
                    std::mem::swap(&mut scratch_a, &mut scratch_b);
                }
                out_arena.push(&scratch_a)
            };

            let out_kb = out_arena.get(out_kidx);
            let h = hasher.hash_one(out_kb);
            if out_key_table
                .find(h, |&pi| out_arena.get(pairs[pi].out_key_idx) == out_kb)
                .is_some()
            {
                has_static_dup = true;
            } else {
                let pi = pairs.len();
                out_key_table.insert_unique(h, pi, |&idx| {
                    hasher.hash_one(out_arena.get(pairs[idx].out_key_idx))
                });
            }
            pairs.push(MatchedPair {
                mi,
                oi,
                out_key_idx: out_kidx,
                one_entry_idx: ei,
            });
        }

        // 3. Fast vectorized pure-float join when no static duplicate keys & no histograms & not trim!
        if !has_static_dup && lhs.is_pure_float() && rhs.is_pure_float() && !op.is_trim() {
            let steps = grid.count;
            let eval_pair = |p: &MatchedPair| -> (u32, Vec<(u32, f64)>) {
                let (l_si, r_si) = if swap { (p.oi, p.mi) } else { (p.mi, p.oi) };
                let mut row = Vec::with_capacity(steps.min(256));
                if let (Some(lr), Some(rr)) = (
                    lhs.values.dense_full_row(l_si),
                    rhs.values.dense_full_row(r_si),
                ) {
                    if op.is_comparison() && !return_bool {
                        for (s, (&lv, &rv)) in lr.iter().zip(rr).enumerate() {
                            if float_cmp(op, lv, rv) {
                                row.push((s as u32, lv));
                            }
                        }
                    } else {
                        for (s, (&lv, &rv)) in lr.iter().zip(rr).enumerate() {
                            row.push((s as u32, scalar_binop(op, lv, rv)));
                        }
                    }
                } else {
                    lhs.values.for_each_present(l_si, |sidx, lv| {
                        if let Some(rv) = rhs.values.value_at(r_si, sidx as usize) {
                            if op.is_comparison() && !return_bool {
                                if float_cmp(op, lv, rv) {
                                    row.push((sidx, lv));
                                }
                            } else {
                                row.push((sidx, scalar_binop(op, lv, rv)));
                            }
                        }
                    });
                }
                (p.out_key_idx, row)
            };

            let use_par = pairs.len() >= 16 && pairs.len().saturating_mul(steps) >= 8_192;
            let results: Vec<(u32, Vec<(u32, f64)>)> = if use_par {
                pairs.par_iter().map(eval_pair).collect()
            } else {
                pairs.iter().map(eval_pair).collect()
            };

            let mut out_keys = Vec::with_capacity(results.len());
            let mut out_rows = Vec::with_capacity(results.len());
            for (kidx, row) in results {
                if !row.is_empty() {
                    out_keys.push(SeriesKey::Derived(kidx));
                    out_rows.push(row);
                }
            }
            let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
            let out_pts = values.total_points();
            self.peak_samples = self
                .peak_samples
                .max(self.samples_used.saturating_add(out_pts));
            check_sample_limit(self.peak_samples)?;
            self.samples_used = out_pts;
            return Ok(SeriesBatch {
                grid,
                keys: out_keys,
                arena: out_arena,
                values,
                histograms: None,
                keys_guaranteed_unique: true,
                all_safe_finite: all_safe,
            });
        }

        // 4. General path: handles static-collision per-step duplicate checks, histograms, and trim ops
        // while STILL reusing the precomputed match topology & `out_arena` (zero per-step `Labels` cloning!).
        let steps = grid.count;
        let mut out_keys: Vec<SeriesKey> = Vec::with_capacity(pairs.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(pairs.len());
        let mut out_hists_map: HashMap<usize, Vec<(u32, HPoint)>> = HashMap::new();
        let mut out_key_to_si: HashTable<usize> = HashTable::with_capacity(pairs.len());

        let mut step_matched_ei: Vec<bool> = vec![false; one_entries.len()];
        let mut step_out_seen: HashTable<u32> = HashTable::new();

        for step in 0..steps {
            self.check()?;
            if m.card == MatchCardinality::OneToOne {
                step_matched_ei.fill(false);
            } else {
                step_out_seen.clear();
            }
            for p in &pairs {
                let Some(mval) = batch_sample_at(many, &many_hist_map, p.mi, step) else {
                    continue;
                };
                let Some(oval) = batch_sample_at(one, &one_hist_map, p.oi, step) else {
                    continue;
                };
                let (lval, rval) = if swap { (oval, mval) } else { (mval, oval) };
                let elem =
                    vector_elem_binop(op, lval, rval, return_bool, false, pos, &mut self.annos);
                if elem.incompatible {
                    continue;
                }
                if m.card == MatchCardinality::OneToOne {
                    if step_matched_ei[p.one_entry_idx] {
                        return Err(EvalError::Execution(
                            "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)".into(),
                        ));
                    }
                    step_matched_ei[p.one_entry_idx] = true;
                } else {
                    let kb = out_arena.get(p.out_key_idx);
                    let h = hasher.hash_one(kb);
                    if step_out_seen
                        .find(h, |&prev_kidx| out_arena.get(prev_kidx) == kb)
                        .is_some()
                    {
                        return Err(EvalError::Execution(
                            "multiple matches for labels: grouping labels must ensure unique matches".into(),
                        ));
                    }
                    step_out_seen.insert_unique(h, p.out_key_idx, |&kidx| {
                        hasher.hash_one(out_arena.get(kidx))
                    });
                }
                let Some(res_val) = elem.value else {
                    continue;
                };
                let kb = out_arena.get(p.out_key_idx);
                let h = hasher.hash_one(kb);
                let out_si = if let Some(&si) = out_key_to_si.find(h, |&si| {
                    let SeriesKey::Derived(k) = out_keys[si] else {
                        return false;
                    };
                    out_arena.get(k) == kb
                }) {
                    si
                } else {
                    let si = out_keys.len();
                    out_keys.push(SeriesKey::Derived(p.out_key_idx));
                    out_rows.push(Vec::new());
                    out_key_to_si.insert_unique(h, si, |&idx| {
                        let SeriesKey::Derived(k) = out_keys[idx] else {
                            unreachable!()
                        };
                        hasher.hash_one(out_arena.get(k))
                    });
                    si
                };
                match res_val {
                    SampleValue::Float(fv) => out_rows[out_si].push((step as u32, fv)),
                    SampleValue::Histogram(nh) => {
                        out_hists_map.entry(out_si).or_default().push((
                            step as u32,
                            HPoint {
                                ts: grid.ts(step),
                                hist: *nh,
                                st: 0,
                                reset_from_prior: false,
                            },
                        ));
                    }
                }
            }
        }

        let mut out_hists: HistOverlay = out_hists_map.into_iter().collect();
        out_hists.sort_unstable_by_key(|(si, _)| *si);
        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let out = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: true,
            all_safe_finite: all_safe,
        };
        let out_pts = out.sample_count();
        self.peak_samples = self
            .peak_samples
            .max(self.samples_used.saturating_add(out_pts));
        check_sample_limit(self.peak_samples)?;
        self.samples_used = out_pts;
        Ok(out)
    }

    /// Topology-reused Set Operators (`and`, `or`, `unless`) over `SeriesBatch`.
    fn eval_batch_set_op(
        &mut self,
        op: BinOp,
        lhs: SeriesBatch,
        rhs: SeriesBatch,
        m: &VectorMatching,
        catalog: Option<&dyn CatalogView>,
    ) -> Result<SeriesBatch, EvalError> {
        let grid = lhs.grid;
        let steps = grid.count;
        match op {
            BinOp::And if lhs.is_empty() || rhs.is_empty() => return Ok(SeriesBatch::empty(grid)),
            BinOp::Unless if lhs.is_empty() => return Ok(SeriesBatch::empty(grid)),
            BinOp::Unless if rhs.is_empty() => return Ok(lhs),
            BinOp::Or if lhs.is_empty() => return Ok(rhs),
            BinOp::Or if rhs.is_empty() => return Ok(lhs),
            _ => {}
        }

        let lhs_hist_map: HashMap<usize, usize> = lhs
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();
        let rhs_hist_map: HashMap<usize, usize> = rhs
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        let (l_sig_arena, l_sigs) = build_match_sigs(&lhs, m, catalog);
        let (r_sig_arena, r_sigs) = build_match_sigs(&rhs, m, catalog);
        let hasher = foldhash::fast::RandomState::default();

        if matches!(op, BinOp::And | BinOp::Unless) {
            let mut r_table: HashTable<usize> = HashTable::with_capacity(rhs.len());
            let mut r_groups: Vec<(u32, Vec<usize>)> = Vec::with_capacity(rhs.len());
            for (ri, &sidx) in r_sigs.iter().enumerate() {
                let kb = r_sig_arena.get(sidx);
                let h = hasher.hash_one(kb);
                if let Some(&gi) = r_table.find(h, |&gi| r_sig_arena.get(r_groups[gi].0) == kb) {
                    r_groups[gi].1.push(ri);
                } else {
                    let gi = r_groups.len();
                    r_groups.push((sidx, vec![ri]));
                    r_table.insert_unique(h, gi, |&idx| {
                        hasher.hash_one(r_sig_arena.get(r_groups[idx].0))
                    });
                }
            }

            let is_and = op == BinOp::And;
            let mut out_keys = Vec::with_capacity(lhs.len());
            let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(lhs.len());
            let mut out_hists: HistOverlay = Vec::new();

            for li in 0..lhs.len() {
                let kb = l_sig_arena.get(l_sigs[li]);
                let h = hasher.hash_one(kb);
                let matched_rhs = r_table
                    .find(h, |&gi| r_sig_arena.get(r_groups[gi].0) == kb)
                    .map(|&gi| r_groups[gi].1.as_slice());

                let mut f_row = Vec::new();
                let mut h_row = Vec::new();
                match matched_rhs {
                    None if is_and => continue,
                    None => {
                        // `unless` with no matching RHS key at all -> keep entire LHS series!
                        lhs.values.for_each_present(li, |s, v| f_row.push((s, v)));
                        if let Some(&hi) = lhs_hist_map.get(&li)
                            && let Some(ov) = &lhs.histograms
                        {
                            h_row.extend(ov[hi].1.iter().cloned());
                        }
                    }
                    Some(ris) => {
                        lhs.values.for_each_present(li, |s, v| {
                            let r_present = ris
                                .iter()
                                .any(|&ri| batch_present_at(&rhs, &rhs_hist_map, ri, s as usize));
                            if r_present == is_and {
                                f_row.push((s, v));
                            }
                        });
                        if let Some(&hi) = lhs_hist_map.get(&li)
                            && let Some(ov) = &lhs.histograms
                        {
                            for &(s, ref hp) in &ov[hi].1 {
                                let r_present = ris.iter().any(|&ri| {
                                    batch_present_at(&rhs, &rhs_hist_map, ri, s as usize)
                                });
                                if r_present == is_and {
                                    h_row.push((s, hp.clone()));
                                }
                            }
                        }
                    }
                }
                if !f_row.is_empty() || !h_row.is_empty() {
                    let out_si = out_keys.len();
                    out_keys.push(lhs.keys[li]);
                    out_rows.push(f_row);
                    if !h_row.is_empty() {
                        out_hists.push((out_si, h_row));
                    }
                }
            }

            let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
            return Ok(SeriesBatch {
                grid,
                keys: out_keys,
                arena: lhs.arena,
                values,
                histograms: (!out_hists.is_empty()).then_some(out_hists),
                keys_guaranteed_unique: lhs.keys_guaranteed_unique,
                all_safe_finite: all_safe,
            });
        }

        // `BinOp::Or`: emit all LHS points, plus RHS points where no matching LHS series is present!
        let mut l_table: HashTable<usize> = HashTable::with_capacity(lhs.len());
        let mut l_groups: Vec<(u32, Vec<usize>)> = Vec::with_capacity(lhs.len());
        for (li, &sidx) in l_sigs.iter().enumerate() {
            let kb = l_sig_arena.get(sidx);
            let h = hasher.hash_one(kb);
            if let Some(&gi) = l_table.find(h, |&gi| l_sig_arena.get(l_groups[gi].0) == kb) {
                l_groups[gi].1.push(li);
            } else {
                let gi = l_groups.len();
                l_groups.push((sidx, vec![li]));
                l_table.insert_unique(h, gi, |&idx| {
                    hasher.hash_one(l_sig_arena.get(l_groups[idx].0))
                });
            }
        }

        let mut out_arena = KeyArena::with_capacity(
            lhs.arena.len() + rhs.arena.len(),
            lhs.arena.byte_len() + rhs.arena.byte_len(),
        );
        let mut out_keys = Vec::with_capacity(lhs.len() + rhs.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(lhs.len() + rhs.len());
        let mut out_hists: HistOverlay = Vec::new();

        for li in 0..lhs.len() {
            let k = match lhs.keys[li] {
                SeriesKey::Storage { .. } => lhs.keys[li],
                SeriesKey::Derived(idx) => SeriesKey::Derived(out_arena.push(lhs.arena.get(idx))),
            };
            let mut f_row = Vec::new();
            lhs.values.for_each_present(li, |s, v| f_row.push((s, v)));
            let out_si = out_keys.len();
            out_keys.push(k);
            out_rows.push(f_row);
            if let Some(&hi) = lhs_hist_map.get(&li)
                && let Some(ov) = &lhs.histograms
            {
                out_hists.push((out_si, ov[hi].1.clone()));
            }
        }

        for ri in 0..rhs.len() {
            let kb = r_sig_arena.get(r_sigs[ri]);
            let h = hasher.hash_one(kb);
            let matched_lhs = l_table
                .find(h, |&gi| l_sig_arena.get(l_groups[gi].0) == kb)
                .map(|&gi| l_groups[gi].1.as_slice());

            let mut f_row = Vec::new();
            let mut h_row = Vec::new();
            match matched_lhs {
                None => {
                    rhs.values.for_each_present(ri, |s, v| f_row.push((s, v)));
                    if let Some(&hi) = rhs_hist_map.get(&ri)
                        && let Some(ov) = &rhs.histograms
                    {
                        h_row.extend(ov[hi].1.iter().cloned());
                    }
                }
                Some(lis) => {
                    rhs.values.for_each_present(ri, |s, v| {
                        let l_present = lis
                            .iter()
                            .any(|&li| batch_present_at(&lhs, &lhs_hist_map, li, s as usize));
                        if !l_present {
                            f_row.push((s, v));
                        }
                    });
                    if let Some(&hi) = rhs_hist_map.get(&ri)
                        && let Some(ov) = &rhs.histograms
                    {
                        for &(s, ref hp) in &ov[hi].1 {
                            let l_present = lis
                                .iter()
                                .any(|&li| batch_present_at(&lhs, &lhs_hist_map, li, s as usize));
                            if !l_present {
                                h_row.push((s, hp.clone()));
                            }
                        }
                    }
                }
            }
            if !f_row.is_empty() || !h_row.is_empty() {
                let k = match rhs.keys[ri] {
                    SeriesKey::Storage { .. } => rhs.keys[ri],
                    SeriesKey::Derived(idx) => {
                        SeriesKey::Derived(out_arena.push(rhs.arena.get(idx)))
                    }
                };
                let out_si = out_keys.len();
                out_keys.push(k);
                out_rows.push(f_row);
                if !h_row.is_empty() {
                    out_hists.push((out_si, h_row));
                }
            }
        }

        let (values, all_safe) = pack_step_rows_auto(steps, &out_rows);
        let mut out = SeriesBatch {
            grid,
            keys: out_keys,
            arena: out_arena,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        };
        out.merge_same_key(catalog)?;
        Ok(out)
    }
}

#[derive(Clone, Copy)]
enum ScalarSource<'a> {
    Const(f64),
    Steps(&'a [f64]),
}

impl ScalarSource<'_> {
    #[inline]
    fn at(self, step: usize) -> f64 {
        match self {
            Self::Const(v) => v,
            Self::Steps(s) => s[step],
        }
    }
}

#[inline]
fn float_cmp(op: BinOp, l: f64, r: f64) -> bool {
    match op {
        BinOp::Eq => l == r,
        BinOp::Neq => l != r,
        BinOp::Lt => l < r,
        BinOp::Lte => l <= r,
        BinOp::Gt => l > r,
        BinOp::Gte => l >= r,
        _ => false,
    }
}

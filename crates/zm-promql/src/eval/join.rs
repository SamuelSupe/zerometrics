//! Element binary semantics, topology-reused `VectorizedHashJoin`, and bitmask `SetOp` (`and`/`or`/`unless`).
use super::{
    EvalError, Evaluator,
    batch::{
        EvalBatchOut, KeyInterner, RowAcc, SeriesBatch, hist_map_of, resolve_storage_keys_batched,
    },
    pointwise::{DENSE_BINOP_FFI_MIN, dense_arith_op, dense_scalar_arith_in_place},
};
use crate::{
    ast::{BinOp, Expr, MatchCardinality, VectorMatching},
    histogram::CounterResetHint,
    value::{
        Annotations, CatalogView, ExtractedLabels, HPoint, KeyArena, SampleValue, ScalarSource,
        SeriesKey, StepGrid, canonical_drop_name, canonical_format_prom, canonical_label,
        canonical_project, canonical_set_labels_sorted,
    },
};
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::hash::BuildHasher;
use zm_core::kernel::promql::dense_binop_vec;

struct BinOpElem {
    value: Option<SampleValue>,
    incompatible: bool,
}
#[inline]
fn keep(v: SampleValue) -> BinOpElem {
    BinOpElem {
        value: Some(v),
        incompatible: false,
    }
}
#[inline]
fn should_drop_metric_name(op: BinOp, return_bool: bool) -> bool {
    return_bool || (!op.is_comparison() && !op.is_set() && !op.is_trim())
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

fn scalar_binop(op: BinOp, l: f64, r: f64) -> f64 {
    match op {
        BinOp::Add => l + r,
        BinOp::Sub => l - r,
        BinOp::Mul => l * r,
        BinOp::Div => l / r,
        BinOp::Mod => l % r,
        BinOp::Pow => l.powf(r),
        BinOp::Atan2 => l.atan2(r),
        BinOp::BitAnd | BinOp::BitOr | BinOp::BitXor => {
            const MAX_SAFE: f64 = ((1u64 << 53) - 1) as f64;
            let ok = |x: f64| (0.0..=MAX_SAFE).contains(&x) && x.trunc() == x;
            if !ok(l) || !ok(r) {
                return f64::NAN;
            }
            match op {
                BinOp::BitAnd => (l as u64 & r as u64) as f64,
                BinOp::BitOr => (l as u64 | r as u64) as f64,
                _ => (l as u64 ^ r as u64) as f64,
            }
        }
        BinOp::Eq | BinOp::Neq | BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => {
            f64::from(float_cmp(op, l, r))
        }
        _ => f64::NAN,
    }
}

fn incompat(annos: &mut Annotations, op: BinOp, lt: &str, rt: &str, pos: usize) -> BinOpElem {
    let s = op.as_str();
    let msg = format!(
        "PromQL info: incompatible sample types encountered for binary operator {s:?}: {lt} {s} {rt}"
    );
    annos.info_at(msg, pos);
    BinOpElem {
        value: None,
        incompatible: true,
    }
}

fn vector_elem_binop(
    op: BinOp,
    lhs: SampleValue,
    rhs: SampleValue,
    ret_bool: bool,
    scalar_left: bool,
    pos: usize,
    annos: &mut Annotations,
) -> BinOpElem {
    use SampleValue::*;
    let filtered = BinOpElem {
        value: None,
        incompatible: false,
    };
    match (lhs, rhs) {
        (Float(_), Float(_)) if op.is_trim() => incompat(annos, op, "float", "float", pos),
        (Float(l), Float(r)) if !op.is_comparison() => keep(Float(scalar_binop(op, l, r))),
        (Float(l), Float(r)) => {
            let c = float_cmp(op, l, r);
            if ret_bool {
                keep(Float(f64::from(c)))
            } else if c {
                keep(Float(if scalar_left { r } else { l }))
            } else {
                filtered
            }
        }
        (Histogram(mut hl), Float(r)) => match op {
            BinOp::Mul => {
                hl.mul(r);
                keep(Histogram(hl))
            }
            BinOp::Div => {
                hl.div(r);
                keep(Histogram(hl))
            }
            BinOp::TrimUpper | BinOp::TrimLower => {
                hl.trim_buckets(r, op == BinOp::TrimUpper);
                keep(Histogram(hl))
            }
            _ => incompat(annos, op, "histogram", "float", pos),
        },
        (Float(l), Histogram(mut hr)) if op == BinOp::Mul => {
            hr.mul(l);
            keep(Histogram(hr))
        }
        (Float(_), Histogram(_)) => incompat(annos, op, "float", "histogram", pos),
        (Histogram(mut hl), Histogram(hr)) => match op {
            BinOp::Add | BinOp::Sub => {
                let is_add = op == BinOp::Add;
                let (word, sym) = if is_add {
                    ("addition", "+")
                } else {
                    ("subtraction", "-")
                };
                match if is_add { hl.add(&hr) } else { hl.sub(&hr) } {
                    Ok((rec, col)) => {
                        if col {
                            annos.warn_at(format!("PromQL warning: conflicting counter resets during histogram {word}"), pos);
                        }
                        if rec {
                            annos.info_at(format!("PromQL info: mismatched custom buckets were reconciled during {word}"), pos);
                        }
                        if !is_add {
                            hl.counter_reset_hint = CounterResetHint::GaugeType;
                        }
                        keep(Histogram(hl))
                    }
                    Err(_) => {
                        annos.warn_at(format!("PromQL warning: incompatible bucket layout encountered for binary operator {sym}"), pos);
                        BinOpElem {
                            value: None,
                            incompatible: true,
                        }
                    }
                }
            }
            BinOp::Eq | BinOp::Neq => {
                let matched = hl.prom_eq(&hr) ^ (op == BinOp::Neq);
                if ret_bool {
                    keep(Float(f64::from(matched)))
                } else if matched {
                    keep(Histogram(hl))
                } else {
                    filtered
                }
            }
            _ => incompat(annos, op, "histogram", "histogram", pos),
        },
    }
}

#[inline]
fn hist_at<'a>(
    b: &'a SeriesBatch,
    hm: &HashMap<usize, usize>,
    si: usize,
    step: usize,
) -> Option<&'a HPoint> {
    let pts = &b.histograms.as_ref()?[*hm.get(&si)?].1;
    pts.binary_search_by_key(&(step as u32), |&(s, _)| s)
        .ok()
        .map(|p| &pts[p].1)
}

#[inline]
fn batch_sample_at(
    b: &SeriesBatch,
    hm: &HashMap<usize, usize>,
    si: usize,
    step: usize,
) -> Option<SampleValue> {
    b.values
        .value_at(si, step)
        .map(SampleValue::Float)
        .or_else(|| {
            hist_at(b, hm, si, step).map(|hp| SampleValue::Histogram(Box::new(hp.hist.clone())))
        })
}

struct GroupMask {
    interner: KeyInterner,
    bits: Vec<u64>,
    words: usize,
}
impl GroupMask {
    fn build(
        b: &SeriesBatch,
        hm: &HashMap<usize, usize>,
        interner: KeyInterner,
        sigs: &[usize],
        steps: usize,
    ) -> Self {
        let words = steps.div_ceil(64).max(1);
        let mut bits = vec![0u64; interner.arena.len() * words];
        for (si, &gi) in sigs.iter().enumerate() {
            let row = &mut bits[gi * words..(gi + 1) * words];
            if b.values.dense_full_row(si).is_some() {
                row.fill(!0u64);
            } else {
                b.values
                    .for_each_present(si, |s, _| row[(s as usize) >> 6] |= 1u64 << (s & 63));
                if let Some(&hi) = hm.get(&si)
                    && let Some(ov) = &b.histograms
                {
                    ov[hi]
                        .1
                        .iter()
                        .for_each(|&(s, _)| row[(s as usize) >> 6] |= 1u64 << (s & 63));
                }
            }
        }
        Self {
            interner,
            bits,
            words,
        }
    }
    #[inline]
    fn find(&self, kb: &[u8]) -> Option<&[u64]> {
        self.interner
            .find(kb)
            .map(|gi| &self.bits[gi * self.words..(gi + 1) * self.words])
    }
}

fn push_set_filtered(
    out: &mut RowAcc,
    side: &SeriesBatch,
    hm: &HashMap<usize, usize>,
    s_arena: &KeyArena,
    s_sigs: &[usize],
    mask: Option<(&GroupMask, bool)>,
    mut oa: Option<&mut KeyArena>,
) {
    for i in 0..side.len() {
        let gbits = mask.and_then(|(gm, _)| gm.find(s_arena.get(s_sigs[i] as u32)));
        let want = mask.is_some_and(|(_, w)| w);
        if mask.is_some() && gbits.is_none() && want {
            continue;
        }
        let keep_s = |s: u32| match (mask, gbits) {
            (None, _) => true,
            (Some(_), None) => !want,
            (Some(_), Some(bits)) => (((bits[(s as usize) >> 6] >> (s & 63)) & 1) != 0) == want,
        };
        let mut fr = Vec::new();
        let mut hr = Vec::new();
        side.values.for_each_present(i, |s, v| {
            if keep_s(s) {
                fr.push((s, v));
            }
        });
        if let Some(&hi) = hm.get(&i)
            && let Some(ov) = &side.histograms
        {
            hr.extend(ov[hi].1.iter().filter(|&&(s, _)| keep_s(s)).cloned());
        }
        if !fr.is_empty() || !hr.is_empty() {
            let k = match (&mut oa, side.keys[i]) {
                (Some(a), SeriesKey::Derived(idx)) => {
                    SeriesKey::Derived(a.push(side.arena.get(idx)))
                }
                (_, k) => k,
            };
            out.push(k, fr, hr);
        }
    }
}

fn check_one_dups(
    one: &SeriesBatch,
    hm: &HashMap<usize, usize>,
    int: &KeyInterner,
    groups: &[Vec<usize>],
    swap: bool,
    catalog: Option<&dyn CatalogView>,
) -> Result<(), EvalError> {
    let mut sa = Vec::new();
    let mut sb = Vec::new();
    for (gi, members) in groups.iter().enumerate() {
        if members.len() < 2 {
            continue;
        }
        for step in 0..one.grid.count {
            let mut first = None;
            for &oi in members {
                if !one.values.is_present(oi, step) && hist_at(one, hm, oi, step).is_none() {
                    continue;
                }
                if let Some(prev) = first {
                    let mut a = canonical_format_prom(one.key_bytes(prev, catalog, &mut sa));
                    let mut b = canonical_format_prom(one.key_bytes(oi, catalog, &mut sb));
                    if a > b {
                        std::mem::swap(&mut a, &mut b);
                    }
                    let grp = canonical_format_prom(int.arena.get(gi as u32));
                    let side = if swap { "left" } else { "right" };
                    return Err(EvalError::Execution(format!(
                        "found duplicate series for the match group {grp} on the {side} hand-side of the operation: [{a}, {b}];many-to-many matching not allowed: matching labels must be unique on one side"
                    )));
                }
                first = Some(oi);
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Pair {
    mi: usize,
    oi: usize,
    kid: u32,
    ei: usize,
}

fn eval_unique_pairs(
    pairs: &[Pair],
    lhs: &SeriesBatch,
    rhs: &SeriesBatch,
    op: BinOp,
    swap: bool,
    return_bool: bool,
    acc: &mut RowAcc,
) {
    let (steps, filter_cmp) = (lhs.grid.count, op.is_comparison() && !return_bool);
    let eval_p = |p: &Pair| -> (u32, Vec<(u32, f64)>) {
        let (l_si, r_si) = if swap { (p.oi, p.mi) } else { (p.mi, p.oi) };
        // Dense SIMD `lhs op rhs` for large contiguous fully-present pure-float rows (`+ - * /`).
        // Smaller per-row slices (`< 4096`, e.g. 240 steps) skip the extra `to_vec()` + FFI hop
        // and write directly into `row` with inline LLVM-vectorized loops below.
        if !filter_cmp
            && let Some(kop) = dense_arith_op(op, false)
            && let (Some(lr), Some(rr)) = (
                lhs.values.dense_full_row(l_si),
                rhs.values.dense_full_row(r_si),
            )
            && lr.len() >= DENSE_BINOP_FFI_MIN
            && lr.len() == rr.len()
        {
            let mut out = lr.to_vec();
            dense_binop_vec(&mut out, rr, kop);
            let row = out
                .into_iter()
                .enumerate()
                .map(|(s, v)| (s as u32, v))
                .collect();
            return (p.kid, row);
        }
        let mut row = Vec::with_capacity(steps.min(256));
        let mut emit = |s: u32, lv: f64, rv: f64| {
            if !filter_cmp {
                row.push((s, scalar_binop(op, lv, rv)));
            } else if float_cmp(op, lv, rv) {
                row.push((s, lv));
            }
        };
        if let (Some(lr), Some(rr)) = (
            lhs.values.dense_full_row(l_si),
            rhs.values.dense_full_row(r_si),
        ) {
            lr.iter()
                .zip(rr)
                .enumerate()
                .for_each(|(s, (&lv, &rv))| emit(s as u32, lv, rv));
        } else {
            lhs.values.for_each_present(l_si, |s, lv| {
                if let Some(rv) = rhs.values.value_at(r_si, s as usize) {
                    emit(s, lv, rv);
                }
            });
        }
        (p.kid, row)
    };
    let res: Vec<_> = if pairs.len() >= 16 && pairs.len() * steps >= 8_192 {
        pairs.par_iter().map(eval_p).collect()
    } else {
        pairs.iter().map(eval_p).collect()
    };
    res.into_iter()
        .for_each(|(kid, row)| acc.push_f(SeriesKey::Derived(kid), row));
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
    ) -> Result<(EvalBatchOut, bool), EvalError> {
        let lhs = self.eval_expr_batch(lhs_expr, grid)?;
        let rhs = self.eval_expr_batch(rhs_expr, grid)?;
        if let (Some(ls), Some(rs)) = (lhs.as_scalar_source(), rhs.as_scalar_source()) {
            let out = match (ls, rs) {
                (ScalarSource::Const(l), ScalarSource::Const(r)) => {
                    EvalBatchOut::ConstScalar(scalar_binop(op, l, r))
                }
                _ => EvalBatchOut::StepScalar(
                    (0..grid.count)
                        .map(|s| scalar_binop(op, ls.at(s), rs.at(s)))
                        .collect(),
                ),
            };
            return Ok((out, true));
        }
        match (lhs, rhs) {
            (EvalBatchOut::Batch(lb), EvalBatchOut::Batch(rb)) => {
                let def = VectorMatching::default();
                self.eval_batch_hash_join(op, lb, rb, matching.unwrap_or(&def), return_bool, pos)
                    .map(|b| (EvalBatchOut::Batch(b), false))
            }
            (EvalBatchOut::Batch(b), s) => {
                let (res, ip) = self.eval_batch_scalar(
                    op,
                    b,
                    s.as_scalar_source().unwrap(),
                    false,
                    return_bool,
                    pos,
                )?;
                Ok((EvalBatchOut::Batch(res), ip))
            }
            (s, EvalBatchOut::Batch(b)) => {
                let (res, ip) = self.eval_batch_scalar(
                    op,
                    b,
                    s.as_scalar_source().unwrap(),
                    true,
                    return_bool,
                    pos,
                )?;
                Ok((EvalBatchOut::Batch(res), ip))
            }
            _ => unreachable!(),
        }
    }

    fn eval_batch_scalar(
        &mut self,
        op: BinOp,
        mut batch: SeriesBatch,
        scalar: ScalarSource<'_>,
        on_left: bool,
        return_bool: bool,
        pos: usize,
    ) -> Result<(SeriesBatch, bool), EvalError> {
        let (grid, drop, catalog) = (
            batch.grid,
            should_drop_metric_name(op, return_bool),
            self.db.catalog_view(),
        );
        if batch.is_pure_float() && !op.is_trim() && (!op.is_comparison() || return_bool) {
            if !dense_scalar_arith_in_place(&mut batch.values, op, scalar, on_left) {
                batch.values.map_in_place(|s, v| {
                    let c = scalar.at(s);
                    if on_left {
                        scalar_binop(op, c, v)
                    } else {
                        scalar_binop(op, v, c)
                    }
                });
            }
            batch.all_safe_finite = false;
            if drop {
                batch.drop_names_in_place();
                batch.merge_same_key(catalog)?;
            }
            return Ok((batch, true));
        }
        let hm = hist_map_of(&batch.histograms);
        let mut out = RowAcc::with_cap(batch.len());
        let ord = |a: SampleValue, b: SampleValue| if on_left { (b, a) } else { (a, b) };
        for si in 0..batch.len() {
            let mut fr = Vec::new();
            let mut hr = Vec::new();
            batch.values.for_each_present(si, |s, v| {
                let (lv, rv) = ord(
                    SampleValue::Float(v),
                    SampleValue::Float(scalar.at(s as usize)),
                );
                if let Some(SampleValue::Float(ov)) =
                    vector_elem_binop(op, lv, rv, return_bool, on_left, pos, &mut self.annos).value
                {
                    fr.push((s, ov));
                }
            });
            if let Some(&hi) = hm.get(&si)
                && let Some(ov) = &batch.histograms
            {
                for &(s, ref hp) in &ov[hi].1 {
                    let (lv, rv) = ord(
                        SampleValue::Histogram(Box::new(hp.hist.clone())),
                        SampleValue::Float(scalar.at(s as usize)),
                    );
                    match vector_elem_binop(op, lv, rv, return_bool, on_left, pos, &mut self.annos)
                        .value
                    {
                        Some(SampleValue::Float(fv)) => fr.push((s, fv)),
                        Some(SampleValue::Histogram(nh)) => {
                            hr.push((s, HPoint::at(grid.ts(s as usize), *nh)))
                        }
                        None => {}
                    }
                }
            }
            out.push(batch.keys[si], fr, hr);
        }
        let unique = batch.is_pure_float() && !op.is_trim() && batch.keys_guaranteed_unique;
        let mut res = out.finish(grid, batch.arena, unique);
        if drop {
            res.drop_names_in_place();
            res.merge_same_key(catalog)?;
        }
        Ok((res, false))
    }

    fn eval_batch_hash_join(
        &mut self,
        op: BinOp,
        lhs: SeriesBatch,
        rhs: SeriesBatch,
        m: &VectorMatching,
        return_bool: bool,
        pos: usize,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, catalog) = (lhs.grid, self.db.catalog_view());
        if op.is_set() {
            return self.eval_batch_set_op(op, lhs, rhs, m, catalog);
        }
        let swap = m.card == MatchCardinality::OneToMany;
        let (many, one) = if swap { (&rhs, &lhs) } else { (&lhs, &rhs) };
        if one.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }

        let (one_hm, many_hm) = (hist_map_of(&one.histograms), hist_map_of(&many.histograms));
        let ((one_int, one_sigs), many_proj) =
            if !many.is_empty() && one.len().saturating_add(many.len()) >= 4_096 {
                let (r_one, r_many) = rayon::join(
                    || one.project_keys(&m.matching_labels, !m.on, catalog),
                    || many.project_keys(&m.matching_labels, !m.on, catalog),
                );
                (r_one?, Some(r_many?))
            } else {
                (one.project_keys(&m.matching_labels, !m.on, catalog)?, None)
            };
        let mut one_groups: Vec<Vec<usize>> = vec![Vec::new(); one_int.arena.len()];
        one_sigs
            .iter()
            .enumerate()
            .for_each(|(oi, &gi)| one_groups[gi].push(oi));

        // B5: validate `one` duplicates even when `many` is empty.
        check_one_dups(one, &one_hm, &one_int, &one_groups, swap, catalog)?;
        if many.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }

        let (many_int, many_sigs) = match many_proj {
            Some(p) => p,
            None => many.project_keys(&m.matching_labels, !m.on, catalog)?,
        };
        let m_groups = many_int.arena.len();
        let mgi_to_ei: Vec<Option<usize>> = if m_groups >= 2_048 {
            (0..m_groups)
                .into_par_iter()
                .map(|mgi| one_int.find(many_int.arena.get(mgi as u32)))
                .collect()
        } else {
            (0..m_groups)
                .map(|mgi| one_int.find(many_int.arena.get(mgi as u32)))
                .collect()
        };
        let mut raw_matches = Vec::with_capacity(many.len());
        let mut matched_many = vec![false; many.len()];
        for (mi, &mgi) in many_sigs.iter().enumerate() {
            if let Some(ei) = mgi_to_ei[mgi] {
                matched_many[mi] = true;
                raw_matches.extend(one_groups[ei].iter().map(|&oi| (mi, oi, ei)));
            }
        }
        if raw_matches.is_empty() {
            return Ok(SeriesBatch::empty(grid));
        }

        let drop_name = should_drop_metric_name(op, return_bool);
        let has_inc = m.card != MatchCardinality::OneToOne && !m.include.is_empty();
        // Pre-sort and deduplicate included labels (last occurrence wins, matching sequential overwrite).
        let sorted_inc: Vec<(&[u8], usize)> = if has_inc {
            let mut v: Vec<(&[u8], usize)> = m
                .include
                .iter()
                .enumerate()
                .map(|(col, inc)| (inc.as_bytes(), col))
                .collect();
            v.sort_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(&b.1)));
            let mut deduped: Vec<(&[u8], usize)> = Vec::with_capacity(v.len());
            for item in v {
                if let Some(last) = deduped.last_mut()
                    && last.0 == item.0
                {
                    *last = item;
                } else {
                    deduped.push(item);
                }
            }
            deduped
        } else {
            Vec::new()
        };
        let mut one_inc = ExtractedLabels::default();
        let mut one_st_row = Vec::new();
        if has_inc && let Some(cat) = catalog {
            let mut ids = Vec::new();
            one_st_row.resize(one.len(), u32::MAX);
            for (oi, &k) in one.keys.iter().enumerate() {
                if let SeriesKey::Storage { id, .. } = k {
                    one_st_row[oi] = ids.len() as u32;
                    ids.push(id);
                }
            }
            if !ids.is_empty() {
                let names: Vec<&str> = m.include.iter().map(String::as_str).collect();
                cat.extract_labels_batch(&ids, &names, &mut one_inc);
            }
        }

        let mut many_arena = KeyArena::with_capacity(raw_matches.len(), raw_matches.len() * 64);
        let mut many_res = vec![u32::MAX; many.len()];
        let mut many_st = Vec::new();
        let mut sa = Vec::new();
        for (mi, &matched) in matched_many.iter().enumerate() {
            if !matched {
                continue;
            }
            match many.keys[mi] {
                SeriesKey::Derived(idx) => {
                    let kb = many.arena.get(idx);
                    many_res[mi] = if drop_name {
                        sa.clear();
                        canonical_drop_name(kb, &mut sa);
                        many_arena.push(&sa)
                    } else {
                        many_arena.push(kb)
                    };
                }
                SeriesKey::Storage { id, drop_name: dr } => many_st.push((mi, id, drop_name || dr)),
            }
        }
        resolve_storage_keys_batched(&many_st, catalog, &mut many_arena, &mut many_res);

        #[allow(clippy::too_many_arguments)]
        fn build_out_key<'k>(
            m: &'k VectorMatching,
            has_inc: bool,
            sorted_inc: &[(&'k [u8], usize)],
            many_arena: &KeyArena,
            many_res: &[u32],
            one: &'k SeriesBatch,
            one_inc: &'k ExtractedLabels,
            one_st_row: &[u32],
            mi: usize,
            oi: usize,
            out_buf: &mut Vec<u8>,
            ups: &mut Vec<(&'k [u8], &'k [u8])>,
        ) {
            let base = many_arena.get(many_res[mi]);
            out_buf.clear();
            if m.card == MatchCardinality::OneToOne {
                canonical_project(base, &m.matching_labels, !m.on, false, out_buf);
            } else if !has_inc {
                out_buf.extend_from_slice(base);
            } else {
                ups.clear();
                for &(inc_b, col) in sorted_inc {
                    let vb: &'k [u8] = match one.keys[oi] {
                        SeriesKey::Storage {
                            drop_name: true, ..
                        } if matches!(inc_b, b"__name__" | b"__type__" | b"__unit__") => &[],
                        SeriesKey::Storage { .. } => {
                            one_inc.val_bytes(one_inc.get(one_st_row[oi] as usize, col))
                        }
                        SeriesKey::Derived(didx) => {
                            let inc = m.include[col].as_str();
                            canonical_label(one.arena.get(didx), inc).as_bytes()
                        }
                    };
                    ups.push((inc_b, vb));
                }
                canonical_set_labels_sorted(base, ups, out_buf);
            }
        }

        let mut one_cnt = vec![0u32; one_groups.len()];
        let (out_arena, out_cnt, pairs) = if raw_matches.len() >= 2_048 {
            let hasher = foldhash::fast::RandomState::default();
            let chunk_sz =
                (raw_matches.len() / rayon::current_num_threads().max(1)).clamp(512, 4_096);
            let chunks: Vec<(KeyArena, Vec<u64>)> = raw_matches
                .par_chunks(chunk_sz)
                .map(|ch| {
                    let mut ka = KeyArena::with_capacity(ch.len(), ch.len() * 64);
                    let mut hs = Vec::with_capacity(ch.len());
                    let mut buf = Vec::with_capacity(128);
                    let mut ups = Vec::with_capacity(sorted_inc.len());
                    for &(mi, oi, _) in ch {
                        build_out_key(
                            m,
                            has_inc,
                            &sorted_inc,
                            &many_arena,
                            &many_res,
                            one,
                            &one_inc,
                            &one_st_row,
                            mi,
                            oi,
                            &mut buf,
                            &mut ups,
                        );
                        hs.push(hasher.hash_one(&buf));
                        ka.push(&buf);
                    }
                    (ka, hs)
                })
                .collect();
            let total_bytes: usize = chunks.iter().map(|(a, _)| a.byte_len()).sum();
            let mut arena = KeyArena::with_capacity(raw_matches.len(), total_bytes);
            let mut all_hashes = Vec::with_capacity(raw_matches.len());
            for (ka, hs) in &chunks {
                arena.append_arena(ka);
                all_hashes.extend_from_slice(hs);
            }
            let mut tbl = HashTable::<usize>::with_capacity(raw_matches.len());
            let mut out_cnt = vec![0u32; raw_matches.len()];
            let mut pairs = Vec::with_capacity(raw_matches.len());
            for (i, &(mi, oi, ei)) in raw_matches.iter().enumerate() {
                one_cnt[ei] += 1;
                let h = all_hashes[i];
                let kb = arena.get(i as u32);
                let kid = if let Some(&existing) = tbl.find(h, |&p| arena.get(p as u32) == kb) {
                    out_cnt[existing] += 1;
                    existing
                } else {
                    tbl.insert_unique(h, i, |&p| all_hashes[p]);
                    out_cnt[i] = 1;
                    i
                };
                pairs.push(Pair {
                    mi,
                    oi,
                    kid: kid as u32,
                    ei,
                });
            }
            (arena, out_cnt, pairs)
        } else {
            let mut out_int = KeyInterner::with_capacity(raw_matches.len(), raw_matches.len() * 64);
            let mut out_cnt = Vec::with_capacity(raw_matches.len());
            let mut pairs = Vec::with_capacity(raw_matches.len());
            let mut ups = Vec::with_capacity(sorted_inc.len());
            for (mi, oi, ei) in raw_matches {
                one_cnt[ei] += 1;
                build_out_key(
                    m,
                    has_inc,
                    &sorted_inc,
                    &many_arena,
                    &many_res,
                    one,
                    &one_inc,
                    &one_st_row,
                    mi,
                    oi,
                    &mut sa,
                    &mut ups,
                );
                let (kid, is_new) = out_int.intern(&sa);
                if is_new {
                    out_cnt.push(1);
                } else {
                    out_cnt[kid] += 1;
                }
                pairs.push(Pair {
                    mi,
                    oi,
                    kid: kid as u32,
                    ei,
                });
            }
            (out_int.arena, out_cnt, pairs)
        };

        let pure_float = lhs.is_pure_float() && rhs.is_pure_float() && !op.is_trim();
        let (mut unique, mut general) = (Vec::new(), Vec::new());
        if pure_float {
            unique.reserve(pairs.len());
            for p in pairs {
                if out_cnt[p.kid as usize] == 1
                    && (m.card != MatchCardinality::OneToOne || one_cnt[p.ei] == 1)
                {
                    unique.push(p);
                } else {
                    general.push(p);
                }
            }
        } else {
            general = pairs;
        }

        let mut acc = RowAcc::with_cap(unique.len() + general.len());
        if !unique.is_empty() {
            eval_unique_pairs(&unique, &lhs, &rhs, op, swap, return_bool, &mut acc);
        }
        if !general.is_empty() {
            let one_to_one = m.card == MatchCardinality::OneToOne;
            let mut kid_row = vec![u32::MAX; out_arena.len()];
            let mut seen = vec![
                0u32;
                if one_to_one {
                    one_groups.len()
                } else {
                    out_arena.len()
                }
            ];
            let mut hmap: HashMap<usize, Vec<(u32, HPoint)>> = HashMap::new();
            for step in 0..grid.count {
                self.check()?;
                let stamp = (step as u32) + 1;
                for p in &general {
                    let (Some(mv), Some(ov)) = (
                        batch_sample_at(many, &many_hm, p.mi, step),
                        batch_sample_at(one, &one_hm, p.oi, step),
                    ) else {
                        continue;
                    };
                    let (lv, rv) = if swap { (ov, mv) } else { (mv, ov) };
                    let elem =
                        vector_elem_binop(op, lv, rv, return_bool, false, pos, &mut self.annos);
                    if elem.incompatible {
                        continue;
                    }
                    let sl = if one_to_one { p.ei } else { p.kid as usize };
                    if seen[sl] == stamp {
                        let msg = if one_to_one {
                            "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)"
                        } else {
                            "multiple matches for labels: grouping labels must ensure unique matches"
                        };
                        return Err(EvalError::Execution(msg.into()));
                    }
                    seen[sl] = stamp;
                    let Some(res) = elem.value else { continue };
                    let osi = match kid_row[p.kid as usize] {
                        u32::MAX => {
                            let idx = acc.keys.len();
                            kid_row[p.kid as usize] = idx as u32;
                            acc.keys.push(SeriesKey::Derived(p.kid));
                            acc.rows.push(Vec::new());
                            idx
                        }
                        idx => idx as usize,
                    };
                    match res {
                        SampleValue::Float(fv) => acc.rows[osi].push((step as u32, fv)),
                        SampleValue::Histogram(nh) => hmap
                            .entry(osi)
                            .or_default()
                            .push((step as u32, HPoint::at(grid.ts(step), *nh))),
                    }
                }
            }
            acc.hists = hmap.into_iter().collect();
            acc.hists.sort_unstable_by_key(|(si, _)| *si);
        }
        Ok(acc.finish(grid, out_arena, true))
    }

    fn eval_batch_set_op(
        &mut self,
        op: BinOp,
        lhs: SeriesBatch,
        rhs: SeriesBatch,
        m: &VectorMatching,
        catalog: Option<&dyn CatalogView>,
    ) -> Result<SeriesBatch, EvalError> {
        let (grid, steps) = (lhs.grid, lhs.grid.count);
        match op {
            BinOp::And if lhs.is_empty() || rhs.is_empty() => return Ok(SeriesBatch::empty(grid)),
            BinOp::Unless if lhs.is_empty() => return Ok(SeriesBatch::empty(grid)),
            BinOp::Unless | BinOp::Or if rhs.is_empty() => return Ok(lhs),
            BinOp::Or if lhs.is_empty() => return Ok(rhs),
            _ => {}
        }
        let (l_hm, r_hm) = (hist_map_of(&lhs.histograms), hist_map_of(&rhs.histograms));
        let (l_int, l_sigs) = lhs.project_keys(&m.matching_labels, !m.on, catalog)?;
        let (r_int, r_sigs) = rhs.project_keys(&m.matching_labels, !m.on, catalog)?;
        if matches!(op, BinOp::And | BinOp::Unless) {
            let r_mask = GroupMask::build(&rhs, &r_hm, r_int, &r_sigs, steps);
            let mut out = RowAcc::with_cap(lhs.len());
            push_set_filtered(
                &mut out,
                &lhs,
                &l_hm,
                &l_int.arena,
                &l_sigs,
                Some((&r_mask, op == BinOp::And)),
                None,
            );
            return Ok(out.finish(grid, lhs.arena, lhs.keys_guaranteed_unique));
        }
        let l_mask = GroupMask::build(&lhs, &l_hm, l_int, &l_sigs, steps);
        let mut out_arena = KeyArena::with_capacity(
            lhs.arena.len() + rhs.arena.len(),
            lhs.arena.byte_len() + rhs.arena.byte_len(),
        );
        let mut out = RowAcc::with_cap(lhs.len() + rhs.len());
        push_set_filtered(
            &mut out,
            &lhs,
            &l_hm,
            &l_mask.interner.arena,
            &l_sigs,
            None,
            Some(&mut out_arena),
        );
        push_set_filtered(
            &mut out,
            &rhs,
            &r_hm,
            &r_int.arena,
            &r_sigs,
            Some((&l_mask, false)),
            Some(&mut out_arena),
        );
        let mut batch = out.finish(grid, out_arena, false);
        batch.merge_same_key(catalog)?;
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::BatchValues;

    fn batch(values: BatchValues, n: usize, steps: usize) -> SeriesBatch {
        let mut arena = KeyArena::with_capacity(n, 0);
        let keys = (0..n)
            .map(|_| SeriesKey::Derived(arena.push(&[])))
            .collect();
        SeriesBatch {
            grid: StepGrid::range(0, (steps as i64 - 1) * 1000, 1000),
            keys,
            arena,
            values,
            histograms: None,
            keys_guaranteed_unique: true,
            all_safe_finite: false,
        }
    }

    #[test]
    fn dense_vector_vector_arith_matches_scalar_binop_bit_for_bit() {
        let edge = [
            0.0,
            -0.0,
            1.5,
            -3.25,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_beef),
            1e308,
            -1e-310,
            7.0,
        ];
        for steps in [5usize, 16, 61] {
            let n = 4;
            let lv: Vec<f64> = (0..n * steps).map(|i| edge[i % edge.len()]).collect();
            let rv: Vec<f64> = (0..n * steps)
                .map(|i| edge[(i * 5 + 3) % edge.len()] * 0.75)
                .collect();
            let mut present = vec![0u64; (n * steps).div_ceil(64)];
            (0..n * steps)
                .filter(|i| i % 4 != 1)
                .for_each(|i| present[i >> 6] |= 1 << (i & 63));
            let lhs = batch(
                BatchValues::Dense {
                    vals: lv.clone(),
                    present: Vec::new(),
                    steps,
                },
                n,
                steps,
            );
            for rhs_present in [Vec::new(), present] {
                let rhs = batch(
                    BatchValues::Dense {
                        vals: rv.clone(),
                        present: rhs_present.clone(),
                        steps,
                    },
                    n,
                    steps,
                );
                for op in [
                    BinOp::Add,
                    BinOp::Sub,
                    BinOp::Mul,
                    BinOp::Div,
                    BinOp::Mod,
                    BinOp::Lt,
                ] {
                    for swap in [false, true] {
                        for return_bool in [false, true] {
                            let pairs: Vec<Pair> = (0..n)
                                .map(|i| Pair {
                                    mi: i,
                                    oi: (i + 1) % n,
                                    kid: i as u32,
                                    ei: i,
                                })
                                .collect();
                            let mut acc = RowAcc::with_cap(n);
                            eval_unique_pairs(&pairs, &lhs, &rhs, op, swap, return_bool, &mut acc);
                            let filter_cmp = op.is_comparison() && !return_bool;
                            let got_rows: HashMap<u32, &Vec<(u32, f64)>> = acc
                                .keys
                                .iter()
                                .zip(&acc.rows)
                                .map(|(k, r)| match k {
                                    SeriesKey::Derived(id) => (*id, r),
                                    SeriesKey::Storage { .. } => unreachable!(),
                                })
                                .collect();
                            for p in &pairs {
                                let (l_si, r_si) = if swap { (p.oi, p.mi) } else { (p.mi, p.oi) };
                                let mut want = Vec::new();
                                for s in 0..steps {
                                    let r_ok = rhs_present.is_empty() || {
                                        let idx = r_si * steps + s;
                                        (rhs_present[idx >> 6] >> (idx & 63)) & 1 != 0
                                    };
                                    if !r_ok {
                                        continue;
                                    }
                                    let (l, r) = (lv[l_si * steps + s], rv[r_si * steps + s]);
                                    if !filter_cmp {
                                        want.push((s as u32, scalar_binop(op, l, r).to_bits()));
                                    } else if float_cmp(op, l, r) {
                                        want.push((s as u32, l.to_bits()));
                                    }
                                }
                                let got: Vec<(u32, u64)> = got_rows
                                    .get(&p.kid)
                                    .map(|r| r.iter().map(|&(s, v)| (s, v.to_bits())).collect())
                                    .unwrap_or_default();
                                assert_eq!(
                                    got, want,
                                    "{op:?} steps={steps} swap={swap} bool={return_bool}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

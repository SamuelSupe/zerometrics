//! Binary expression evaluation (scalar-scalar, vector-scalar, vector-vector matching, set ops, histograms).
use super::{EvalError, Evaluator, ensure_unique_labels};
use crate::{
    ast::{BinOp, MatchCardinality, VectorMatching},
    histogram::CounterResetHint,
    value::{Annotations, EvalValue, Labels, Sample, SampleValue},
};
use hashbrown::HashMap;

pub(super) struct BinOpElem {
    pub(super) value: Option<SampleValue>,
    /// True when the operation failed due to incompatible types or bucket schemas
    /// (matching Prometheus `vectorElemBinop` returning a non-nil `err`, which skips duplicate checks).
    pub(super) incompatible: bool,
}

impl BinOpElem {
    fn keep(v: SampleValue) -> Self {
        Self {
            value: Some(v),
            incompatible: false,
        }
    }
    fn filtered() -> Self {
        Self {
            value: None,
            incompatible: false,
        }
    }
    fn incompatible() -> Self {
        Self {
            value: None,
            incompatible: true,
        }
    }
}

impl<'a> Evaluator<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval_binary(
        &mut self,
        op: BinOp,
        lhs: EvalValue,
        rhs: EvalValue,
        matching: Option<&VectorMatching>,
        return_bool: bool,
        ts: i64,
        bin_pos: usize,
    ) -> Result<EvalValue, EvalError> {
        match (lhs, rhs) {
            (EvalValue::Scalar(_, l), EvalValue::Scalar(_, r)) => {
                Ok(EvalValue::Scalar(ts, scalar_binop(op, l, r)))
            }
            (EvalValue::Vector(lv), EvalValue::Scalar(_, r)) => {
                let mut out = Vec::with_capacity(lv.len());
                let drop = should_drop_metric_name(op, return_bool);
                for s in lv {
                    if let Some(val) = vector_elem_binop(
                        op,
                        s.value,
                        SampleValue::Float(r),
                        return_bool,
                        false,
                        bin_pos,
                        &mut self.annos,
                    )
                    .value
                    {
                        let metric = if drop { s.metric.drop_name() } else { s.metric };
                        out.push(Sample {
                            metric,
                            ts,
                            sample_ts: ts,
                            value: val,
                        });
                    }
                }
                if drop {
                    ensure_unique_labels(&out)?;
                }
                Ok(EvalValue::Vector(out))
            }
            (EvalValue::Scalar(_, l), EvalValue::Vector(rv)) => {
                let mut out = Vec::with_capacity(rv.len());
                let drop = should_drop_metric_name(op, return_bool);
                for s in rv {
                    if let Some(val) = vector_elem_binop(
                        op,
                        SampleValue::Float(l),
                        s.value,
                        return_bool,
                        true,
                        bin_pos,
                        &mut self.annos,
                    )
                    .value
                    {
                        let metric = if drop { s.metric.drop_name() } else { s.metric };
                        out.push(Sample {
                            metric,
                            ts,
                            sample_ts: ts,
                            value: val,
                        });
                    }
                }
                if drop {
                    ensure_unique_labels(&out)?;
                }
                Ok(EvalValue::Vector(out))
            }
            (EvalValue::Vector(lv), EvalValue::Vector(rv)) => {
                let default_m = VectorMatching::default();
                let m = matching.unwrap_or(&default_m);
                self.vector_vector_binop(op, lv, rv, m, return_bool, ts, bin_pos)
            }
            _ => Err(EvalError::Execution(
                "invalid types in binary expression".into(),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn vector_vector_binop(
        &mut self,
        op: BinOp,
        lv: Vec<Sample>,
        rv: Vec<Sample>,
        m: &VectorMatching,
        return_bool: bool,
        ts: i64,
        bin_pos: usize,
    ) -> Result<EvalValue, EvalError> {
        let sig = |lbls: &Labels| -> Labels {
            if m.on {
                lbls.keep_labels(&m.matching_labels)
            } else {
                lbls.drop_labels(&m.matching_labels, true)
            }
        };

        // Set operators: and, or, unless
        if op.is_set() {
            let mut right_sigs: HashMap<Labels, ()> = HashMap::new();
            for r in &rv {
                right_sigs.insert(sig(&r.metric), ());
            }
            let mut out = Vec::new();
            match op {
                BinOp::And => {
                    for mut l in lv {
                        if right_sigs.contains_key(&sig(&l.metric)) {
                            l.ts = ts;
                            out.push(l);
                        }
                    }
                }
                BinOp::Unless => {
                    for mut l in lv {
                        if !right_sigs.contains_key(&sig(&l.metric)) {
                            l.ts = ts;
                            out.push(l);
                        }
                    }
                }
                BinOp::Or => {
                    let mut left_sigs: HashMap<Labels, ()> = HashMap::new();
                    for mut l in lv {
                        left_sigs.insert(sig(&l.metric), ());
                        l.ts = ts;
                        out.push(l);
                    }
                    for mut r in rv {
                        if !left_sigs.contains_key(&sig(&r.metric)) {
                            r.ts = ts;
                            out.push(r);
                        }
                    }
                }
                _ => unreachable!(),
            }
            return Ok(EvalValue::Vector(out));
        }

        // One-to-one, Many-to-one (group_left), One-to-many (group_right)
        let swap = m.card == MatchCardinality::OneToMany;
        let (many_side, one_side) = if swap { (rv, lv) } else { (lv, rv) };
        let mut one_map: HashMap<Labels, Sample> = HashMap::with_capacity(one_side.len());
        for s in one_side {
            let k = sig(&s.metric);
            if let Some(prev) = one_map.get(&k) {
                let side = if swap { "left" } else { "right" };
                let mut a = prev.metric.format_prom();
                let mut b = s.metric.format_prom();
                if a > b {
                    std::mem::swap(&mut a, &mut b);
                }
                return Err(EvalError::Execution(format!(
                    "found duplicate series for the match group {} on the {side} hand-side of the operation: [{a}, {b}];many-to-many matching not allowed: matching labels must be unique on one side",
                    k.format_prom()
                )));
            }
            one_map.insert(k, s);
        }

        let mut matched_keys: HashMap<Labels, ()> = HashMap::new();
        let mut out_metrics: HashMap<Labels, ()> = HashMap::new();
        let mut out = Vec::new();
        let drop_name = should_drop_metric_name(op, return_bool);

        for ms in many_side {
            let k = sig(&ms.metric);
            let Some(os) = one_map.get(&k) else {
                continue;
            };
            let (lval, rval) = if swap {
                (os.value.clone(), ms.value.clone())
            } else {
                (ms.value.clone(), os.value.clone())
            };
            // Matches Prometheus `engine.go:4209-4253`: evaluate op first; skip duplicate checks
            // only on incompatible-type/schema errors, NOT when a comparison filter evaluates false.
            let elem =
                vector_elem_binop(op, lval, rval, return_bool, false, bin_pos, &mut self.annos);
            if elem.incompatible {
                continue;
            }
            let result_metric = if m.card == MatchCardinality::OneToOne {
                if matched_keys.insert(k, ()).is_some() {
                    return Err(EvalError::Execution(
                        "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)".into(),
                    ));
                }
                let base = if drop_name {
                    ms.metric.drop_name()
                } else {
                    ms.metric.clone()
                };
                if m.on {
                    base.keep_labels(&m.matching_labels)
                } else {
                    base.drop_labels(&m.matching_labels, false)
                }
            } else {
                let mut base = if drop_name {
                    ms.metric.drop_name()
                } else {
                    ms.metric.clone()
                };
                for inc in &m.include {
                    let v = os.metric.get(inc);
                    base.set(inc.clone(), v.to_owned());
                }
                if out_metrics.insert(base.clone(), ()).is_some() {
                    return Err(EvalError::Execution(
                        "multiple matches for labels: grouping labels must ensure unique matches"
                            .into(),
                    ));
                }
                base
            };
            let Some(res_val) = elem.value else {
                continue;
            };
            out.push(Sample {
                metric: result_metric,
                ts,
                sample_ts: ts,
                value: res_val,
            });
        }
        Ok(EvalValue::Vector(out))
    }
}

pub(super) fn should_drop_metric_name(op: BinOp, return_bool: bool) -> bool {
    return_bool || !op.is_comparison() && !op.is_set() && !op.is_trim()
}

fn bitwise_binop(op: BinOp, lhs: f64, rhs: f64) -> f64 {
    const MAX_SAFE_INT: f64 = ((1u64 << 53) - 1) as f64;
    if lhs < 0.0
        || rhs < 0.0
        || lhs > MAX_SAFE_INT
        || rhs > MAX_SAFE_INT
        || lhs.is_nan()
        || rhs.is_nan()
        || lhs.trunc() != lhs
        || rhs.trunc() != rhs
    {
        return f64::NAN;
    }
    let (l, r) = (lhs as u64, rhs as u64);
    match op {
        BinOp::BitAnd => (l & r) as f64,
        BinOp::BitOr => (l | r) as f64,
        BinOp::BitXor => (l ^ r) as f64,
        _ => unreachable!(),
    }
}

pub(super) fn scalar_binop(op: BinOp, lhs: f64, rhs: f64) -> f64 {
    match op {
        BinOp::Add => lhs + rhs,
        BinOp::Sub => lhs - rhs,
        BinOp::Mul => lhs * rhs,
        BinOp::Div => lhs / rhs,
        BinOp::Mod => lhs % rhs,
        BinOp::Pow => lhs.powf(rhs),
        BinOp::Atan2 => lhs.atan2(rhs),
        BinOp::BitAnd | BinOp::BitOr | BinOp::BitXor => bitwise_binop(op, lhs, rhs),
        BinOp::Eq => f64::from(lhs == rhs),
        BinOp::Neq => f64::from(lhs != rhs),
        BinOp::Lt => f64::from(lhs < rhs),
        BinOp::Lte => f64::from(lhs <= rhs),
        BinOp::Gt => f64::from(lhs > rhs),
        BinOp::Gte => f64::from(lhs >= rhs),
        _ => f64::NAN,
    }
}

pub(super) fn vector_elem_binop(
    op: BinOp,
    lhs: SampleValue,
    rhs: SampleValue,
    return_bool: bool,
    scalar_on_left: bool,
    bin_pos: usize,
    annos: &mut Annotations,
) -> BinOpElem {
    match (lhs, rhs) {
        (SampleValue::Float(l), SampleValue::Float(r)) => {
            if op.is_trim() {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: float {s} float"
                    ),
                    bin_pos,
                );
                return BinOpElem::incompatible();
            }
            if op.is_comparison() {
                let cmp = match op {
                    BinOp::Eq => l == r,
                    BinOp::Neq => l != r,
                    BinOp::Lt => l < r,
                    BinOp::Lte => l <= r,
                    BinOp::Gt => l > r,
                    BinOp::Gte => l >= r,
                    _ => false,
                };
                if return_bool {
                    BinOpElem::keep(SampleValue::Float(f64::from(cmp)))
                } else if cmp {
                    // When comparing `scalar < vector`, Prometheus keeps the VECTOR element's value `r`.
                    BinOpElem::keep(SampleValue::Float(if scalar_on_left { r } else { l }))
                } else {
                    BinOpElem::filtered()
                }
            } else {
                BinOpElem::keep(SampleValue::Float(scalar_binop(op, l, r)))
            }
        }
        (SampleValue::Histogram(mut hl), SampleValue::Float(r)) => match op {
            BinOp::Mul => {
                hl.mul(r);
                BinOpElem::keep(SampleValue::Histogram(hl))
            }
            BinOp::Div => {
                hl.div(r);
                BinOpElem::keep(SampleValue::Histogram(hl))
            }
            BinOp::TrimUpper => {
                hl.trim_buckets(r, true);
                BinOpElem::keep(SampleValue::Histogram(hl))
            }
            BinOp::TrimLower => {
                hl.trim_buckets(r, false);
                BinOpElem::keep(SampleValue::Histogram(hl))
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: histogram {s} float"
                    ),
                    bin_pos,
                );
                BinOpElem::incompatible()
            }
        },
        (SampleValue::Float(l), SampleValue::Histogram(mut hr)) => match op {
            BinOp::Mul => {
                hr.mul(l);
                BinOpElem::keep(SampleValue::Histogram(hr))
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: float {s} histogram"
                    ),
                    bin_pos,
                );
                BinOpElem::incompatible()
            }
        },
        (SampleValue::Histogram(mut hl), SampleValue::Histogram(hr)) => match op {
            BinOp::Add => match hl.add(&hr) {
                Ok((reconciled, collision)) => {
                    if collision {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram addition",
                            bin_pos,
                        );
                    }
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during addition",
                            bin_pos,
                        );
                    }
                    BinOpElem::keep(SampleValue::Histogram(hl))
                }
                Err(_) => {
                    annos.warn_at(
                        "PromQL warning: incompatible bucket layout encountered for binary operator +",
                        bin_pos,
                    );
                    BinOpElem::incompatible()
                }
            },
            BinOp::Sub => match hl.sub(&hr) {
                Ok((reconciled, collision)) => {
                    if collision {
                        annos.warn_at(
                            "PromQL warning: conflicting counter resets during histogram subtraction",
                            bin_pos,
                        );
                    }
                    if reconciled {
                        annos.info_at(
                            "PromQL info: mismatched custom buckets were reconciled during subtraction",
                            bin_pos,
                        );
                    }
                    hl.counter_reset_hint = CounterResetHint::GaugeType;
                    BinOpElem::keep(SampleValue::Histogram(hl))
                }
                Err(_) => {
                    annos.warn_at(
                        "PromQL warning: incompatible bucket layout encountered for binary operator -",
                        bin_pos,
                    );
                    BinOpElem::incompatible()
                }
            },
            BinOp::Div => {
                annos.info_at(
                    "PromQL info: incompatible sample types encountered for binary operator \"/\": histogram / histogram",
                    bin_pos,
                );
                BinOpElem::incompatible()
            }
            BinOp::Eq => {
                let eq = hl.prom_eq(&hr);
                if return_bool {
                    BinOpElem::keep(SampleValue::Float(f64::from(eq)))
                } else if eq {
                    BinOpElem::keep(SampleValue::Histogram(hl))
                } else {
                    BinOpElem::filtered()
                }
            }
            BinOp::Neq => {
                let neq = !hl.prom_eq(&hr);
                if return_bool {
                    BinOpElem::keep(SampleValue::Float(f64::from(neq)))
                } else if neq {
                    BinOpElem::keep(SampleValue::Histogram(hl))
                } else {
                    BinOpElem::filtered()
                }
            }
            _ => {
                let s = op.as_str();
                annos.info_at(
                    format!(
                        "PromQL info: incompatible sample types encountered for binary operator {s:?}: histogram {s} histogram"
                    ),
                    bin_pos,
                );
                BinOpElem::incompatible()
            }
        },
    }
}

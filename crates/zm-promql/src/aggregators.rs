//! Shared Prometheus 3.17.0 aggregation math helpers (Neumaier/Kahan addition,
//! overflow-safe incremental mean, Welford variance, O(n) quickselect quantile, and k validation).
use crate::value::{Annotations, format_go_g};
use anyhow::{Result, bail};

pub(crate) const MAX_INT64_F64: f64 = 9_223_372_036_854_775_808.0;
#[inline]
pub fn kahan_add(sum: &mut f64, c: &mut f64, inc: f64) {
    let t = *sum + inc;
    if t.is_infinite() || sum.is_infinite() || inc.is_infinite() {
        (*sum, *c) = (t, 0.0);
        return;
    }
    let big = sum.abs() >= inc.abs();
    *c += (if big { *sum } else { inc } - t) + if big { inc } else { *sum };
    *sum = t;
}
#[derive(Default, Clone, Copy)]
pub(crate) struct AvgAcc {
    pub sum: f64,
    pub c: f64,
    pub inc: bool,
    pub count: u32,
}
impl AvgAcc {
    pub fn push(&mut self, v: f64) {
        self.count += 1;
        if self.count == 1 {
            return (self.sum, self.c) = (v, 0.0);
        }
        let (pn, n) = ((self.count - 1) as f64, self.count as f64);
        if !self.inc {
            let (mut nv, mut nc) = (self.sum, self.c);
            kahan_add(&mut nv, &mut nc, v);
            if !nv.is_infinite() || v.is_infinite() {
                (self.sum, self.c) = (nv, nc);
                return;
            }
            (self.inc, self.sum, self.c) = (true, self.sum / pn, self.c / pn);
        }
        if v.is_infinite() {
            (self.sum, self.c) = (self.sum + v, 0.0);
        } else {
            let q = pn / n;
            (self.sum, self.c) = (self.sum * q, self.c * q);
            kahan_add(&mut self.sum, &mut self.c, v / n);
        }
    }
    pub fn finish(self) -> f64 {
        let n = if self.inc { 1.0 } else { self.count as f64 };
        self.sum / n + self.c / n
    }
}
#[derive(Default, Clone, Copy)]
pub struct WelfordAcc {
    pub count: u32,
    pub mean: f64,
    pub c_mean: f64,
    pub aux: f64,
    pub c_aux: f64,
    pub non_finite: bool,
}
impl WelfordAcc {
    #[inline]
    pub fn push(&mut self, v: f64) {
        self.count += 1;
        self.non_finite |= !v.is_finite();
        if self.count == 1 {
            return (self.mean, self.c_mean, self.aux, self.c_aux) = (v, 0.0, 0.0, 0.0);
        }
        let d1 = v - (self.mean + self.c_mean);
        kahan_add(&mut self.mean, &mut self.c_mean, d1 / self.count as f64);
        let d2 = v - (self.mean + self.c_mean);
        kahan_add(&mut self.aux, &mut self.c_aux, d1 * d2);
    }
    #[inline]
    pub fn finish(self, stddev: bool) -> f64 {
        if self.non_finite || self.count == 0 {
            return f64::NAN;
        }
        let var = ((self.aux + self.c_aux) / self.count as f64).max(0.0);
        if stddev { var.sqrt() } else { var }
    }
}
pub fn calc_quantile(q: f64, values: &mut [f64]) -> f64 {
    match q {
        _ if values.is_empty() || q.is_nan() => return f64::NAN,
        q if q < 0.0 => return f64::NEG_INFINITY,
        q if q > 1.0 => return f64::INFINITY,
        _ => {}
    }
    let cmp = |a: &f64, b: &f64| match (a.is_nan(), b.is_nan()) {
        (false, false) => a.total_cmp(b),
        (x, y) => y.cmp(&x),
    };
    let last = values.len() - 1;
    let rank = q * last as f64;
    let (li, ui) = ((rank as usize).min(last), (rank.ceil() as usize).min(last));
    let (_, lv, right) = values.select_nth_unstable_by(li, cmp);
    let lo = *lv;
    if li == ui {
        return lo;
    }
    let hi = *right.iter().min_by(|a, b| cmp(a, b)).unwrap_or(&lo);
    let w = rank - li as f64;
    let same = w == 0.0 || lo.to_bits() == hi.to_bits();
    if same { lo } else { lo * (1.0 - w) + hi * w }
}
pub(crate) fn warn_quantile_param(q: f64, pos: usize, annos: &mut Annotations) {
    if q.is_nan() || !(0.0..=1.0).contains(&q) {
        let g = format_go_g(q);
        let msg = format!("PromQL warning: quantile value should be between 0 and 1, got {g}");
        annos.warn_at(msg, pos);
    }
}
pub(crate) fn validate_k_param(p: f64) -> Result<Option<usize>> {
    match p {
        p if p < 1.0 => Ok(None),
        p if p.is_nan() => bail!("Parameter value is NaN"),
        p if p >= MAX_INT64_F64 => bail!("Scalar value {} overflows int64", format_go_g(p)),
        p => Ok(Some(p as usize)),
    }
}

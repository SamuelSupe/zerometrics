//! Window regression, variance, and quantile evaluators matching Prometheus 3.17.0 bit-for-bit.
use crate::kernel::steps::add;
use crate::storage::floats::Unsupported;
use anyhow::{Result, ensure};

#[inline]
pub(super) fn cmp_f64(a: &f64, b: &f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (false, false) => a.total_cmp(b),
    }
}

/// Bit-exact linear regression matching Prometheus `linearRegression` (`promql/functions.go:2275`)
/// and `zm-promql` (`functions/over_time.rs:linear_regression_floats`).
pub(super) fn linreg_float(
    slice: &[zm_core::kernel::promql::Point24],
    predict_t: Option<(f64, i64)>,
) -> f64 {
    let intercept_time = predict_t.map_or(slice[0].ts, |(_, eval_ts)| eval_ts);
    let n = slice.len() as f64;
    let init_y = slice[0].val;
    let const_val = slice[1..].iter().all(|p| p.val == init_y);
    let (slope, intercept) = if const_val {
        if init_y.is_infinite() {
            (f64::NAN, f64::NAN)
        } else {
            (0.0, init_y)
        }
    } else {
        let (sum_x, sum_y, sum_xy, sum_x2) =
            zm_core::kernel::promql::linear_regression(slice, intercept_time);
        let cov_xy = sum_xy - sum_x * sum_y / n;
        let var_x = sum_x2 - sum_x * sum_x / n;
        let slope = cov_xy / var_x;
        let intercept = sum_y / n - slope * sum_x / n;
        (slope, intercept)
    };
    if let Some((t_secs, _)) = predict_t {
        slope * t_secs + intercept
    } else {
        slope
    }
}

/// Bit-exact Welford+Kahan variance/stddev matching Prometheus `stddev_over_time`/`stdvar_over_time`.
pub(super) fn var_float(bits: &[u64], lo: usize, hi: usize, stddev: bool) -> Result<f64> {
    let mut mean = f64::from_bits(bits[lo]);
    let mut c_mean = 0.0;
    let mut aux = 0.0;
    let mut c_aux = 0.0;
    ensure!(mean.is_finite(), Unsupported);
    for (idx, &word) in bits[lo + 1..hi].iter().enumerate() {
        let x = f64::from_bits(word);
        ensure!(x.is_finite(), Unsupported);
        let n = (idx + 2) as f64;
        let d1 = x - (mean + c_mean);
        add(&mut mean, &mut c_mean, d1 / n);
        let d2 = x - (mean + c_mean);
        add(&mut aux, &mut c_aux, d1 * d2);
    }
    let var = ((aux + c_aux) / ((hi - lo) as f64)).max(0.0);
    Ok(if stddev { var.sqrt() } else { var })
}

#[derive(Default)]
pub(super) struct QuantileScratch {
    sorted: Vec<f64>,
    sorted_next: Vec<f64>,
    out_buf: Vec<f64>,
    in_buf: Vec<f64>,
}

impl QuantileScratch {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval(
        &mut self,
        bits: &[u64],
        lo: usize,
        hi: usize,
        q: f64,
        multi_step: bool,
        next_disjoint: bool,
        prev_lo: &mut usize,
        prev_hi: &mut usize,
        sorted_valid: &mut bool,
    ) -> f64 {
        let w = hi - lo;
        let rank = q * ((w - 1) as f64);
        let lower_idx = (rank.floor() as usize).min(w - 1);
        let upper_idx = (rank.ceil() as usize).min(w - 1);
        // Use O(W) quickselect when there is only one step or windows barely overlap;
        // otherwise maintain a sorted window via a single O(W + d log d) linear merge.
        let can_slide = *sorted_valid
            && multi_step
            && lo >= *prev_lo
            && hi >= *prev_hi
            && lo < *prev_hi
            && (lo - *prev_lo) + (hi - *prev_hi) < w / 2;
        let (lo_v, hi_v) = if !multi_step || (!can_slide && next_disjoint) {
            self.sorted.clear();
            self.sorted
                .extend(bits[lo..hi].iter().map(|&word| f64::from_bits(word)));
            let (_, lv, right) = self.sorted.select_nth_unstable_by(lower_idx, cmp_f64);
            let lv = *lv;
            let hv = if lower_idx == upper_idx {
                lv
            } else {
                *right.iter().min_by(|a, b| cmp_f64(a, b)).unwrap_or(&lv)
            };
            *sorted_valid = false;
            (lv, hv)
        } else {
            if can_slide {
                self.out_buf.clear();
                self.out_buf
                    .extend(bits[*prev_lo..lo].iter().map(|&word| f64::from_bits(word)));
                self.out_buf.sort_unstable_by(cmp_f64);
                self.in_buf.clear();
                self.in_buf
                    .extend(bits[*prev_hi..hi].iter().map(|&word| f64::from_bits(word)));
                self.in_buf.sort_unstable_by(cmp_f64);
                self.sorted_next.clear();
                self.sorted_next.reserve(w);
                let (mut si, mut oi, mut ii) = (0usize, 0usize, 0usize);
                while si < self.sorted.len() {
                    let cur = self.sorted[si];
                    if oi < self.out_buf.len()
                        && cmp_f64(&cur, &self.out_buf[oi]) == std::cmp::Ordering::Equal
                    {
                        si += 1;
                        oi += 1;
                        continue;
                    }
                    while ii < self.in_buf.len()
                        && cmp_f64(&self.in_buf[ii], &cur) != std::cmp::Ordering::Greater
                    {
                        self.sorted_next.push(self.in_buf[ii]);
                        ii += 1;
                    }
                    self.sorted_next.push(cur);
                    si += 1;
                }
                debug_assert_eq!(oi, self.out_buf.len());
                self.sorted_next.extend_from_slice(&self.in_buf[ii..]);
                std::mem::swap(&mut self.sorted, &mut self.sorted_next);
            } else {
                self.sorted.clear();
                self.sorted
                    .extend(bits[lo..hi].iter().map(|&word| f64::from_bits(word)));
                self.sorted.sort_unstable_by(cmp_f64);
            }
            *sorted_valid = true;
            (self.sorted[lower_idx], self.sorted[upper_idx])
        };
        (*prev_lo, *prev_hi) = (lo, hi);
        if lower_idx == upper_idx {
            lo_v
        } else {
            let weight = rank - (lower_idx as f64);
            if weight == 0.0 || (lo_v == hi_v && lo_v.to_bits() == hi_v.to_bits()) {
                lo_v
            } else {
                lo_v * (1.0 - weight) + hi_v * weight
            }
        }
    }
}

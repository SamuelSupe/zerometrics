//! Sliding-window regression, variance, and quantile evaluators for batch PromQL pushdown.
use crate::kernel::steps::add;
use crate::storage::floats::{Span, Unsupported};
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

#[derive(Default)]
pub(super) struct SlidingStats {
    prev_lo: usize,
    prev_hi: usize,
    sum_i: i128,
    aux_i: i128,
    d_i: i128,
    d2_i: i128,
}

impl SlidingStats {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn linreg_regular(
        &mut self,
        bits: &[u64],
        lo: usize,
        hi: usize,
        reg_stride_dt: f64,
        predict_t: Option<(f64, i64, i64)>,
    ) -> Result<f64> {
        if self.prev_hi == 0 || lo >= self.prev_hi || lo < self.prev_lo || hi < self.prev_hi {
            self.sum_i = 0;
            self.aux_i = 0;
            for (j, &word) in bits[lo..hi].iter().enumerate() {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i += y;
                self.aux_i += (j as i128) * y;
            }
        } else {
            for (j, &word) in bits[self.prev_lo..lo].iter().enumerate() {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i -= y;
                self.aux_i -= (j as i128) * y;
            }
            let shift = (lo - self.prev_lo) as i128;
            if shift > 0 {
                self.aux_i -= shift * self.sum_i;
            }
            let base = (self.prev_hi - lo) as i128;
            for (j, &word) in bits[self.prev_hi..hi].iter().enumerate() {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i += y;
                self.aux_i += (base + j as i128) * y;
            }
        }
        (self.prev_lo, self.prev_hi) = (lo, hi);
        let w = (hi - lo) as i128;
        let num = 2 * self.aux_i - (w - 1) * self.sum_i;
        let den = (w * (w * w - 1)) as f64;
        let slope = (6.0 * (num as f64)) / (reg_stride_dt * den);
        if let Some((t_secs, eval_ts, first_ts)) = predict_t {
            let intercept =
                (self.sum_i as f64) / (w as f64) - slope * reg_stride_dt * ((w - 1) as f64) / 2.0;
            let dt = ((eval_ts as i128 - first_ts as i128) as f64) / 1000.0;
            Ok(slope * (t_secs + dt) + intercept)
        } else {
            Ok(slope)
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn linreg_int(
        &mut self,
        s: &Span,
        bits: &[u64],
        lo: usize,
        hi: usize,
        origin_ts: i64,
        predict_t: Option<(f64, i64)>,
    ) -> Result<f64> {
        if self.prev_hi == 0 || lo >= self.prev_hi || lo < self.prev_lo || hi < self.prev_hi {
            self.sum_i = 0;
            self.aux_i = 0;
            self.d_i = 0;
            self.d2_i = 0;
            for (k, &word) in (lo..hi).zip(&bits[lo..hi]) {
                let d = s.time(k) as i128 - origin_ts as i128;
                let y = f64::from_bits(word) as i64 as i128;
                self.d_i += d;
                self.d2_i += d * d;
                self.sum_i += y;
                self.aux_i += d * y;
            }
        } else {
            for (k, &word) in (self.prev_lo..lo).zip(&bits[self.prev_lo..lo]) {
                let d = s.time(k) as i128 - origin_ts as i128;
                let y = f64::from_bits(word) as i64 as i128;
                self.d_i -= d;
                self.d2_i -= d * d;
                self.sum_i -= y;
                self.aux_i -= d * y;
            }
            for (k, &word) in (self.prev_hi..hi).zip(&bits[self.prev_hi..hi]) {
                let d = s.time(k) as i128 - origin_ts as i128;
                let y = f64::from_bits(word) as i64 as i128;
                self.d_i += d;
                self.d2_i += d * d;
                self.sum_i += y;
                self.aux_i += d * y;
            }
        }
        (self.prev_lo, self.prev_hi) = (lo, hi);
        let w = (hi - lo) as i128;
        let num = w * self.aux_i - self.d_i * self.sum_i;
        let den = w * self.d2_i - self.d_i * self.d_i;
        ensure!(den != 0, Unsupported);
        let slope = (1000.0 * (num as f64)) / (den as f64);
        if let Some((t_secs, eval_ts)) = predict_t {
            let wf = w as f64;
            let eval_d = (eval_ts as i128 - origin_ts as i128) as f64;
            let mean_d = (self.d_i as f64) / wf;
            let dt = (eval_d - mean_d) / 1000.0;
            Ok((self.sum_i as f64) / wf + slope * (t_secs + dt))
        } else {
            Ok(slope)
        }
    }

    pub(super) fn var_int(&mut self, bits: &[u64], lo: usize, hi: usize, stddev: bool) -> f64 {
        if self.prev_hi == 0 || lo >= self.prev_hi || lo < self.prev_lo || hi < self.prev_hi {
            self.sum_i = 0;
            self.aux_i = 0;
            for &word in &bits[lo..hi] {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i += y;
                self.aux_i += y * y;
            }
        } else {
            for &word in &bits[self.prev_lo..lo] {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i -= y;
                self.aux_i -= y * y;
            }
            for &word in &bits[self.prev_hi..hi] {
                let y = f64::from_bits(word) as i64 as i128;
                self.sum_i += y;
                self.aux_i += y * y;
            }
        }
        (self.prev_lo, self.prev_hi) = (lo, hi);
        let w = (hi - lo) as i128;
        let num = (w * self.aux_i - self.sum_i * self.sum_i).max(0);
        let wf = w as f64;
        let var = (num as f64) / (wf * wf);
        if stddev { var.sqrt() } else { var }
    }
}

pub(super) fn linreg_float(
    slice: &[zm_core::kernel::promql::Point24],
    predict_t: Option<(f64, i64)>,
) -> f64 {
    let intercept_time = slice[0].ts;
    let n = slice.len() as f64;
    let init_y = slice[0].val;
    let const_val = slice[1..].iter().all(|p| p.val == init_y);
    let (sum_x, sum_y, sum_xy, sum_x2) = if const_val {
        (0.0, init_y * n, 0.0, 0.0)
    } else {
        zm_core::kernel::promql::linear_regression(slice, intercept_time)
    };
    let cov_xy = sum_xy - sum_x * sum_y / n;
    let var_x = sum_x2 - sum_x * sum_x / n;
    let slope = if const_val { 0.0 } else { cov_xy / var_x };
    if let Some((t_secs, eval_ts)) = predict_t {
        let intercept = if const_val {
            init_y
        } else {
            sum_y / n - slope * sum_x / n
        };
        let dt = ((eval_ts as i128 - intercept_time as i128) as f64) / 1000.0;
        slope * (t_secs + dt) + intercept
    } else {
        slope
    }
}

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
            lo_v * (1.0 - weight) + hi_v * weight
        }
    }
}

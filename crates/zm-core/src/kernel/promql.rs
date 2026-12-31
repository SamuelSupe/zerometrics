//! PromQL numerical kernels: 0-ULP bit-exact 4-series lockstep Neumaier summation,
//! 0-ULP bit-exact linear regression over 24-byte `Point24`, and aligned Native Histogram
//! counter-reset detection.

/// ABI-bound 24-byte float sample record matching `zm_promql::FPoint` (`ts`, `val`, `st`).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Point24 {
    pub ts: i64,
    pub val: f64,
    pub st: i64,
}

#[cfg(zero_native)]
const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Point24>() == 24);
    assert!(offset_of!(Point24, ts) == 0);
    assert!(offset_of!(Point24, val) == 8);
    assert!(offset_of!(Point24, st) == 16);
};

#[cfg(zero_native)]
link_leaves!("kahan_sum", "linear_regression", "hist_decreased");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_kahan_sum(
        p0: *const Point24,
        p1: *const Point24,
        p2: *const Point24,
        p3: *const Point24,
        limit: usize,
        state: *mut f64,
    );
    fn zm_linear_regression(pts: *const Point24, limit: usize, t0: *const i64, state: *mut f64);
    fn zm_hist_decreased(prev: *const f64, cur: *const f64, bytes: usize) -> u64;
}

/// 0-ULP bit-exact 4-series lockstep Neumaier summation over four equal-length `Point24` slices.
/// Each output entry is `Some((sum, c))` when that lane remained finite throughout, or `None`
/// if it encountered `Inf`/`NaN` (caller falls back to exact Prometheus scalar handling for that lane).
#[inline]
pub fn kahan_sum4(
    s0: &[Point24],
    s1: &[Point24],
    s2: &[Point24],
    s3: &[Point24],
) -> [Option<(f64, f64)>; 4] {
    let n = s0.len();
    assert!(
        n == s1.len() && n == s2.len() && n == s3.len(),
        "kahan_sum4 requires equal-length slices"
    );
    if n == 0 {
        return [None; 4];
    }
    #[cfg(not(zero_native))]
    let st = [
        s0[0].val, s1[0].val, s2[0].val, s3[0].val, 0.0, 0.0, 0.0, 0.0,
    ];
    #[cfg(zero_native)]
    let mut st = [
        s0[0].val, s1[0].val, s2[0].val, s3[0].val, 0.0, 0.0, 0.0, 0.0,
    ];
    #[cfg(zero_native)]
    if n >= 4 && super::enabled() {
        let mut i = 1;
        while i < n {
            let chunk = (n - i).min(128);
            let limit = (chunk - 1) * 24 + 1;
            called!(KAHAN_SUM);
            // SAFETY: each slice has `chunk` Point24s from index `i`, so `chunk * 24 >= limit + 16`
            // readable bytes (with limit <= 3049 <= 3072); `st` is disjoint 64B.
            unsafe {
                zm_kahan_sum(
                    s0.as_ptr().add(i),
                    s1.as_ptr().add(i),
                    s2.as_ptr().add(i),
                    s3.as_ptr().add(i),
                    limit,
                    st.as_mut_ptr(),
                );
            }
            i += chunk;
        }
        return std::array::from_fn(|k| {
            (st[k].is_finite() && st[4 + k].is_finite()).then_some((st[k], st[4 + k]))
        });
    }
    let slices = [s0, s1, s2, s3];
    std::array::from_fn(|k| {
        let (mut sum, mut c) = (st[k], 0.0);
        for p in &slices[k][1..] {
            let t = sum + p.val;
            if t.is_infinite() || sum.is_infinite() || p.val.is_infinite() {
                return None;
            }
            if sum.abs() >= p.val.abs() {
                c += (sum - t) + p.val;
            } else {
                c += (p.val - t) + sum;
            }
            sum = t;
        }
        (sum.is_finite() && c.is_finite()).then_some((sum, c))
    })
}

#[inline]
fn kahan_add(sum: &mut f64, c: &mut f64, inc: f64) {
    let t = *sum + inc;
    if t.is_infinite() || sum.is_infinite() || inc.is_infinite() {
        *sum = t;
        *c = 0.0;
        return;
    }
    if sum.abs() >= inc.abs() {
        *c += (*sum - t) + inc;
    } else {
        *c += (inc - t) + *sum;
    }
    *sum = t;
}

/// 0-ULP bit-exact `(sum_x, sum_y, sum_xy, sum_x2)` for `deriv` / `predict_linear` directly over
/// `Point24` with intercept time `t0`.
#[inline]
pub fn linear_regression(pts: &[Point24], t0: i64) -> (f64, f64, f64, f64) {
    #[cfg(zero_native)]
    if pts.len() >= 4 && super::enabled() {
        let mut st = [0.0f64; 8];
        let mut i = 0;
        while i < pts.len() {
            let chunk = (pts.len() - i).min(128);
            let limit = (chunk - 1) * 24 + 1;
            called!(LINEAR_REGRESSION);
            // SAFETY: `pts[i..i+chunk]` has `chunk * 24 >= limit + 16` readable bytes (limit <= 3072);
            // `t0` is 8B and `st` is disjoint 64B.
            unsafe {
                zm_linear_regression(pts.as_ptr().add(i), limit, &t0, st.as_mut_ptr());
            }
            i += chunk;
        }
        if st.iter().all(|v| v.is_finite()) {
            let sx = st[0] + st[2];
            let sy = st[1] + st[3];
            let sxy = st[4] + st[6];
            let sx2 = st[5] + st[7];
            if sx.is_finite() && sy.is_finite() && sxy.is_finite() && sx2.is_finite() {
                return (sx, sy, sxy, sx2);
            }
        }
    }
    let (mut sx, mut cx) = (0.0, 0.0);
    let (mut sy, mut cy) = (0.0, 0.0);
    let (mut sxy, mut cxy) = (0.0, 0.0);
    let (mut sx2, mut cx2) = (0.0, 0.0);
    for p in pts {
        let x = (p.ts.wrapping_sub(t0) as f64) / 1000.0;
        let y = p.val;
        kahan_add(&mut sx, &mut cx, x);
        kahan_add(&mut sy, &mut cy, y);
        kahan_add(&mut sxy, &mut cxy, x * y);
        kahan_add(&mut sx2, &mut cx2, x * x);
    }
    (sx + cx, sy + cy, sxy + cxy, sx2 + cx2)
}

/// True iff any element satisfies `cur[i] < prev[i]` (IEEE-754 strict order; NaN is false).
#[inline]
pub fn hist_decreased(prev: &[f64], cur: &[f64]) -> bool {
    assert_eq!(prev.len(), cur.len());
    #[cfg(not(zero_native))]
    let i = 0;
    #[cfg(zero_native)]
    let mut i = 0;
    #[cfg(zero_native)]
    if prev.len() >= 16 && super::enabled() {
        while prev.len() - i >= 8 {
            let n = (prev.len() - i).min(512) & !7;
            called!(HIST_DECREASED);
            // SAFETY: both slices have at least `n` readable f64s (n*8 <= 4096).
            if unsafe { zm_hist_decreased(prev.as_ptr().add(i), cur.as_ptr().add(i), n * 8) } != 0 {
                return true;
            }
            i += n;
        }
    }
    prev[i..].iter().zip(&cur[i..]).any(|(p, c)| c < p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[inline]
    fn kahan_ref(sum: &mut f64, c: &mut f64, inc: f64) {
        let t = *sum + inc;
        if sum.abs() >= inc.abs() {
            *c += (*sum - t) + inc;
        } else {
            *c += (inc - t) + *sum;
        }
        *sum = t;
    }

    #[test]
    fn promql_kernels_match_scalar_bit_for_bit() {
        let t0 = 1_700_000_000_000i64;
        let series: Vec<Vec<Point24>> = (0..4)
            .map(|k| {
                (0..300)
                    .map(|i| Point24 {
                        ts: t0 + i * 15_000 + (i * 13 + k) % 70,
                        val: ((i as f64 + k as f64 * 0.31) * 0.17).sin() * 100.0
                            + if i % 11 == 0 { 1e9 } else { 0.0 },
                        st: 0,
                    })
                    .collect()
            })
            .collect();
        let got4 = kahan_sum4(&series[0], &series[1], &series[2], &series[3]);
        for k in 0..4 {
            let (mut s, mut c) = (series[k][0].val, 0.0);
            for p in &series[k][1..] {
                kahan_ref(&mut s, &mut c, p.val);
            }
            let (gs, gc) = got4[k].unwrap();
            assert_eq!(gs.to_bits(), s.to_bits());
            assert_eq!(gc.to_bits(), c.to_bits());
        }
        let (gsx, gsy, gsxy, gsx2) = linear_regression(&series[0], t0);
        let (mut sx, mut cx, mut sy, mut cy, mut sxy, mut cxy, mut sx2, mut cx2) =
            (0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
        for p in &series[0] {
            let x = ((p.ts - t0) as f64) / 1000.0;
            kahan_ref(&mut sx, &mut cx, x);
            kahan_ref(&mut sy, &mut cy, p.val);
            kahan_ref(&mut sxy, &mut cxy, x * p.val);
            kahan_ref(&mut sx2, &mut cx2, x * x);
        }
        assert_eq!(gsx.to_bits(), (sx + cx).to_bits());
        assert_eq!(gsy.to_bits(), (sy + cy).to_bits());
        assert_eq!(gsxy.to_bits(), (sxy + cxy).to_bits());
        assert_eq!(gsx2.to_bits(), (sx2 + cx2).to_bits());
        let prev: Vec<f64> = (0..520).map(|i| i as f64).collect();
        let mut cur: Vec<f64> = prev.iter().map(|&x| x + 1.0).collect();
        assert!(!hist_decreased(&prev, &cur));
        cur[519] = prev[519] - 0.01;
        assert!(hist_decreased(&prev, &cur));
        cur[519] = f64::NAN;
        assert!(!hist_decreased(&prev, &cur));
    }
}

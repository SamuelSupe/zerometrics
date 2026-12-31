//! PromQL numerical kernels: 0-ULP bit-exact 4-series lockstep Neumaier summation & Welford
//! variance, 0-ULP bit-exact linear regression, single-pass `Point24` extrema / Go-exact clamp /
//! scalar division, and aligned Native Histogram counter-reset detection & bucket scaling.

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
link_leaves!(
    "kahan_sum",
    "linear_regression",
    "hist_decreased",
    "welford_var4",
    "point24_extrema",
    "point24_clamp",
    "point24_div_scalar",
    "hist_scale",
);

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
    fn zm_welford_var4(
        p0: *const Point24,
        p1: *const Point24,
        p2: *const Point24,
        p3: *const Point24,
        limit: usize,
        state: *mut f64,
    );
    fn zm_point24_extrema(pts: *const Point24, limit: usize, state: *mut u64) -> u64;
    fn zm_point24_clamp(pts: *mut Point24, limit: usize, bounds: *const f64);
    fn zm_point24_div_scalar(pts: *mut Point24, limit: usize, scalar: *const f64, reverse: u64);
    fn zm_hist_scale(buckets: *mut f64, bytes: usize, factor: *const f64, is_div: u64) -> u64;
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

/// 0-ULP bit-exact 4-series lockstep Welford+Kahan variance accumulator over four equal-length
/// `Point24` slices. Each output entry is `Some(aux + c_aux)` when that lane remained finite
/// throughout (caller computes `((aux_total / n).max(0.0))` and `.sqrt()` for stddev), or `None`
/// if any input or intermediate value was non-finite (caller falls back to exact Prometheus scalar).
#[inline]
pub fn welford_var4(
    s0: &[Point24],
    s1: &[Point24],
    s2: &[Point24],
    s3: &[Point24],
) -> [Option<f64>; 4] {
    let n = s0.len();
    assert!(
        n == s1.len() && n == s2.len() && n == s3.len(),
        "welford_var4 requires equal-length slices"
    );
    if n == 0 {
        return [None; 4];
    }
    #[cfg(zero_native)]
    if n >= 4 && super::enabled() {
        let mut st = [0.0f64; 20];
        st[0] = s0[0].val;
        st[1] = s1[0].val;
        st[2] = s2[0].val;
        st[3] = s3[0].val;
        st[16] = 2.0;
        st[17] = 2.0;
        st[18] = 1.0;
        st[19] = 1.0;
        let mut i = 1;
        while i < n {
            let chunk = (n - i).min(128);
            let limit = (chunk - 1) * 24 + 1;
            called!(WELFORD_VAR4);
            // SAFETY: each slice has `chunk` Point24s from index `i`, so `chunk * 24 >= limit + 16`
            // readable bytes (`limit <= 3049 <= 3072`); `st` is disjoint 160B.
            unsafe {
                zm_welford_var4(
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
            (st[k].is_finite()
                && st[4 + k].is_finite()
                && st[8 + k].is_finite()
                && st[12 + k].is_finite())
            .then_some(st[8 + k] + st[12 + k])
        });
    }
    let slices = [s0, s1, s2, s3];
    std::array::from_fn(|k| {
        let mut mean = slices[k][0].val;
        let mut c_mean = 0.0;
        let mut aux = 0.0;
        let mut c_aux = 0.0;
        if !mean.is_finite() {
            return None;
        }
        for (i, p) in slices[k].iter().enumerate().skip(1) {
            if !p.val.is_finite() {
                return None;
            }
            let nf = (i + 1) as f64;
            let d1 = p.val - (mean + c_mean);
            kahan_add(&mut mean, &mut c_mean, d1 / nf);
            let d2 = p.val - (mean + c_mean);
            kahan_add(&mut aux, &mut c_aux, d1 * d2);
        }
        (mean.is_finite() && c_mean.is_finite() && aux.is_finite() && c_aux.is_finite())
            .then_some(aux + c_aux)
    })
}

/// Direct single-pass stride-24 `Point24` min/max reduction with exact Prometheus `NaN` & signed-zero
/// semantics. Eliminates copying values into a scratch `Vec<u64>`.
#[inline]
pub fn point24_extrema(pts: &[Point24], is_max: bool) -> f64 {
    assert!(!pts.is_empty(), "point24_extrema requires a nonempty slice");
    #[cfg(zero_native)]
    if pts.len() >= 12 && super::enabled() {
        let mut st = [pts[0].val.to_bits(); 2];
        let mut i = 0;
        let mut special = 0u64;
        while pts.len() - i >= 4 {
            let groups = ((pts.len() - i) / 4).min(40);
            let limit = (groups - 1) * 96 + 1;
            called!(POINT24_EXTREMA);
            // SAFETY: `pts[i..i + groups*4]` has `groups * 96 == limit + 95` readable bytes
            // (`limit <= 3745 <= 3840`); `st` is disjoint 16B.
            special |= unsafe { zm_point24_extrema(pts.as_ptr().add(i), limit, st.as_mut_ptr()) };
            if special != 0 {
                break;
            }
            i += groups * 4;
        }
        if special == 0 {
            let mut best = f64::from_bits(st[usize::from(is_max)]);
            let mut tail_special = false;
            for p in &pts[i..] {
                if p.val.is_nan() || p.val.to_bits() == (-0.0f64).to_bits() {
                    tail_special = true;
                    break;
                }
                if if is_max { p.val > best } else { p.val < best } {
                    best = p.val;
                }
            }
            if !tail_special {
                return best;
            }
        }
    }
    let mut best = pts[0].val;
    for p in &pts[1..] {
        if best.is_nan() || (is_max && p.val > best) || (!is_max && p.val < best) {
            best = p.val;
        }
    }
    best
}

#[inline]
fn go_max(x: f64, y: f64) -> f64 {
    if (x.is_infinite() && x.is_sign_positive()) || (y.is_infinite() && y.is_sign_positive()) {
        return f64::INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { y } else { x };
    }
    if x > y { x } else { y }
}

#[inline]
fn go_min(x: f64, y: f64) -> f64 {
    if (x.is_infinite() && x.is_sign_negative()) || (y.is_infinite() && y.is_sign_negative()) {
        return f64::NEG_INFINITY;
    }
    if x.is_nan() || y.is_nan() {
        return f64::NAN;
    }
    if x == 0.0 && y == 0.0 {
        return if x.is_sign_negative() { x } else { y };
    }
    if x < y { x } else { y }
}

/// In-place Go-exact `clamp`/`clamp_min`/`clamp_max` (`math.Max(min_v, math.Min(max_v, x))`)
/// directly over `Point24` slices, preserving exact Prometheus NaN, `±Inf`, and `±0.0` semantics.
#[inline]
pub fn point24_clamp(pts: &mut [Point24], min_v: f64, max_v: f64) {
    #[cfg(zero_native)]
    if pts.len() >= 8
        && !min_v.is_nan()
        && !max_v.is_nan()
        && min_v != f64::INFINITY
        && max_v != f64::NEG_INFINITY
        && min_v <= max_v
        && super::enabled()
    {
        let bounds = [min_v, max_v];
        let mut i = 0;
        while pts.len() - i >= 4 {
            let groups = ((pts.len() - i) / 4).min(40);
            let limit = (groups - 1) * 96 + 1;
            called!(POINT24_CLAMP);
            // SAFETY: `pts[i..i + groups*4]` has `groups * 96 == limit + 95` read-writable bytes
            // (`limit <= 3745 <= 3840`); `bounds` is disjoint 16B.
            unsafe {
                zm_point24_clamp(pts.as_mut_ptr().add(i), limit, bounds.as_ptr());
            }
            i += groups * 4;
        }
        for p in &mut pts[i..] {
            p.val = go_max(min_v, go_min(max_v, p.val));
        }
        return;
    }
    for p in pts {
        p.val = go_max(min_v, go_min(max_v, p.val));
    }
}

/// In-place IEEE-754 scalar division over `Point24`: `p.val /= scalar` when `!reverse`,
/// or `p.val = scalar / p.val` when `reverse`.
#[inline]
pub fn point24_div_scalar(pts: &mut [Point24], scalar: f64, reverse: bool) {
    #[cfg(zero_native)]
    if pts.len() >= 64 && super::enabled() {
        let mut i = 0;
        while pts.len() - i >= 4 {
            let groups = ((pts.len() - i) / 4).min(40);
            let limit = (groups - 1) * 96 + 1;
            called!(POINT24_DIV_SCALAR);
            // SAFETY: `pts[i..i + groups*4]` has `groups * 96 == limit + 95` read-writable bytes
            // (`limit <= 3745 <= 3840`); `&scalar` is disjoint 8B.
            unsafe {
                zm_point24_div_scalar(pts.as_mut_ptr().add(i), limit, &scalar, u64::from(reverse));
            }
            i += groups * 4;
        }
        if reverse {
            for p in &mut pts[i..] {
                p.val = scalar / p.val;
            }
        } else {
            for p in &mut pts[i..] {
                p.val /= scalar;
            }
        }
        return;
    }
    if reverse {
        for p in pts {
            p.val = scalar / p.val;
        }
    } else {
        for p in pts {
            p.val /= scalar;
        }
    }
}

/// Scale aligned Native Histogram `f64` bucket counts in-place (`*factor` or `/factor`) and
/// simultaneously detect whether any updated bucket is zero (`+0.0` or `-0.0`).
#[inline]
pub fn hist_scale(buckets: &mut [f64], factor: f64, is_div: bool) -> bool {
    let mut has_zero = false;
    #[cfg(not(zero_native))]
    let i = 0;
    #[cfg(zero_native)]
    let mut i = 0;
    #[cfg(zero_native)]
    if buckets.len() >= 64 && super::enabled() {
        while buckets.len() - i >= 8 {
            let n = (buckets.len() - i).min(512) & !7;
            called!(HIST_SCALE);
            // SAFETY: `buckets[i..i+n]` has `n * 8 <= 4096` read-writable bytes;
            // `&factor` is disjoint 8B.
            has_zero |= unsafe {
                zm_hist_scale(
                    buckets.as_mut_ptr().add(i),
                    n * 8,
                    &factor,
                    u64::from(is_div),
                )
            } != 0;
            i += n;
        }
    }
    if is_div {
        for b in &mut buckets[i..] {
            *b /= factor;
            has_zero |= *b == 0.0;
        }
    } else {
        for b in &mut buckets[i..] {
            *b *= factor;
            has_zero |= *b == 0.0;
        }
    }
    has_zero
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

    #[test]
    fn v7_promql_kernels_match_scalar_bit_for_bit() {
        let t0 = 1_700_000_000_000i64;
        let series: Vec<Vec<Point24>> = (0..4)
            .map(|k| {
                (0..320)
                    .map(|i| Point24 {
                        ts: t0 + i * 15_000,
                        val: ((i as f64 + k as f64 * 0.31) * 0.17).sin() * 100.0
                            + if i % 11 == 0 { 1e9 } else { 0.0 },
                        st: 0,
                    })
                    .collect()
            })
            .collect();

        // 1. welford_var4 across chunk boundaries & special values
        assert_eq!(welford_var4(&[], &[], &[], &[]), [None; 4]);
        for n in [1, 2, 3, 4, 5, 16, 127, 128, 129, 256, 257, 320] {
            let got = welford_var4(
                &series[0][..n],
                &series[1][..n],
                &series[2][..n],
                &series[3][..n],
            );
            for k in 0..4 {
                let mut mean = series[k][0].val;
                let (mut cm, mut aux, mut ca) = (0.0, 0.0, 0.0);
                for (i, p) in series[k][..n].iter().enumerate().skip(1) {
                    let nf = (i + 1) as f64;
                    let d1 = p.val - (mean + cm);
                    kahan_ref(&mut mean, &mut cm, d1 / nf);
                    let d2 = p.val - (mean + cm);
                    kahan_ref(&mut aux, &mut ca, d1 * d2);
                }
                assert_eq!(
                    got[k].unwrap().to_bits(),
                    (aux + ca).to_bits(),
                    "welford_var4 n={n} k={k}"
                );
            }
        }
        let mut sp = series.clone();
        sp[1][19].val = f64::NAN;
        sp[2][140].val = f64::INFINITY;
        sp[3][0].val = 1e308;
        sp[3][1].val = -1e308;
        let got_sp = welford_var4(&sp[0][..200], &sp[1][..200], &sp[2][..200], &sp[3][..200]);
        assert!(got_sp[0].is_some());
        assert_eq!(got_sp[1], None);
        assert_eq!(got_sp[2], None);
        assert_eq!(got_sp[3], None);

        // 2. point24_extrema across boundaries + NaN, -0.0, +0.0, Inf, subnormals
        let edge_vals = [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from_bits(1),
            -f64::from_bits(1),
        ];
        for n in [1, 4, 11, 12, 13, 15, 16, 159, 160, 161, 320] {
            let mut pts = series[0][..n].to_vec();
            for is_max in [false, true] {
                let mut want = pts[0].val;
                for p in &pts[1..] {
                    if want.is_nan() || (is_max && p.val > want) || (!is_max && p.val < want) {
                        want = p.val;
                    }
                }
                assert_eq!(
                    point24_extrema(&pts, is_max).to_bits(),
                    want.to_bits(),
                    "extrema n={n} max={is_max}"
                );
            }
            for &sv in &edge_vals {
                for pos in [0, n / 2, n - 1] {
                    let saved = pts[pos].val;
                    pts[pos].val = sv;
                    for is_max in [false, true] {
                        let mut want = pts[0].val;
                        for p in &pts[1..] {
                            if want.is_nan()
                                || (is_max && p.val > want)
                                || (!is_max && p.val < want)
                            {
                                want = p.val;
                            }
                        }
                        let got = point24_extrema(&pts, is_max);
                        if want.is_nan() {
                            assert!(got.is_nan());
                        } else {
                            assert_eq!(
                                got.to_bits(),
                                want.to_bits(),
                                "extrema sv={sv} pos={pos} n={n} max={is_max}"
                            );
                        }
                    }
                    pts[pos].val = saved;
                }
            }
        }

        // 3. point24_clamp Go-exact semantics (NaN, ±0.0, ±Inf, subnormals)
        let clamp_in = [
            -100.0,
            -0.0,
            0.0,
            0.5,
            100.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from_bits(1),
            -f64::from_bits(1),
        ];
        for &(lo, hi) in &[
            (-1.0, 1.0),
            (0.0, 1.0),
            (-0.0, 1.0),
            (-1.0, 0.0),
            (-1.0, -0.0),
            (-0.0, 0.0),
            (0.0, -0.0),
            (0.0, f64::INFINITY),
            (f64::NEG_INFINITY, 0.0),
            (f64::NAN, 1.0),
            (f64::INFINITY, f64::INFINITY),
            (f64::NEG_INFINITY, f64::NEG_INFINITY),
        ] {
            for n in [0, 1, 7, 8, 9, 159, 160, 163] {
                let mut got: Vec<Point24> = (0..n)
                    .map(|i| Point24 {
                        ts: i as i64 * 1000,
                        val: clamp_in[i % clamp_in.len()],
                        st: i as i64,
                    })
                    .collect();
                let mut want = got.clone();
                point24_clamp(&mut got, lo, hi);
                for p in &mut want {
                    p.val = go_max(lo, go_min(hi, p.val));
                }
                for (g, w) in got.iter().zip(&want) {
                    assert_eq!(g.ts, w.ts);
                    assert_eq!(g.st, w.st);
                    if w.val.is_nan() {
                        assert!(g.val.is_nan());
                    } else {
                        assert_eq!(g.val.to_bits(), w.val.to_bits(), "clamp lo={lo} hi={hi}");
                    }
                }
            }
        }

        // 4. point24_div_scalar
        for &scalar in &[3.25, -2.5, 0.0, -0.0, f64::INFINITY, f64::NAN] {
            for reverse in [false, true] {
                for n in [0, 1, 63, 64, 65, 160, 163] {
                    let mut got: Vec<Point24> = (0..n)
                        .map(|i| Point24 {
                            ts: i as i64,
                            val: clamp_in[i % clamp_in.len()],
                            st: 7,
                        })
                        .collect();
                    let mut want = got.clone();
                    point24_div_scalar(&mut got, scalar, reverse);
                    for p in &mut want {
                        p.val = if reverse {
                            scalar / p.val
                        } else {
                            p.val / scalar
                        };
                    }
                    for (g, w) in got.iter().zip(&want) {
                        assert_eq!(g.ts, w.ts);
                        assert_eq!(g.st, w.st);
                        if w.val.is_nan() {
                            assert!(g.val.is_nan());
                        } else {
                            assert_eq!(g.val.to_bits(), w.val.to_bits());
                        }
                    }
                }
            }
        }

        // 5. hist_scale (mul/div + has_zero)
        for is_div in [false, true] {
            for n in [0, 1, 7, 63, 64, 65, 512, 519] {
                let mut got: Vec<f64> = (0..n).map(|i| (i as f64) + 1.5).collect();
                let mut want = got.clone();
                assert!(!hist_scale(&mut got, 2.5, is_div));
                for b in &mut want {
                    if is_div {
                        *b /= 2.5;
                    } else {
                        *b *= 2.5;
                    }
                }
                for (g, w) in got.iter().zip(&want) {
                    assert_eq!(g.to_bits(), w.to_bits());
                }
                if n > 0 {
                    got[n - 1] = -0.0;
                    assert!(hist_scale(&mut got, 2.5, is_div));
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "equal-length")]
    fn welford_var4_rejects_mismatched_lengths() {
        let a = [Point24 {
            ts: 0,
            val: 1.0,
            st: 0,
        }; 4];
        let b = [Point24 {
            ts: 0,
            val: 1.0,
            st: 0,
        }; 2];
        let _ = welford_var4(&a, &b, &a, &a);
    }

    #[test]
    #[should_panic(expected = "nonempty")]
    fn point24_extrema_rejects_empty() {
        let _ = point24_extrema(&[], false);
    }
}

//! PromQL numerical kernels: 0-ULP Neumaier/Welford, linear regression, Point24 ops, histogram scaling.
#[cfg(zero_native)]
use super::ffi;

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Point24 {
    pub ts: i64,
    pub val: f64,
    pub st: i64,
}

#[cfg(zero_native)]
const _: () = assert!(
    size_of::<Point24>() == 24
        && std::mem::offset_of!(Point24, ts) == 0
        && std::mem::offset_of!(Point24, val) == 8
        && std::mem::offset_of!(Point24, st) == 16
);

#[cfg(zero_native)]
fn p24_chunks(start: usize, n: usize, mut f: impl FnMut(usize, usize)) {
    let mut i = start;
    while i < n {
        let c = (n - i).min(128);
        f(i, (c - 1) * 24 + 1);
        i += c;
    }
}
macro_rules! p24_groups4 {
    ($n:expr, $min:expr, |$i:ident, $lim:ident| $body:expr) => {
        native_chunks!($n, $min, 4, 160, |$i, cnt| {
            let $lim = (cnt / 4 - 1) * 96 + 1;
            $body
        })
    };
}

#[inline]
fn kahan_add(sum: &mut f64, c: &mut f64, inc: f64) {
    let t = *sum + inc;
    if t.is_infinite() || sum.is_infinite() || inc.is_infinite() {
        (*sum, *c) = (t, 0.0);
        return;
    }
    *c += if sum.abs() >= inc.abs() {
        (*sum - t) + inc
    } else {
        (inc - t) + *sum
    };
    *sum = t;
}
#[inline]
fn check_quad(s: [&[Point24]; 4], name: &str) -> usize {
    let n = s[0].len();
    assert!(
        s[1..].iter().all(|x| x.len() == n),
        "{name} requires equal-length slices"
    );
    n
}
#[inline]
pub fn kahan_sum4(
    s0: &[Point24],
    s1: &[Point24],
    s2: &[Point24],
    s3: &[Point24],
) -> [Option<(f64, f64)>; 4] {
    let s = [s0, s1, s2, s3];
    let n = check_quad(s, "kahan_sum4");
    if n == 0 {
        return [None; 4];
    }
    #[cfg(zero_native)]
    if n >= 4 && super::enabled() {
        let mut st = [s0[0].val, s1[0].val, s2[0].val, s3[0].val, 0., 0., 0., 0.];
        p24_chunks(1, n, |i, lim| {
            called!(KAHAN_SUM);
            let p = |k: usize| unsafe { s[k].as_ptr().add(i) };
            unsafe { ffi::zm_kahan_sum(p(0), p(1), p(2), p(3), lim, st.as_mut_ptr()) };
        });
        return std::array::from_fn(|k| {
            (st[k].is_finite() && st[4 + k].is_finite()).then_some((st[k], st[4 + k]))
        });
    }
    std::array::from_fn(|k| {
        let (mut sum, mut c) = (s[k][0].val, 0.0);
        for p in &s[k][1..] {
            kahan_add(&mut sum, &mut c, p.val);
            if !sum.is_finite() {
                return None;
            }
        }
        (sum.is_finite() && c.is_finite()).then_some((sum, c))
    })
}
#[inline]
pub fn linear_regression(pts: &[Point24], t0: i64) -> (f64, f64, f64, f64) {
    #[cfg(zero_native)]
    if pts.len() >= 4 && super::enabled() {
        let mut st = [0.0f64; 8];
        p24_chunks(0, pts.len(), |i, lim| {
            called!(LINEAR_REGRESSION);
            unsafe { ffi::zm_linear_regression(pts.as_ptr().add(i), lim, &t0, st.as_mut_ptr()) };
        });
        let r = (st[0] + st[2], st[1] + st[3], st[4] + st[6], st[5] + st[7]);
        if st.iter().all(|v| v.is_finite()) && [r.0, r.1, r.2, r.3].iter().all(|v| v.is_finite()) {
            return r;
        }
    }
    let (mut s, mut c) = ([0.; 4], [0.; 4]);
    for p in pts {
        let (x, y) = ((p.ts.wrapping_sub(t0) as f64) / 1000.0, p.val);
        for (k, v) in [x, y, x * y, x * x].into_iter().enumerate() {
            kahan_add(&mut s[k], &mut c[k], v);
        }
    }
    (s[0] + c[0], s[1] + c[1], s[2] + c[2], s[3] + c[3])
}
#[inline]
pub fn hist_decreased(prev: &[f64], cur: &[f64]) -> bool {
    assert_eq!(prev.len(), cur.len());
    #[allow(unused_mut)]
    let mut dec = false;
    let done = native_chunks!(prev.len(), 16, 8, 512, |i, n| {
        called!(HIST_DECREASED);
        dec = unsafe { ffi::zm_hist_decreased(prev.as_ptr().add(i), cur.as_ptr().add(i), n * 8) }
            != 0;
        !dec
    });
    dec || prev[done..].iter().zip(&cur[done..]).any(|(p, c)| c < p)
}
#[inline]
pub fn welford_var4(
    s0: &[Point24],
    s1: &[Point24],
    s2: &[Point24],
    s3: &[Point24],
) -> [Option<f64>; 4] {
    let s = [s0, s1, s2, s3];
    let n = check_quad(s, "welford_var4");
    if n == 0 {
        return [None; 4];
    }
    #[cfg(zero_native)]
    if n >= 4 && super::enabled() {
        let mut st = [0.0f64; 20];
        st[..4].copy_from_slice(&[s0[0].val, s1[0].val, s2[0].val, s3[0].val]);
        st[16..20].copy_from_slice(&[2.0, 2.0, 1.0, 1.0]);
        p24_chunks(1, n, |i, lim| {
            called!(WELFORD_VAR4);
            let p = |k: usize| unsafe { s[k].as_ptr().add(i) };
            unsafe { ffi::zm_welford_var4(p(0), p(1), p(2), p(3), lim, st.as_mut_ptr()) };
        });
        return std::array::from_fn(|k| {
            [st[k], st[4 + k], st[8 + k], st[12 + k]]
                .iter()
                .all(|v| v.is_finite())
                .then_some(st[8 + k] + st[12 + k])
        });
    }
    std::array::from_fn(|k| {
        let (mut m, mut cm, mut a, mut ca) = (s[k][0].val, 0.0, 0.0, 0.0);
        if !m.is_finite() {
            return None;
        }
        for (i, p) in s[k].iter().enumerate().skip(1) {
            if !p.val.is_finite() {
                return None;
            }
            let d1 = p.val - (m + cm);
            kahan_add(&mut m, &mut cm, d1 / (i + 1) as f64);
            kahan_add(&mut a, &mut ca, d1 * (p.val - (m + cm)));
        }
        [m, cm, a, ca]
            .iter()
            .all(|v| v.is_finite())
            .then_some(a + ca)
    })
}
#[inline]
pub fn point24_extrema(pts: &[Point24], is_max: bool) -> f64 {
    assert!(!pts.is_empty(), "point24_extrema requires a nonempty slice");
    #[cfg(zero_native)]
    if pts.len() >= 12 && super::enabled() {
        let (mut st, mut special) = ([pts[0].val.to_bits(); 2], 0u64);
        let done = p24_groups4!(pts.len(), 12, |i, lim| {
            called!(POINT24_EXTREMA);
            special |=
                unsafe { ffi::zm_point24_extrema(pts.as_ptr().add(i), lim, st.as_mut_ptr()) };
            special == 0
        });
        if special == 0 {
            let mut best = f64::from_bits(st[usize::from(is_max)]);
            if pts[done..].iter().all(|p| {
                if p.val.is_nan() || p.val.to_bits() == (-0.0f64).to_bits() {
                    return false;
                }
                if (is_max && p.val > best) || (!is_max && p.val < best) {
                    best = p.val;
                }
                true
            }) {
                return best;
            }
        }
    }
    pts[1..].iter().fold(pts[0].val, |best, p| {
        if best.is_nan() || (is_max && p.val > best) || (!is_max && p.val < best) {
            p.val
        } else {
            best
        }
    })
}

fn go_extremum(x: f64, y: f64, max: bool) -> f64 {
    let inf = if max {
        f64::INFINITY
    } else {
        f64::NEG_INFINITY
    };
    if x == inf || y == inf {
        inf
    } else if x.is_nan() || y.is_nan() {
        f64::NAN
    } else if x == 0.0 && y == 0.0 {
        if x.is_sign_negative() ^ max { x } else { y }
    } else if (x > y) == max {
        x
    } else {
        y
    }
}
#[inline]
pub fn point24_clamp(pts: &mut [Point24], min_v: f64, max_v: f64) {
    let ok = !min_v.is_nan()
        && !max_v.is_nan()
        && min_v != f64::INFINITY
        && max_v != f64::NEG_INFINITY
        && min_v <= max_v;
    let done = if ok {
        p24_groups4!(pts.len(), 8, |i, lim| {
            called!(POINT24_CLAMP);
            let bounds = [min_v, max_v];
            unsafe {
                ffi::zm_point24_clamp(pts.as_mut_ptr().add(i), lim, bounds.as_ptr());
            }
            true
        })
    } else {
        0
    };
    for p in &mut pts[done..] {
        p.val = go_extremum(min_v, go_extremum(max_v, p.val, false), true);
    }
}
#[inline]
pub fn point24_div_scalar(pts: &mut [Point24], scalar: f64, reverse: bool) {
    let done = p24_groups4!(pts.len(), 64, |i, lim| {
        called!(POINT24_DIV_SCALAR);
        unsafe {
            ffi::zm_point24_div_scalar(pts.as_mut_ptr().add(i), lim, &scalar, u64::from(reverse));
        }
        true
    });
    for p in &mut pts[done..] {
        p.val = if reverse {
            scalar / p.val
        } else {
            p.val / scalar
        };
    }
}
#[inline]
pub fn hist_scale(buckets: &mut [f64], factor: f64, is_div: bool) -> bool {
    let mut has_zero = false;
    let done = native_chunks!(buckets.len(), 64, 8, 512, |i, n| {
        called!(HIST_SCALE);
        has_zero |= unsafe {
            ffi::zm_hist_scale(
                buckets.as_mut_ptr().add(i),
                n * 8,
                &factor,
                u64::from(is_div),
            )
        } != 0;
        true
    });
    for b in &mut buckets[done..] {
        *b = if is_div { *b / factor } else { *b * factor };
        has_zero |= *b == 0.0;
    }
    has_zero
}

/// Elementwise dense SoA arithmetic operator (`Rsub`/`Rdiv` apply `rhs op dst`).
#[repr(u64)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenseBinOp {
    Add = 0,
    Sub = 1,
    Mul = 2,
    Div = 3,
    RSub = 4,
    RDiv = 5,
}
impl DenseBinOp {
    #[inline]
    pub fn apply(self, l: f64, r: f64) -> f64 {
        match self {
            Self::Add => l + r,
            Self::Sub => l - r,
            Self::Mul => l * r,
            Self::Div => l / r,
            Self::RSub => r - l,
            Self::RDiv => r / l,
        }
    }
}

/// `dst[i] = op(dst[i], rhs[i])`.
#[inline]
pub fn dense_binop_vec(dst: &mut [f64], rhs: &[f64], op: DenseBinOp) {
    assert_eq!(
        dst.len(),
        rhs.len(),
        "dense_binop_vec requires equal-length slices"
    );
    let done = native_chunks!(dst.len(), 4, 4, 512, |i, n| {
        called!(DENSE_BINOP_F64);
        unsafe {
            ffi::zm_dense_binop_f64(
                dst.as_mut_ptr().add(i),
                n * 8,
                rhs.as_ptr().add(i),
                std::ptr::null(),
                op as u64,
            );
        }
        true
    });
    for (d, &r) in dst[done..].iter_mut().zip(&rhs[done..]) {
        *d = op.apply(*d, r);
    }
}

/// `dst[i] = op(dst[i], scalar)`.
#[inline]
pub fn dense_binop_scalar(dst: &mut [f64], scalar: f64, op: DenseBinOp) {
    let done = native_chunks!(dst.len(), 4, 4, 512, |i, n| {
        called!(DENSE_BINOP_F64);
        unsafe {
            ffi::zm_dense_binop_f64(
                dst.as_mut_ptr().add(i),
                n * 8,
                std::ptr::null(),
                &scalar,
                op as u64,
            );
        }
        true
    });
    for d in &mut dst[done..] {
        *d = op.apply(*d, scalar);
    }
}

/// Per-step Welford state with Neumaier-compensated mean and second moment.
#[repr(C)]
#[derive(Default, Clone, Copy, Debug)]
pub struct WelfordSlot {
    pub mean: f64,
    pub c_mean: f64,
    pub m2: f64,
    pub c_m2: f64,
}

const _: () = assert!(
    size_of::<WelfordSlot>() == 32
        && std::mem::offset_of!(WelfordSlot, mean) == 0
        && std::mem::offset_of!(WelfordSlot, c_mean) == 8
        && std::mem::offset_of!(WelfordSlot, m2) == 16
        && std::mem::offset_of!(WelfordSlot, c_m2) == 24
);

impl WelfordSlot {
    /// Exactly `WelfordAcc::push` for the `count >= 2` case (`count_f64 = count as f64`).
    #[inline]
    pub fn push(&mut self, v: f64, count_f64: f64) {
        let d1 = v - (self.mean + self.c_mean);
        kahan_add(&mut self.mean, &mut self.c_mean, d1 / count_f64);
        let d2 = v - (self.mean + self.c_mean);
        kahan_add(&mut self.m2, &mut self.c_m2, d1 * d2);
    }
    #[inline]
    pub fn is_finite(&self) -> bool {
        self.mean.is_finite()
            && self.c_mean.is_finite()
            && self.m2.is_finite()
            && self.c_m2.is_finite()
    }
}

/// Pushes `row[i]` into `slots[i]` as sample number `count_f64` without backup/rollback
/// overhead. Caller guarantees inputs are finite and bounded (e.g. `all_safe_finite`, `|v| < 1e290`,
/// `count_f64 >= 2.0`) so intermediate mean arithmetic stays finite and the native leaf is 0-ULP
/// bit-identical to [`WelfordSlot::push`].
#[inline]
pub fn dense_welford_finite(slots: &mut [WelfordSlot], row: &[f64], count_f64: f64) {
    assert_eq!(
        slots.len(),
        row.len(),
        "dense_welford_finite requires equal-length slices"
    );
    let done = native_chunks!(row.len(), 2, 2, 128, |i, n| {
        called!(DENSE_WELFORD);
        unsafe {
            ffi::zm_dense_welford(
                slots.as_mut_ptr().add(i),
                n * 8,
                row.as_ptr().add(i),
                &count_f64,
            );
        }
        true
    });
    for (s, &v) in slots[done..].iter_mut().zip(&row[done..]) {
        s.push(v, count_f64);
    }
}

/// Pushes `row[i]` into `slots[i]` as sample number `count_f64` (see [`WelfordSlot::push`]).
pub fn dense_welford(slots: &mut [WelfordSlot], row: &[f64], count_f64: f64) {
    assert_eq!(
        slots.len(),
        row.len(),
        "dense_welford requires equal-length slices"
    );
    #[cfg(not(zero_native))]
    let done = 0;
    #[cfg(zero_native)]
    let done = {
        let mut saved = [WelfordSlot::default(); 128];
        super::chunks(row.len(), 2, 2, 128, |i, n| {
            let (sl, rw) = (&mut slots[i..i + n], &row[i..i + n]);
            saved[..n].copy_from_slice(sl);
            called!(DENSE_WELFORD);
            unsafe { ffi::zm_dense_welford(sl.as_mut_ptr(), n * 8, rw.as_ptr(), &count_f64) };
            // The leaf is 0-ULP exact whenever the scalar state stays finite and otherwise leaves a
            // non-finite state; replay exactly those lanes in scalar for bit-exact parity.
            for ((s, prev), &v) in sl.iter_mut().zip(&saved[..n]).zip(rw) {
                if !s.is_finite() {
                    *s = *prev;
                    s.push(v, count_f64);
                }
            }
            true
        })
    };
    for (s, &v) in slots[done..].iter_mut().zip(&row[done..]) {
        s.push(v, count_f64);
    }
}

/// Native-histogram bucket combine: `dst[i] += scale(src[i])` (Neumaier-compensated into `comp`
/// when present), with `scale(x) = factor * x`, or `x / factor` when `is_div` (`x` if
/// `factor == 1.0`). Returns whether any bucket ended at zero (`dst == 0 && comp == 0`).
pub fn hist_combine_kahan(
    dst: &mut [f64],
    comp: Option<&mut [f64]>,
    src: &[f64],
    factor: f64,
    is_div: bool,
) -> bool {
    assert_eq!(
        dst.len(),
        src.len(),
        "hist_combine_kahan requires equal-length slices"
    );
    assert!(
        comp.as_deref().is_none_or(|c| c.len() == dst.len()),
        "hist_combine_kahan requires equal-length compensation"
    );
    #[allow(unused_mut)]
    let mut comp = comp;
    let mut has_zero = false;
    let done = native_chunks!(dst.len(), 2, 2, 512, |i, n| {
        let flags = u64::from(is_div) | (u64::from(comp.is_some()) << 1);
        let cp = comp
            .as_deref_mut()
            .map_or(std::ptr::null_mut(), |c| unsafe { c.as_mut_ptr().add(i) });
        called!(HIST_COMBINE_KAHAN);
        has_zero |= unsafe {
            ffi::zm_hist_combine_kahan(
                dst.as_mut_ptr().add(i),
                cp,
                src.as_ptr().add(i),
                n * 8,
                &factor,
                flags,
            )
        } != 0;
        true
    });
    let sc = |x: f64| match (is_div, factor == 1.0) {
        (false, _) => factor * x,
        (true, true) => x,
        (true, false) => x / factor,
    };
    match comp {
        Some(c) => {
            for ((d, cv), &x) in dst[done..].iter_mut().zip(&mut c[done..]).zip(&src[done..]) {
                kahan_add(d, cv, sc(x));
                has_zero |= *d == 0.0 && *cv == 0.0;
            }
        }
        None => {
            for (d, &x) in dst[done..].iter_mut().zip(&src[done..]) {
                *d += sc(x);
                has_zero |= *d == 0.0;
            }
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
                    p.val = go_extremum(lo, go_extremum(hi, p.val, false), true);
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
    fn dense_welford_finite_matches_scalar_bit_for_bit() {
        for n in [0, 1, 2, 3, 15, 16, 127, 128, 129, 240, 256, 257] {
            let mut got: Vec<WelfordSlot> = (0..n)
                .map(|i| WelfordSlot {
                    mean: ((i as f64) * 0.37).sin() * 1e6 + if i % 7 == 0 { -0.0 } else { 0.0 },
                    ..WelfordSlot::default()
                })
                .collect();
            let mut want = got.clone();
            for step in 2..=12 {
                let row: Vec<f64> = (0..n)
                    .map(|i| ((i as f64 + step as f64 * 1.13) * 0.29).cos() * 1e5)
                    .collect();
                dense_welford_finite(&mut got, &row, step as f64);
                for (w, &v) in want.iter_mut().zip(&row) {
                    w.push(v, step as f64);
                }
            }
            for (i, (g, w)) in got.iter().zip(&want).enumerate() {
                assert_eq!(g.mean.to_bits(), w.mean.to_bits(), "n={n} i={i} mean");
                assert_eq!(g.c_mean.to_bits(), w.c_mean.to_bits(), "n={n} i={i} c_mean");
                assert_eq!(g.m2.to_bits(), w.m2.to_bits(), "n={n} i={i} m2");
                assert_eq!(g.c_m2.to_bits(), w.c_m2.to_bits(), "n={n} i={i} c_m2");
            }
        }
    }

    #[test]
    #[should_panic(expected = "nonempty")]
    fn point24_extrema_rejects_empty() {
        let _ = point24_extrema(&[], false);
    }
}

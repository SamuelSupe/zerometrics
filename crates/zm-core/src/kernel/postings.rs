//! Set operations over strictly increasing series IDs.
#[cfg(zero_native)]
use super::ffi;

#[cfg(zero_native)]
fn advance_pair(a: &mut &[u32], b: &mut &[u32], n: usize) {
    let end = (*a)[n - 1].min((*b)[n - 1]);
    *a = &a[a[..n].partition_point(|&v| v <= end)..];
    *b = &b[b[..n].partition_point(|&v| v <= end)..];
}

pub fn intersect(mut a: &[u32], mut b: &[u32], out: &mut [u32]) -> usize {
    let mut w = 0;
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 16 {
            let n = a.len().min(b.len()).min(128);
            called!(INTERSECT);
            w += unsafe {
                ffi::zm_intersect(a.as_ptr(), n * 4, b.as_ptr(), out[w..w + n].as_mut_ptr())
            };
            advance_pair(&mut a, &mut b, n);
        }
    }
    while let (Some(&x), Some(&y)) = (a.first(), b.first()) {
        if x == y {
            (out[w], w) = (x, w + 1);
        }
        if x <= y {
            a = &a[1..];
        }
        if y <= x {
            b = &b[1..];
        }
    }
    w
}

pub fn diff(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    assert!(out.len() >= a.len(), "postings::diff output too small");
    #[cfg(zero_native)]
    if a.len().min(b.len()) >= 16 && super::enabled() {
        let (mut a, mut b, mut w, mut cur) = (a, b, 0, [0u32; 2]);
        while a.len().min(b.len()) >= 16 {
            let n = a.len().min(b.len()).min(1024) & !3;
            called!(POSTINGS_DIFF);
            w += unsafe {
                ffi::zm_postings_diff(
                    a.as_ptr(),
                    n * 4,
                    b.as_ptr(),
                    out[w..w + n].as_mut_ptr(),
                    cur.as_mut_ptr(),
                )
            };
            if cur == [0, 0] {
                let be = b.partition_point(|&v| v <= a[3]);
                w += diff_scalar(&a[..4], &b[..be], &mut out[w..]);
                (a, b) = (&a[4..], &b[be..]);
            } else {
                (a, b) = (&a[cur[0] as usize..], &b[cur[1] as usize..]);
            }
        }
        return w + diff_scalar(a, b, &mut out[w..]);
    }
    diff_scalar(a, b, out)
}

#[inline]
fn diff_scalar(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    let (mut i, mut j, mut k) = (0, 0, 0);
    while i < a.len() && j < b.len() {
        if a[i] < b[j] {
            (out[k], k, i) = (a[i], k + 1, i + 1);
        } else if a[i] > b[j] {
            j += 1;
        } else {
            (i, j) = (i + 1, j + 1);
        }
    }
    let rem = &a[i..];
    out[k..k + rem.len()].copy_from_slice(rem);
    k + rem.len()
}

pub fn union(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    assert!(
        out.len() >= a.len().checked_add(b.len()).expect("union overflow"),
        "union output too small"
    );
    #[cfg(zero_native)]
    if a.len().min(b.len()) >= 32 && super::enabled() {
        let first = a[0].min(b[0]);
        out[0] = first;
        let (mut a, mut b, mut w) = (
            &a[usize::from(a[0] <= b[0])..],
            &b[usize::from(b[0] <= a[0])..],
            1,
        );
        let mut st = [a[0], a[1], a[2], a[3], first, 0, 0, 0];
        a = &a[4..];
        while a.len() >= 4 && b.len() >= 4 {
            let n = a.len().min(b.len()).min(1024) & !3;
            called!(POSTINGS_UNION);
            w += unsafe {
                ffi::zm_postings_union(
                    a.as_ptr(),
                    n * 4,
                    b.as_ptr(),
                    out[w..w + n].as_mut_ptr(),
                    st.as_mut_ptr(),
                )
            };
            (a, b) = (&a[st[5] as usize..], &b[st[6] as usize..]);
        }
        let (prev, mut carry, mut cn, mut last) = (st[4], [0u32; 4], 0, st[4]);
        for &v in &st[..4] {
            if v > last {
                (carry[cn], cn, last) = (v, cn + 1, v);
            }
        }
        let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
        let (si, li) = (
            short.partition_point(|&v| v <= prev),
            long.partition_point(|&v| v <= prev),
        );
        let mut small = [0u32; 7];
        let sn = union_scalar(&carry[..cn], &short[si..], &mut small);
        return w + union_scalar(&small[..sn], &long[li..], &mut out[w..]);
    }
    union_scalar(a, b, out)
}

#[inline]
fn union_scalar(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    let (mut i, mut j, mut k) = (0, 0, 0);
    while i < a.len() && j < b.len() {
        let (x, y) = (a[i], b[j]);
        out[k] = x.min(y);
        i += usize::from(x <= y);
        j += usize::from(y <= x);
        k += 1;
    }
    let rem = if i < a.len() { &a[i..] } else { &b[j..] };
    out[k..k + rem.len()].copy_from_slice(rem);
    k + rem.len()
}

#[allow(unused_mut)]
pub fn overlaps(mut a: &[u32], mut b: &[u32]) -> bool {
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 8 {
            let n = a.len().min(b.len()).min(128);
            called!(ARCHIVE_FILTER);
            if unsafe { ffi::zm_archive_filter(a.as_ptr(), n * 4, b.as_ptr()) } != 0 {
                return true;
            }
            advance_pair(&mut a, &mut b, n);
        }
    }
    let (small, large) = if a.len() > b.len() { (b, a) } else { (a, b) };
    small.iter().any(|id| large.binary_search(id).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unequal_lists_keep_the_unconsumed_prefix_and_unsigned_ids() {
        let a = (0..128u32).map(|i| i * 5 + 0x7fff_fff0).collect::<Vec<_>>();
        for step in [1, 3, 5, 11] {
            let b = (0..128u32)
                .map(|i| i * step + 0x7fff_ff80)
                .collect::<Vec<_>>();
            for n in [0, 1, 15, 16, 17, 31, 64, 127, 128] {
                for m in 0..=128 {
                    let expected = a[..n]
                        .iter()
                        .copied()
                        .filter(|id| b[..m].binary_search(id).is_ok())
                        .collect::<Vec<_>>();
                    let mut dst = [0u32; 128];
                    let count = intersect(&a[..n], &b[..m], &mut dst[..n.min(m)]);
                    assert_eq!(&dst[..count], expected);
                    assert_eq!(overlaps(&a[..n], &b[..m]), !expected.is_empty());
                }
            }
        }
    }

    #[test]
    fn diff_and_union_match_scalar_across_boundaries_gaps_and_extremes() {
        let mut seed = 0x55aa_1234_9876_fedcu64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for &n in &[0, 1, 3, 4, 15, 16, 17, 31, 32, 33, 64, 128, 257, 1024, 1400] {
            for mode in 0..6 {
                let mut a = Vec::with_capacity(n);
                let mut b = Vec::with_capacity(n);
                match mode {
                    0 => {
                        let mut cur = 0u32;
                        while a.len() < n || b.len() < n {
                            cur += 1 + (next() % 3) as u32;
                            if a.len() < n && (b.len() == n || next() & 1 == 0) {
                                a.push(cur);
                            } else {
                                b.push(cur);
                            }
                        }
                    }
                    1 => {
                        let mut cur = 0x7fff_fe00u32;
                        while a.len() < n || b.len() < n {
                            cur += 1 + (next() % 3) as u32;
                            let r = next() % 4;
                            if a.len() < n && b.len() < n {
                                if r < 2 {
                                    a.push(cur);
                                    b.push(cur);
                                } else if r == 2 {
                                    a.push(cur);
                                } else {
                                    b.push(cur);
                                }
                            } else if a.len() < n {
                                a.push(cur);
                            } else {
                                b.push(cur);
                            }
                        }
                    }
                    2 => {
                        for i in 0..n as u32 {
                            a.push(i * 2);
                            b.push(i * 2);
                        }
                    }
                    3 => {
                        // Pathological wide gap in a spanning all of b
                        for i in 0..n as u32 {
                            b.push(100 + i * 2);
                            a.push(if i < 3 { i * 10 } else { 100_000 + i * 3 });
                        }
                    }
                    4 => {
                        // Unequal lengths crossing sign bit
                        let bn = n / 2;
                        for i in 0..n as u32 {
                            a.push(0x7fff_ff80u32.wrapping_add(i * 2));
                        }
                        for i in 0..bn as u32 {
                            b.push(0x7fff_ff80u32.wrapping_add(i * 3));
                        }
                    }
                    _ => {
                        // Include 0 and u32::MAX
                        let base = u32::MAX - (n as u32) * 3 - 10;
                        for i in 0..n as u32 {
                            a.push(if i == 0 {
                                0
                            } else if i + 1 == n as u32 {
                                u32::MAX
                            } else {
                                base + i * 2
                            });
                            b.push(if i == 0 {
                                0
                            } else if i + 1 == n as u32 {
                                u32::MAX
                            } else {
                                base + i * 2 + u32::from(i % 2 != 0)
                            });
                        }
                    }
                }
                let mut d_got = vec![0u32; a.len()];
                let mut d_ref = vec![0u32; a.len()];
                let dn = diff(&a, &b, &mut d_got);
                let dr = diff_scalar(&a, &b, &mut d_ref);
                assert_eq!(&d_got[..dn], &d_ref[..dr], "diff n={n} mode={mode}");

                let mut u_got = vec![0u32; a.len() + b.len()];
                let mut u_ref = vec![0u32; a.len() + b.len()];
                let un = union(&a, &b, &mut u_got);
                let ur = union_scalar(&a, &b, &mut u_ref);
                assert_eq!(&u_got[..un], &u_ref[..ur], "union n={n} mode={mode}");
            }
        }
    }

    #[test]
    #[ignore = "microbenchmark: run with cargo test --release -p zm-core --locked bench_index_kernels -- --ignored --nocapture"]
    fn bench_index_kernels() {
        use std::{hint::black_box, mem::MaybeUninit};
        fn cpu_ns() -> u64 {
            let mut ts = MaybeUninit::uninit();
            // SAFETY: CLOCK_THREAD_CPUTIME_ID populates the timespec on success.
            unsafe {
                assert_eq!(
                    libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, ts.as_mut_ptr()),
                    0
                );
                let t = ts.assume_init();
                (t.tv_sec as u64) * 1_000_000_000 + (t.tv_nsec as u64)
            }
        }
        fn paired<T>(scale: usize, mut f: impl FnMut() -> T) -> (f64, f64) {
            let mut times = [Vec::new(), Vec::new()];
            let batch = 64usize.max(16384 / scale.max(1));
            for iter in 0..11 {
                for mode in [iter % 2, 1 - (iter % 2)] {
                    crate::kernel::set_enabled(mode != 0);
                    for _ in 0..batch {
                        black_box(f());
                    }
                    let start = cpu_ns();
                    let mut count = 0usize;
                    loop {
                        for _ in 0..batch {
                            black_box(f());
                        }
                        count += batch;
                        let el = cpu_ns() - start;
                        if el >= 3_000_000 {
                            times[mode].push(el as f64 / count as f64);
                            break;
                        }
                    }
                }
            }
            crate::kernel::set_enabled(cfg!(zero_native));
            times[0].sort_unstable_by(f64::total_cmp);
            times[1].sort_unstable_by(f64::total_cmp);
            (times[0][5], times[1][5])
        }
        let mut seed = 0xdead_beef_cafe_1234u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for &n in &[16usize, 32, 64, 128, 256, 512, 1024, 4096] {
            let pool = 256usize;
            let mut pairs = Vec::with_capacity(pool);
            for _ in 0..pool {
                let mut a = Vec::with_capacity(n);
                let mut b = Vec::with_capacity(n);
                let mut cur = 10u32;
                while a.len() < n || b.len() < n {
                    cur += 1 + (next() % 3) as u32;
                    if a.len() < n && (b.len() == n || next() & 1 == 0) {
                        a.push(cur);
                    } else {
                        b.push(cur);
                    }
                }
                pairs.push((a, b));
            }
            let mut out_u = vec![0u32; 2 * n];
            let mut out_d = vec![0u32; n];
            let mut idx = 0usize;
            let (ru, zu) = paired(n, || {
                idx = (idx + 1) & (pool - 1);
                union(
                    black_box(&pairs[idx].0),
                    black_box(&pairs[idx].1),
                    black_box(&mut out_u),
                )
            });
            let (rd, zd) = paired(n, || {
                idx = (idx + 1) & (pool - 1);
                diff(
                    black_box(&pairs[idx].0),
                    black_box(&pairs[idx].1),
                    black_box(&mut out_d),
                )
            });
            println!(
                "n={n:4} | union: rust={ru:7.1}ns zero={zu:7.1}ns ({:.2}x) | diff: rust={rd:7.1}ns zero={zd:7.1}ns ({:.2}x)",
                ru / zu,
                rd / zd
            );
        }
        let buf: Vec<u8> = (0..16384).map(|i| (i * 37 % 127) as u8).collect();
        for &n in &[
            16usize, 32, 64, 100, 127, 128, 152, 191, 192, 200, 255, 256, 319, 511, 512, 1024, 4096,
        ] {
            let s = &buf[3..3 + n];
            let (ra, za) = paired(n / 8, || crate::kernel::ascii(black_box(s)));
            println!(
                "ascii len={n:4} | rust={ra:6.2}ns zero={za:6.2}ns ({:.2}x)",
                ra / za
            );
        }
    }
}

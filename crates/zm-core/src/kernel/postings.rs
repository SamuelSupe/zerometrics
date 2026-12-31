//! Set operations over strictly increasing series IDs, without decoding Roaring containers.
#[cfg(zero_native)]
link_leaves!(
    "intersect",
    "archive_filter",
    "postings_diff",
    "postings_union"
);

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_archive_filter(a: *const u32, bytes: usize, b: *const u32) -> u64;
    fn zm_intersect(a: *const u32, bytes: usize, b: *const u32, out: *mut u32) -> usize;
    fn zm_postings_diff(
        a: *const u32,
        bytes: usize,
        b: *const u32,
        out: *mut u32,
        cursors: *mut u32,
    ) -> usize;
    fn zm_postings_union(
        a: *const u32,
        bytes: usize,
        b: *const u32,
        out: *mut u32,
        state: *mut u32,
    ) -> usize;
}

pub fn intersect(mut a: &[u32], mut b: &[u32], out: &mut [u32]) -> usize {
    let mut written = 0;
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 16 {
            let n = a.len().min(b.len()).min(128);
            let dst = &mut out[written..written + n];
            called!(INTERSECT);
            // SAFETY: both inputs and the disjoint output span n complete
            // u32 words. The leaf emits each shared ID at most once.
            written += unsafe { zm_intersect(a.as_ptr(), n * 4, b.as_ptr(), dst.as_mut_ptr()) };
            // A longer list can still match IDs beyond the smaller last
            // element. Keep that suffix for the next comparison.
            let end = a[n - 1].min(b[n - 1]);
            let used = |v: &[u32]| {
                if v[n - 1] == end {
                    n
                } else {
                    v[..n].partition_point(|&id| id <= end)
                }
            };
            a = &a[used(a)..];
            b = &b[used(b)..];
        }
    }
    while let (Some(&x), Some(&y)) = (a.first(), b.first()) {
        if x == y {
            out[written] = x;
            written += 1;
        }
        if x <= y {
            a = &a[1..];
        }
        if y <= x {
            b = &b[1..];
        }
    }
    written
}

/// Compute the sorted set difference `a \ b` of two strictly increasing `u32`
/// posting slices into `out` (which must have capacity `>= a.len()`).
/// Returns the number of written elements.
pub fn diff(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    assert!(out.len() >= a.len(), "postings::diff output too small");
    #[cfg(zero_native)]
    if a.len().min(b.len()) >= 16 && super::enabled() {
        let (mut a, mut b) = (a, b);
        let mut written = 0usize;
        let mut cursors = [0u32; 2];
        while a.len().min(b.len()) >= 16 {
            let n = a.len().min(b.len()).min(1024) & !3;
            let dst = &mut out[written..written + n];
            called!(POSTINGS_DIFF);
            // SAFETY: `a[..n]`, `b[..n]`, and `dst[..n]` each span `n * 4 <= 4096`
            // bytes and `dst` is disjoint from `a`, `b`, and `cursors` (8 bytes).
            let w = unsafe {
                zm_postings_diff(
                    a.as_ptr(),
                    n * 4,
                    b.as_ptr(),
                    dst.as_mut_ptr(),
                    cursors.as_mut_ptr(),
                )
            };
            debug_assert!(w <= n);
            written += w;
            let ai = cursors[0] as usize;
            let bi = cursors[1] as usize;
            debug_assert!(ai <= n && bi <= n);
            if ai == 0 && bi == 0 {
                // Rare wide-gap block: `a[0..4]` spans all of `b[0..n]`.
                // Finish those 4 elements against their overlapping prefix of `b`.
                let end_a = a[3];
                let b_end = b.partition_point(|&v| v <= end_a);
                written += diff_scalar(&a[..4], &b[..b_end], &mut out[written..]);
                a = &a[4..];
                b = &b[b_end..];
            } else {
                a = &a[ai..];
                b = &b[bi..];
            }
        }
        return written + diff_scalar(a, b, &mut out[written..]);
    }
    diff_scalar(a, b, out)
}

#[inline]
fn diff_scalar(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    let (mut i, mut j, mut k) = (0, 0, 0);
    while i < a.len() && j < b.len() {
        let x = a[i];
        let y = b[j];
        if x < y {
            out[k] = x;
            k += 1;
            i += 1;
        } else if x > y {
            j += 1;
        } else {
            i += 1;
            j += 1;
        }
    }
    if i < a.len() {
        let rem = &a[i..];
        out[k..k + rem.len()].copy_from_slice(rem);
        k += rem.len();
    }
    k
}

/// Compute the sorted deduplicated union `a ∪ b` of two strictly increasing
/// `u32` posting slices into `out` (which must have capacity `>= a.len() + b.len()`).
/// Returns the number of written elements.
pub fn union(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    let need = a
        .len()
        .checked_add(b.len())
        .expect("postings::union length overflow");
    assert!(out.len() >= need, "postings::union output too small");
    #[cfg(zero_native)]
    if a.len().min(b.len()) >= 32 && super::enabled() {
        let mut a = a;
        let mut b = b;
        // Emit the smallest element first so `prev` is strictly less than every
        // remaining element (avoiding any sentinel collision with 0 or u32::MAX).
        let x0 = a[0];
        let y0 = b[0];
        let first = x0.min(y0);
        out[0] = first;
        let mut written = 1usize;
        a = &a[usize::from(x0 <= y0)..];
        b = &b[usize::from(y0 <= x0)..];
        // Seed the 4-element sorted carry vector from `a[..4]`.
        let mut state = [a[0], a[1], a[2], a[3], first, 0, 0, 0];
        a = &a[4..];
        while a.len() >= 4 && b.len() >= 4 {
            let n = a.len().min(b.len()).min(1024) & !3;
            let dst = &mut out[written..written + n];
            called!(POSTINGS_UNION);
            // SAFETY: `a[..n]`, `b[..n]`, and `dst[..n]` each span `n * 4 <= 4096`
            // bytes, `state` is 32 bytes, and `dst`/`state` are disjoint from all
            // other pointers.
            let w = unsafe {
                zm_postings_union(
                    a.as_ptr(),
                    n * 4,
                    b.as_ptr(),
                    dst.as_mut_ptr(),
                    state.as_mut_ptr(),
                )
            };
            debug_assert!(w <= n);
            written += w;
            let ai = state[5] as usize;
            let bi = state[6] as usize;
            debug_assert!(ai <= n && bi <= n && (ai > 0 || bi > 0));
            a = &a[ai..];
            b = &b[bi..];
        }
        // Drain the 4-element carry (deduplicating any internal duplicates or `<= prev`)
        // together with the <= 3 element exhausted tail and the remaining slice.
        let prev = state[4];
        let mut carry_dedup = [0u32; 4];
        let mut cn = 0usize;
        let mut last = prev;
        for &v in &state[..4] {
            if v > last {
                carry_dedup[cn] = v;
                cn += 1;
                last = v;
            }
        }
        let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
        let mut si = 0usize;
        while si < short.len() && short[si] <= prev {
            si += 1;
        }
        let mut small_buf = [0u32; 7];
        let sn = union_scalar(&carry_dedup[..cn], &short[si..], &mut small_buf);
        let mut li = 0usize;
        while li < long.len() && long[li] <= prev {
            li += 1;
        }
        return written + union_scalar(&small_buf[..sn], &long[li..], &mut out[written..]);
    }
    union_scalar(a, b, out)
}

#[inline]
fn union_scalar(a: &[u32], b: &[u32], out: &mut [u32]) -> usize {
    let (mut i, mut j, mut k) = (0, 0, 0);
    while i < a.len() && j < b.len() {
        let x = a[i];
        let y = b[j];
        if x < y {
            out[k] = x;
            i += 1;
        } else if y < x {
            out[k] = y;
            j += 1;
        } else {
            out[k] = x;
            i += 1;
            j += 1;
        }
        k += 1;
    }
    if i < a.len() {
        let rem = &a[i..];
        out[k..k + rem.len()].copy_from_slice(rem);
        k += rem.len();
    } else if j < b.len() {
        let rem = &b[j..];
        out[k..k + rem.len()].copy_from_slice(rem);
        k += rem.len();
    }
    k
}

/// Determine whether two sorted ID lists intersect without allocating
/// the intersection. Keep any suffix beyond the smaller last ID.
pub fn overlaps(a: &[u32], b: &[u32]) -> bool {
    #[cfg(zero_native)]
    let (mut a, mut b) = (a, b);
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 8 {
            let n = a.len().min(b.len()).min(128);
            called!(ARCHIVE_FILTER);
            // SAFETY: both spans contain n complete u32 values. At
            // most 2*n iterations are needed before one span is empty.
            if unsafe { zm_archive_filter(a.as_ptr(), n * 4, b.as_ptr()) } != 0 {
                return true;
            }
            let last = a[n - 1].min(b[n - 1]);
            a = &a[a[..n].partition_point(|&v| v <= last)..];
            b = &b[b[..n].partition_point(|&v| v <= last)..];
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

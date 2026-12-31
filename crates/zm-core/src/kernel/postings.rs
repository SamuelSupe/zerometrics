//! Intersect strictly increasing series IDs, without decoding Roaring containers.
#[cfg(zero_native)]
link_leaves!("intersect", "archive_filter");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_archive_filter(a: *const u32, bytes: usize, b: *const u32) -> u64;
    fn zm_intersect(a: *const u32, bytes: usize, b: *const u32, out: *mut u32) -> usize;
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
}

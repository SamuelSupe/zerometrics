/// The two words are the sparse bucket index and the bits of its count.
/// Decoded nonempty histogram buckets have strictly positive counts.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Bucket {
    pub index: i64,
    pub count: f64,
}

#[cfg(zero_native)]
link_leaves!("bucket_check", "histogram_merge", "bucket_deltas");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_histogram_merge(a: *mut i64, bytes: usize, b: *const i64) -> u64;
    fn zm_bucket_check(old: *const Bucket, new: *const Bucket, bytes: usize) -> u64;
    fn zm_bucket_deltas(
        counts: *const u64,
        bytes: usize,
        out: *mut i64,
        init_last: *const u64,
    ) -> u64;
}

/// Convert unsigned OTLP dense bucket counts into signed adjacent deltas, rejecting any
/// count exceeding `i64::MAX`. Returns `None` on overflow.
pub fn bucket_deltas(counts: &[u64]) -> Option<Vec<i64>> {
    if counts.is_empty() {
        return Some(Vec::new());
    }
    let mut out: Vec<i64> = Vec::with_capacity(counts.len());
    #[cfg(not(zero_native))]
    let (i, last) = (0usize, 0u64);
    #[cfg(zero_native)]
    let (mut i, mut last) = (0usize, 0u64);
    #[cfg(zero_native)]
    if counts.len() >= 16 && super::enabled() {
        while counts.len() - i >= 8 {
            let n = (counts.len() - i).min(512) & !7;
            called!(BUCKET_DELTAS);
            // SAFETY: `counts[i..i+n]` has `n*8 <= 4096` readable bytes; `out` has capacity for all elements.
            let overflow = unsafe {
                zm_bucket_deltas(
                    counts.as_ptr().add(i),
                    n * 8,
                    out.as_mut_ptr().add(i),
                    &last,
                )
            };
            if overflow != 0 {
                return None;
            }
            // SAFETY: leaf initialized `[i..i+n]`.
            unsafe { out.set_len(i + n) };
            last = counts[i + n - 1];
            i += n;
        }
    }
    let mut prev = last as i64;
    for &v in &counts[i..] {
        let cur = i64::try_from(v).ok()?;
        out.push(cur - prev);
        prev = cur;
    }
    Some(out)
}

/// Add identically laid out histogram deltas. Stop before overwriting
/// the first overflowing bucket, as in the scalar checked-add loop.
pub fn add_deltas(a: &mut [i64], b: &[i64]) -> bool {
    assert_eq!(a.len(), b.len());
    #[cfg(zero_native)]
    if super::enabled() && a.len() >= 4 {
        for (x, y) in a.chunks_mut(512).zip(b.chunks(512)) {
            called!(HISTOGRAM_MERGE);
            // SAFETY: two disjoint slices, each spanning at most 512
            // complete 64-bit counters. Only the first is writable.
            if unsafe { zm_histogram_merge(x.as_mut_ptr(), x.len() * 8, y.as_ptr()) } == 0 {
                return false;
            }
        }
        return true;
    }
    for (v, &other) in a.iter_mut().zip(b) {
        let Some(value) = v.checked_add(other) else {
            return false;
        };
        *v = value;
    }
    true
}

/// True when every index matches and the corresponding *unsigned bit
/// pattern* did not decrease. Different sparse layouts require a merge walk.
#[inline]
pub fn bucket_bits_advance(old: &[Bucket], new: &[Bucket]) -> bool {
    if old.len() != new.len() {
        return false;
    }
    #[cfg(not(zero_native))]
    let start = 0;
    #[cfg(zero_native)]
    let mut start = 0;
    #[cfg(zero_native)]
    if old.len() >= 12 && super::enabled() {
        const {
            assert!(size_of::<Bucket>() == 16);
            assert!(std::mem::offset_of!(Bucket, index) == 0);
            assert!(std::mem::offset_of!(Bucket, count) == 8);
        }
        while old.len() - start >= 4 {
            let n = (old.len() - start).min(256) & !3;
            called!(BUCKET_CHECK);
            // SAFETY: both spans have n complete records. Unaligned,
            // overlapping read-only inputs are permitted by the contract.
            if unsafe { zm_bucket_check(old[start..].as_ptr(), new[start..].as_ptr(), n * 16) } != 0
            {
                return false;
            }
            start += n;
        }
    }
    old[start..]
        .iter()
        .zip(&new[start..])
        .all(|(a, b)| a.index == b.index && a.count.to_bits() <= b.count.to_bits())
}

#[cfg(test)]
#[test]
fn aligned_histograms_stop_at_the_first_signed_overflow() {
    let mut a = vec![3i64; 1031];
    let b = (0..1031).map(|i| (i % 19) - 9).collect::<Vec<_>>();
    assert!(add_deltas(&mut a, &b));
    assert!(a.iter().zip(&b).all(|(x, y)| *x == 3 + y));
    for (at, v, increment) in [
        (0, i64::MAX, 1),
        (511, i64::MIN, -1),
        (512, i64::MAX, 2),
        (1030, i64::MIN, -2),
    ] {
        a.fill(0);
        a[at] = v;
        let delta = vec![increment; a.len()];
        assert!(!add_deltas(&mut a, &delta));
        assert!(a[..at].iter().all(|&n| n == increment));
        assert_eq!(a[at], v);
        assert!(a[at + 1..].iter().all(|&n| n == 0));
    }
}

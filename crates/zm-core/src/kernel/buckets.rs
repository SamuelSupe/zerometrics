#[cfg(zero_native)]
use super::ffi;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Bucket {
    pub index: i64,
    pub count: f64,
}

pub fn bucket_deltas(counts: &[u64]) -> Option<Vec<i64>> {
    if counts.is_empty() {
        return Some(Vec::new());
    }
    #[allow(unused_mut)]
    let (mut out, mut ok, mut last) = (Vec::<i64>::with_capacity(counts.len()), true, 0u64);
    let done = native_chunks!(counts.len(), 16, 8, 512, |i, n| {
        called!(BUCKET_DELTAS);
        ok = unsafe {
            ffi::zm_bucket_deltas(
                counts.as_ptr().add(i),
                n * 8,
                out.as_mut_ptr().add(i),
                &last,
            )
        } == 0;
        if ok {
            unsafe {
                out.set_len(i + n);
            }
            last = counts[i + n - 1];
        }
        ok
    });
    if !ok {
        return None;
    }
    let mut prev = last as i64;
    for &v in &counts[done..] {
        let cur = i64::try_from(v).ok()?;
        out.push(cur - prev);
        prev = cur;
    }
    Some(out)
}

pub fn add_deltas(a: &mut [i64], b: &[i64]) -> bool {
    assert_eq!(a.len(), b.len());
    #[cfg(zero_native)]
    if super::enabled() && a.len() >= 4 {
        return a.chunks_mut(512).zip(b.chunks(512)).all(|(x, y)| {
            called!(HISTOGRAM_MERGE);
            unsafe { ffi::zm_histogram_merge(x.as_mut_ptr(), x.len() * 8, y.as_ptr()) != 0 }
        });
    }
    for (v, &o) in a.iter_mut().zip(b) {
        let Some(val) = v.checked_add(o) else {
            return false;
        };
        *v = val;
    }
    true
}

#[inline]
pub fn bucket_bits_advance(old: &[Bucket], new: &[Bucket]) -> bool {
    if old.len() != new.len() {
        return false;
    }
    #[allow(unused_mut)]
    let mut ok = true;
    let done = native_chunks!(old.len(), 12, 4, 256, |i, n| {
        const {
            assert!(
                size_of::<Bucket>() == 16
                    && std::mem::offset_of!(Bucket, index) == 0
                    && std::mem::offset_of!(Bucket, count) == 8
            );
        }
        called!(BUCKET_CHECK);
        ok = unsafe { ffi::zm_bucket_check(old[i..].as_ptr(), new[i..].as_ptr(), n * 16) } == 0;
        ok
    });
    ok && old[done..]
        .iter()
        .zip(&new[done..])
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

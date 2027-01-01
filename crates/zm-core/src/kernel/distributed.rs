//! Shared-nothing distributed leaves: rendezvous hashing, dedup masks, replica/block comparison.
#[cfg(zero_native)]
use super::ffi;
use crate::model::Point;

fn cost([sig, exp]: [u64; 2]) -> u64 {
    let (mut norm, mut frac) = (u128::from(sig), 0u64);
    for _ in 0..32 {
        norm = (norm * norm) >> 63;
        frac <<= 1;
        if norm >= (1u128 << 64) {
            norm >>= 1;
            frac |= 1;
        }
    }
    exp - frac
}

pub fn rendezvous(hashes: &[u64], scores: &mut [u64]) {
    assert_eq!(hashes.len(), scores.len());
    let mut buf = [[0; 2]; 64];
    for (hs, ss) in hashes.chunks(64).zip(scores.chunks_mut(64)) {
        let lanes = &mut buf[..hs.len()];
        for (l, &h) in lanes.iter_mut().zip(hs) {
            let x = h.max(1);
            let z = x.leading_zeros();
            *l = [x << z, (u64::from(z) + 1) << 32];
        }
        #[cfg(zero_native)]
        if super::enabled() {
            called!(RENDEZVOUS);
            unsafe { ffi::zm_rendezvous(lanes.as_mut_ptr(), std::mem::size_of_val(lanes)) };
            ss.iter_mut().zip(lanes).for_each(|(o, l)| *o = l[0]);
            continue;
        }
        ss.iter_mut()
            .zip(lanes.iter())
            .for_each(|(o, &l)| *o = cost(l));
    }
}

#[cfg(zero_native)]
const _: () = assert!(
    size_of::<Point>() == 32
        && std::mem::offset_of!(Point, ts) == 0
        && std::mem::offset_of!(Point, bits) == 8
        && size_of::<usize>() == 8
);

pub fn run_starts(rows: &[Point], previous: u64) -> u64 {
    assert!(rows.len() <= 64);
    #[cfg(zero_native)]
    if super::enabled() && rows.len() >= 4 {
        let mut st = [previous, 0];
        called!(TIMESTAMP_DEDUP);
        unsafe { ffi::zm_timestamp_dedup(rows.as_ptr().cast(), rows.len() * 32, &mut st) };
        return st[1];
    }
    let (mut last, mut mask) = (previous, 0);
    for (i, row) in rows.iter().enumerate() {
        let t = row.ts as u64;
        mask |= u64::from(t != last) << i;
        last = t;
    }
    mask
}

pub fn same_points(a: &[Point], b: &[Point]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg(zero_native)]
    if super::enabled() && a.len() >= 4 {
        let ok = a.chunks(128).zip(b.chunks(128)).all(|(x, y)| {
            called!(REPLICA_COMPARE);
            unsafe {
                ffi::zm_replica_compare(x.as_ptr().cast(), x.len() * 32, y.as_ptr().cast()) != 0
            }
        });
        return ok && a.iter().zip(b).all(|(x, y)| x.detail == y.detail);
    }
    a == b
}

pub fn covered(copies: &[usize], minimum: usize) -> bool {
    #[cfg(zero_native)]
    if super::enabled() && copies.len() >= 4 {
        return copies.chunks(512).all(|p| {
            called!(INTERVAL_COVERAGE);
            unsafe { ffi::zm_interval_coverage(p.as_ptr(), p.len() * 8, &minimum) != 0 }
        });
    }
    copies.iter().all(|n| *n >= minimum)
}

pub fn same_block(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg(zero_native)]
    if super::enabled() {
        let full = a.len() & !15;
        let ok = a[..full]
            .chunks(4096)
            .zip(b[..full].chunks(4096))
            .all(|(x, y)| {
                called!(BLOCK_DIFF);
                unsafe { ffi::zm_block_diff(x.as_ptr(), x.len(), y.as_ptr()) == 0 }
            });
        return ok && a[full..] == b[full..];
    }
    a == b
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scores_match_wide_integer_reference_including_normalization_edges() {
        let mut hashes = vec![0, 1, u64::MAX - 1, u64::MAX];
        for i in 0..64 {
            let bit = 1u64 << i;
            hashes.extend([bit - 1, bit, bit + 1]);
        }
        hashes.extend((0..1127u64).map(|i| xxhash_rust::xxh3::xxh3_64(&i.to_be_bytes())));
        let mut ranks = vec![0; hashes.len()];
        rendezvous(&hashes, &mut ranks);
        for (&hash, &rank) in hashes.iter().zip(&ranks) {
            let x = hash.max(1);
            let z = x.leading_zeros();
            let reference = cost([x << z, (u64::from(z) + 1) << 32]);
            assert_eq!(rank, reference, "hash {hash:x}");
        }
        assert_eq!(ranks[0], 64 << 32);
        assert_eq!(ranks[3], 1);
    }

    #[test]
    fn run_masks_keep_a_single_boundary_and_compare_complete_details() {
        let mut a = (0..259)
            .map(|i| Point {
                ts: (i + 1) / 3 - 40,
                bits: [super::super::STALE_BITS, 0, 1 << 63][(i % 3) as usize],
                detail: vec![i as u8].into_boxed_slice(),
            })
            .collect::<Vec<_>>();
        a[0].ts = i64::MIN;
        a[258].ts = i64::MAX;
        let mut previous = !a[0].ts as u64;
        let mut indices = Vec::new();
        for (base, chunk) in a.chunks(64).enumerate() {
            let mask = run_starts(chunk, previous);
            for i in 0..64 {
                if mask & (1 << i) != 0 {
                    indices.push(base * 64 + i);
                }
            }
            previous = chunk.last().unwrap().ts as u64;
        }
        let expected = (0..a.len())
            .filter(|&i| i == 0 || a[i - 1].ts != a[i].ts)
            .collect::<Vec<_>>();
        assert_eq!(indices, expected);
        assert!(same_points(&a, &a.clone()));
        for i in [0, 1, 63, 64, 126, 127, 128, 257, 258] {
            let mut b = a.clone();
            b[i].bits ^= 1 << 63;
            assert!(!same_points(&a, &b));
            b[i] = a[i].clone();
            b[i].detail[0] ^= 1;
            assert!(!same_points(&a, &b));
            b[i] = a[i].clone();
            b[i].ts ^= 1;
            assert!(!same_points(&a, &b));
        }
    }

    #[test]
    fn range_coverage_and_block_diff_include_cross_chunk_tails() {
        let mut counts = vec![3; 16384];
        assert!(covered(&counts, 3));
        for i in [0, 1, 511, 512, 1024, 16383] {
            counts[i] = 1;
            assert!(!covered(&counts, 2));
            assert!(covered(&counts, 1));
            counts[i] = 3;
        }
        let a = (0..8202).map(|i| i as u8).collect::<Vec<_>>();
        let mut b = a.clone();
        assert!(same_block(&a[1..], &b[1..]));
        for i in [1, 15, 16, 4095, 4096, 4097, 8192, 8201] {
            b[i] ^= 1;
            assert!(!same_block(&a[1..], &b[1..]));
            b[i] ^= 1;
        }
        assert!(!same_block(&a, &b[1..]));
    }
}

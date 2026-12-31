//! Shared Nothing leaves. The CPU ABI never contains an owned pointer,
//! a network handle or a tenant decision.
use crate::model::Point;

#[cfg(zero_native)]
link_leaves!(
    "rendezvous",
    "timestamp_dedup",
    "replica_compare",
    "interval_coverage",
    "block_diff"
);

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_rendezvous(lanes: *mut [u64; 2], bytes: usize);
    fn zm_timestamp_dedup(rows: *const u8, bytes: usize, state: *mut [u64; 2]);
    fn zm_replica_compare(a: *const u8, bytes: usize, b: *const u8) -> u64;
    fn zm_interval_coverage(copies: *const usize, bytes: usize, minimum: *const usize) -> u64;
    fn zm_block_diff(a: *const u8, bytes: usize, b: *const u8) -> u64;
}

// Exact Q32 -log2(U). The high bit of each widened square gives the
// next bit of log2(mantissa). No libm, architecture or rounding-mode ties.
fn cost([significand, exponent]: [u64; 2]) -> u64 {
    let mut norm = u128::from(significand);
    let mut fraction = 0u64;
    for _ in 0..32 {
        norm = (norm * norm) >> 63;
        fraction <<= 1;
        if norm >= (1u128 << 64) {
            norm >>= 1;
            fraction |= 1;
        }
    }
    exponent - fraction
}

pub fn rendezvous(hashes: &[u64], scores: &mut [u64]) {
    assert_eq!(hashes.len(), scores.len());
    let mut buf = [[0; 2]; 64];
    for (hashes, scores) in hashes.chunks(64).zip(scores.chunks_mut(64)) {
        let lanes = &mut buf[..hashes.len()];
        for (lane, &hash) in lanes.iter_mut().zip(hashes) {
            let x = hash.max(1);
            let z = x.leading_zeros();
            *lane = [x << z, (u64::from(z) + 1) << 32];
        }
        #[cfg(zero_native)]
        if super::enabled() {
            called!(RENDEZVOUS);
            // SAFETY: unique complete pairs, 16*n <= 1024. Both
            // implementations return the rank in the first word.
            unsafe { zm_rendezvous(lanes.as_mut_ptr(), std::mem::size_of_val(lanes)) };
            for (out, lane) in scores.iter_mut().zip(lanes) {
                *out = lane[0];
            }
            continue;
        }
        for (out, &lane) in scores.iter_mut().zip(lanes.iter()) {
            *out = cost(lane);
        }
    }
}

#[cfg(zero_native)]
const _: () = {
    assert!(size_of::<Point>() == 32);
    assert!(std::mem::offset_of!(Point, ts) == 0);
    assert!(std::mem::offset_of!(Point, bits) == 8);
    assert!(size_of::<usize>() == 8);
};

/// Mark the first element of each run, including runs spanning 64-row cuts.
pub fn run_starts(rows: &[Point], previous: u64) -> u64 {
    assert!(rows.len() <= 64);
    #[cfg(zero_native)]
    if super::enabled() && rows.len() >= 4 {
        let mut state = [previous, 0];
        called!(TIMESTAMP_DEDUP);
        // SAFETY: each 32-byte record has a timestamp at offset zero.
        // The 16-byte state is disjoint. No Box pointer crosses as a value.
        unsafe { zm_timestamp_dedup(rows.as_ptr().cast(), rows.len() * 32, &mut state) };
        return state[1];
    }
    let mut last = previous;
    let mut mask = 0;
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
        for (x, y) in a.chunks(128).zip(b.chunks(128)) {
            called!(REPLICA_COMPARE);
            // SAFETY: equal-sized slices of at most 4096 bytes. Only
            // timestamps and raw value bits are read by the leaf.
            if unsafe { zm_replica_compare(x.as_ptr().cast(), x.len() * 32, y.as_ptr().cast()) }
                == 0
            {
                return false;
            }
        }
        // A matching histogram sum alone cannot identify a sample.
        return a.iter().zip(b).all(|(x, y)| x.detail == y.detail);
    }
    a == b
}

/// Every virtual slot in the slice must have at least the requested votes.
pub fn covered(copies: &[usize], minimum: usize) -> bool {
    #[cfg(zero_native)]
    if super::enabled() && copies.len() >= 4 {
        return copies.chunks(512).all(|part| {
            called!(INTERVAL_COVERAGE);
            // SAFETY: the ABI is 64-bit. Each counter is a complete word
            // and the immutable threshold is separate from the slice.
            unsafe { zm_interval_coverage(part.as_ptr(), part.len() * 8, &minimum) != 0 }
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
        for (x, y) in a[..full].chunks(4096).zip(b[..full].chunks(4096)) {
            called!(BLOCK_DIFF);
            // SAFETY: possibly unaligned, read-only matching spans.
            // Each span consists entirely of complete 16-byte lanes.
            if unsafe { zm_block_diff(x.as_ptr(), x.len(), y.as_ptr()) } != 0 {
                return false;
            }
        }
        return a[full..] == b[full..];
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

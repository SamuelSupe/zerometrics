//! Statically verified zerolang leaves linked into the executable.
use crate::model::SampleRef;
use std::sync::atomic::{AtomicBool, Ordering};

// Optional counters are compiled out of the benchmark and release binaries.
#[cfg(feature = "profile-kernels")]
pub mod profile {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    macro_rules! counters {
        ($($id:ident),*) => {
            $(pub(super) static $id: AtomicU64=AtomicU64::new(0);)*
            pub fn calls()->impl Iterator<Item=(&'static str,u64)> {
                [$( (stringify!($id),$id.load(Relaxed)) ),*].into_iter()
            }
        };
    }
    counters!(
        ASCII,
        KEYDIFF,
        ZIP_TIMES,
        VOTE,
        RW_SAMPLES,
        ROUTE,
        INTERVALS,
        RENDEZVOUS,
        REPLICA_COMPARE,
        TIMESTAMP_DEDUP,
        INTERVAL_COVERAGE,
        HISTOGRAM_MERGE,
        BLOCK_DIFF,
        ARCHIVE_FILTER,
        INTERSECT,
        INVERSIONS,
        VALUE_INVERSIONS,
        FLOAT_FLAGS,
        MINIMUM,
        MAXIMUM,
        SUM_EXACT,
        AFFINE,
        EXPAND,
        FIRST_STALE,
        VARIATION,
        UNPACK,
        UNPACK_VALUES,
        PACK,
        PACK_WIDE,
        BUCKET_CHECK,
        FRESH,
        HEAD_RUN,
        WAL_GATHER,
        REPLICA_GATHER,
        INDEXED_EXPAND,
        QUERY_GATHER,
        INTEGER_CHECK,
        COLUMN_GATHER,
        ACCUMULATE,
        EVENTS,
        PACKED_FLAGS,
        PACKED_REDUCE,
        PACKED_BINS,
        KAHAN_SUM,
        LINEAR_REGRESSION,
        HIST_DECREASED,
        RW_V2_SAMPLES,
        BUCKET_DELTAS,
        XOR_DELTA_DECODE,
        TS_DELTA_ENCODE,
        TS_DELTA_DECODE,
        SAMPLE_TS_DELTA,
        JSON_SAFE,
        WELFORD_VAR4,
        POINT24_EXTREMA,
        POINT24_CLAMP,
        POINT24_DIV_SCALAR,
        HIST_SCALE,
        ASCII_SCAN,
        POSTINGS_DIFF,
        POSTINGS_UNION
    );
}

#[cfg(zero_native)]
macro_rules! called {
    ($name:ident) => {
        #[cfg(feature = "profile-kernels")]
        $crate::kernel::profile::$name.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
}

// Link the exact verifier output. No assembler instructions are embedded here.
#[cfg(zero_native)]
macro_rules! link_leaves {
    ($($name:literal),+ $(,)?) => {
        core::arch::global_asm!(concat!(
            ".pushsection .text.zm_leaf, \"ax\"\n",
            $(
                ".balign 32\n.globl zm_", $name, "\n.hidden zm_", $name, "\nzm_", $name, ":\n",
                ".incbin \"", env!("OUT_DIR"), "/", $name, ".bin\"\n",
            )+
            ".popsection\n"
        ));
    };
}

mod buckets;
pub use buckets::{add_deltas, bucket_deltas};
pub mod codec;
pub mod distributed;
mod extrema;
pub mod indexed;
mod pack;
pub mod packed;
#[cfg(test)]
mod parity_tests;
pub mod postings;
pub mod promql;
pub mod query;
#[cfg(zero_native)]
pub mod remote;
pub mod replicas;
#[cfg(zero_native)]
pub mod route;
pub mod steps;
mod unpack;
pub mod write;
pub use buckets::{Bucket, bucket_bits_advance};
pub use extrema::{FloatFlags, extreme, float_flags, sum_exact};
pub use pack::pack;
pub use unpack::Packed;

pub const STALE_BITS: u64 = 0x7ff0_0000_0000_0002;
static ENABLED: AtomicBool = AtomicBool::new(cfg!(zero_native));

#[cfg(zero_native)]
link_leaves!(
    "first_stale",
    "variation",
    "affine",
    "expand",
    "keydiff",
    "ascii",
    "ascii_scan",
    "json_safe",
    "inversions",
    "value_inversions",
);

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_keydiff(a: *const u8, b: *const u8, bytes: usize) -> u64;
    fn zm_ascii(a: *const u8, bytes: usize) -> u64;
    fn zm_ascii_scan(bytes: *const u8, len: usize) -> u64;
    fn zm_json_safe(bytes: *const u8, len: usize) -> u64;
    fn zm_inversions(a: *const [u64; 2], bytes: usize) -> u64;
    fn zm_value_inversions(a: *const [u64; 2], bytes: usize) -> u64;
    fn zm_first_stale(words: *const u64, bytes: usize) -> usize;
    fn zm_variation(words: *const u64, bytes: usize) -> u64;
    fn zm_affine(rows: *const u8, bytes: usize) -> u64;
    fn zm_expand(pairs: *mut [u64; 2], bytes: usize);
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on && cfg!(zero_native), Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// NEON TBL is available on AArch64. PSHUFB requires SSSE3 on x86-64.
#[cfg(zero_native)]
#[inline]
fn byte_shuffle_enabled() -> bool {
    #[cfg(target_arch = "x86_64")]
    if !std::is_x86_feature_detected!("ssse3") {
        return false;
    }
    enabled()
}

/// Check signed timestamp order before merging late samples into a plain series.
#[inline]
pub fn ordered(pairs: &[[u64; 2]]) -> bool {
    sorted_pairs::<false>(pairs)
}

/// Unsigned order of the raw bit patterns, only numeric order for nonnegative
/// finite values. The counter reducer checks that condition separately.
#[inline]
pub fn value_bits_ordered(pairs: &[[u64; 2]]) -> bool {
    sorted_pairs::<true>(pairs)
}

#[inline]
fn sorted_pairs<const VALUES: bool>(pairs: &[[u64; 2]]) -> bool {
    let key = |p: &[u64; 2]| if VALUES { p[1] } else { p[0] ^ (1u64 << 63) };
    #[cfg(zero_native)]
    if pairs.len() >= 16 && enabled() {
        let mut pairs = pairs;
        while pairs.len() >= 4 {
            let n = pairs.len().min(256) & !3;
            #[cfg(feature = "profile-kernels")]
            if VALUES {
                called!(VALUE_INVERSIONS);
            } else {
                called!(INVERSIONS);
            }
            // SAFETY: the leaf reads only complete groups of four 16-byte
            // pairs. It neither reads the next group nor writes to the input.
            let bad = unsafe {
                if VALUES {
                    zm_value_inversions(pairs.as_ptr(), n * 16)
                } else {
                    zm_inversions(pairs.as_ptr(), n * 16)
                }
            };
            if bad != 0 {
                return false;
            }
            if n == pairs.len() {
                return true;
            }
            if key(&pairs[n - 1]) > key(&pairs[n]) {
                return false;
            }
            pairs = &pairs[n..];
        }
        return pairs.is_sorted_by_key(key);
    }
    pairs.is_sorted_by_key(key)
}

/// A high bit in a length or a UTF-8 code unit selects full label validation.
#[inline]
pub fn ascii(bytes: &[u8]) -> bool {
    #[cfg(zero_native)]
    if bytes.len() >= 100 && enabled() {
        if bytes.len() >= 193 {
            if cfg!(target_arch = "x86_64") || (bytes.len() & 63) != 0 {
                let mut rest = bytes;
                while rest.len() >= 64 {
                    let n = rest.len().min(4096);
                    called!(ASCII_SCAN);
                    // SAFETY: contract bounds `64 <= n <= 4096`, pure read-only over `rest[..n]`.
                    if unsafe { zm_ascii_scan(rest.as_ptr(), n) } != 0 {
                        return false;
                    }
                    rest = &rest[n..];
                }
                return rest.is_ascii();
            }
        } else if matches!(bytes.len(), 100..=127 | 152..=191) {
            called!(ASCII);
            // SAFETY: read-only over the exact, possibly unaligned byte range
            // allowed by the leaf contract. Only its high result bit is used.
            return unsafe { zm_ascii(bytes.as_ptr(), bytes.len()) < 128 };
        }
    }
    bytes.is_ascii()
}

/// True iff every byte can be written directly inside a JSON string literal
/// without escaping (`b >= 0x20 && b != b'"' && b != b'\\'`).
#[inline]
pub fn is_json_safe(bytes: &[u8]) -> bool {
    #[cfg(zero_native)]
    if bytes.len() >= 16 && enabled() {
        let mut rest = bytes;
        while rest.len() >= 16 {
            let n = rest.len().min(4096);
            called!(JSON_SAFE);
            // SAFETY: contract bounds `16 <= n <= 4096`, pure read-only over `rest[..n]`.
            if unsafe { zm_json_safe(rest.as_ptr(), n) } != 0 {
                return false;
            }
            rest = &rest[n..];
        }
        return !rest.iter().any(|&b| b < 0x20 || b == b'"' || b == b'\\');
    }
    !bytes.iter().any(|&b| b < 0x20 || b == b'"' || b == b'\\')
}

/// The hash table narrows candidates. Only a full byte comparison can
/// establish series identity, including for an actual fingerprint collision.
#[inline]
pub fn key_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg(zero_native)]
    if (64..=4096).contains(&a.len()) && enabled() {
        called!(KEYDIFF);
        // SAFETY: the slices have equal, contract-bounded lengths. Full
        // 64-byte regions plus the final 64 cover unaligned, aliased keys.
        return unsafe { zm_keydiff(a.as_ptr(), b.as_ptr(), a.len()) == 0 };
    }
    a == b
}

/// Both the timestamp and the raw 64-bit value form arithmetic progressions,
/// modulo 2^64. The encoder separately checks timestamp ordering and side data.
#[inline]
pub fn affine(rows: &[SampleRef<'_>]) -> bool {
    if rows.len() < 3 {
        return true;
    }
    #[cfg(zero_native)]
    if rows.len() >= 24 && enabled() {
        const {
            assert!(size_of::<SampleRef>() == 32);
            assert!(std::mem::offset_of!(SampleRef, ts) == 0);
            assert!(std::mem::offset_of!(SampleRef, bits) == 8);
        }
        let mut tail = rows;
        loop {
            let part = &tail[..tail.len().min(128)];
            called!(AFFINE);
            // SAFETY: only bytes 0..16 of each 32-byte record are read. The
            // detail slice and all bytes outside the 4096-byte span are ignored.
            if unsafe { zm_affine(part.as_ptr().cast(), std::mem::size_of_val(part)) } != 0 {
                return false;
            }
            if tail.len() <= 128 {
                return true;
            }
            // The last two records fix the slope of the next chunk.
            tail = &tail[126..];
        }
    }
    let dt = rows[1].ts.wrapping_sub(rows[0].ts);
    let db = rows[1].bits.wrapping_sub(rows[0].bits);
    rows[1..]
        .windows(2)
        .all(|w| w[1].ts.wrapping_sub(w[0].ts) == dt && w[1].bits.wrapping_sub(w[0].bits) == db)
}

/// Append exact timestamp/value pairs directly into the query buffer.
#[inline]
pub fn expand(out: &mut Vec<[u64; 2]>, first: [u64; 2], delta: [u64; 2], count: usize) {
    out.reserve(count);
    #[cfg(zero_native)]
    if count >= 10 && enabled() {
        let mut done = 0;
        while done < count {
            let n = (count - done).min(256);
            let offset = done as u64;
            let start = [
                first[0].wrapping_add(delta[0].wrapping_mul(offset)),
                first[1].wrapping_add(delta[1].wrapping_mul(offset)),
            ];
            let len = out.len();
            let buf = &mut out.spare_capacity_mut()[..n];
            buf[0].write(start);
            if n > 1 {
                buf[1].write(delta);
                called!(EXPAND);
                // SAFETY: the leaf reads only the initialized first two pairs
                // and writes exactly n pairs, inside the reserved allocation.
                unsafe {
                    zm_expand(buf.as_mut_ptr().cast(), n * 16);
                }
            }
            // SAFETY: a lone tail was initialized by write(), longer slices by the leaf.
            unsafe {
                out.set_len(len + n);
            }
            done += n;
        }
        return;
    }
    out.extend((0..count as u64).map(|i| {
        [
            first[0].wrapping_add(i.wrapping_mul(delta[0])),
            first[1].wrapping_add(i.wrapping_mul(delta[1])),
        ]
    }));
}

#[inline]
pub fn first_stale(values: &[u64]) -> Option<usize> {
    #[cfg(zero_native)]
    if values.len() >= 12 && enabled() {
        for (i, chunk) in values.chunks(512).enumerate() {
            let n = std::mem::size_of_val(chunk);
            called!(FIRST_STALE);
            // SAFETY: each slice is aligned, read-only, and within the verified 4096-byte domain.
            let offset = unsafe { zm_first_stale(chunk.as_ptr(), n) };
            if offset < n {
                return Some(i * 512 + offset / 8);
            }
        }
        return None;
    }
    first_stale_rust(values)
}

#[inline]
pub fn first_stale_rust(values: &[u64]) -> Option<usize> {
    values.iter().position(|v| *v == STALE_BITS)
}

/// All bit positions that vary anywhere in this column. A zero result
/// permits an exact constant encoding, including signed zero and NaN payloads.
#[inline]
pub fn variation(values: &[u64]) -> u64 {
    let Some(&base) = values.first() else {
        return 0;
    };
    #[cfg(zero_native)]
    if values.len() >= 2048 && enabled() {
        let mut mask = 0;
        for chunk in values.chunks(512) {
            called!(VARIATION);
            // SAFETY: the verified leaf only reads whole words below the
            // 4096-byte bound. Also compare the base across chunk boundaries.
            mask |= unsafe { zm_variation(chunk.as_ptr(), std::mem::size_of_val(chunk)) };
            mask |= base ^ chunk[0];
        }
        return mask;
    }
    values.iter().fold(0, |m, v| m | (base ^ *v))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_key_comparison_covers_interiors_aliases_and_dispatch_edges() {
        let key: Vec<u8> = (0..=8192).map(|i| (i % 251) as u8).collect();
        for len in [
            0, 1, 63, 64, 65, 99, 100, 127, 128, 129, 191, 192, 193, 1023, 4095, 4096, 4097, 8192,
        ] {
            let a = &key[1..=len];
            assert!(key_equal(a, a));
            assert!(!key_equal(a, &key[..=len]));
            let mut b = a.to_vec();
            assert!(key_equal(a, &b));
            for i in (0..len).step_by(31) {
                b[i] ^= 0x80;
                assert!(!key_equal(a, &b), "len={len} at {i}");
                b[i] ^= 0x80;
            }
        }
    }

    #[test]
    fn signed_order_includes_chunk_boundaries_and_short_tails() {
        for n in [2, 3, 4, 15, 16, 17, 18, 255, 256, 257, 512, 513, 1027] {
            let mut a: Vec<_> = (0..n)
                .map(|i| [(i as i64 / 2 - 54) as u64, u64::MAX - i])
                .collect();
            a[0][0] = i64::MIN as u64;
            a[n as usize - 1][0] = i64::MAX as u64;
            assert!(ordered(&a));
            for i in 1..a.len() {
                let prior = (a[i - 1][0], a[i][0]);
                a[i - 1][0] = i64::MAX as u64;
                a[i][0] = i64::MIN as u64;
                assert!(!ordered(&a), "n={n}, inversion={i}");
                (a[i - 1][0], a[i][0]) = prior;
            }
        }
    }
    #[test]
    fn arithmetic_columns_keep_exact_bits_and_bridge_chunk_boundaries() {
        let first = [u64::MAX - 50, STALE_BITS];
        let delta = [113, 0xc0de_0304_0506_0708];
        for n in [
            0, 1, 2, 3, 64, 126, 127, 128, 129, 254, 255, 256, 257, 513, 4101,
        ] {
            let mut out = vec![[9, 17]];
            expand(&mut out, first, delta, n);
            assert_eq!(out.len(), n + 1);
            assert_eq!(out[0], [9, 17]);
            let mut p = first;
            let mut values = vec![];
            for &pt in &out[1..] {
                assert_eq!(pt, p);
                values.push(SampleRef {
                    ts: pt[0] as i64,
                    bits: pt[1],
                    detail: &[],
                });
                p = [p[0].wrapping_add(delta[0]), p[1].wrapping_add(delta[1])];
            }
            assert!(affine(&values));
            if n > 2 {
                for idx in [0, 1, 124, 126, 127, 128, 129, 252, 256, n - 1] {
                    if idx >= n {
                        continue;
                    }
                    values[idx].bits ^= 1;
                    assert!(!affine(&values));
                    values[idx].bits ^= 1;
                    values[idx].ts ^= 32;
                    assert!(!affine(&values));
                    values[idx].ts ^= 32;
                }
            }
        }
    }
    #[test]
    fn mask_matches_bitwise_reference_including_cross_chunk_changes() {
        for n in [0, 1, 2, 3, 31, 32, 511, 512, 513, 1024, 1025, 4097] {
            let mut words = vec![0x7654_3210_0000_ffff; n];
            assert_eq!(variation(&words), 0);
            if n > 512 {
                words[512..].fill(0x7654_3210_0001_ffff);
                assert_eq!(variation(&words), 0x10000);
            }
            for i in 0..n {
                words[i] ^= 1u64.rotate_left((i * 17) as u32);
                if i < 64 || i % 512 == 0 {
                    assert_eq!(
                        variation(&words),
                        words.iter().fold(0, |a, w| a | (w ^ words[0]))
                    );
                }
            }
        }
    }
    #[test]
    fn distinguishes_normal_nan_and_stale_across_leaf_boundaries() {
        assert_eq!(enabled(), cfg!(zero_native));
        for n in [0, 1, 7, 8, 31, 63, 511, 512, 513, 1024, 1025, 4097] {
            let mut data = vec![f64::NAN.to_bits(); n];
            assert_eq!(first_stale(&data), None);
            for i in (0..n).rev() {
                data[i] = STALE_BITS;
                assert_eq!(first_stale(&data), first_stale_rust(&data));
            }
        }
    }
    #[test]
    fn json_safe_leaf_matches_scalar_reference_for_all_bytes_and_lengths() {
        let scalar = |b: &[u8]| !b.iter().any(|&c| c < 0x20 || c == b'"' || c == b'\\');
        for n in [0, 1, 15, 16, 17, 31, 32, 33, 64, 127, 4096, 4097, 8200] {
            let mut buf = vec![b'a'; n];
            assert!(is_json_safe(&buf), "clean len={n}");
            if n > 0 {
                // High UTF-8 bytes >= 0x80 are valid unescaped JSON bytes.
                buf[n / 2] = 0xE4;
                assert!(is_json_safe(&buf), "utf8 len={n}");
                buf[n / 2] = b'a';
                for bad in [0x00u8, 0x09, 0x0a, 0x0d, 0x1f, b'"', b'\\'] {
                    for pos in [0, n / 2, n - 1] {
                        buf[pos] = bad;
                        assert_eq!(
                            is_json_safe(&buf),
                            scalar(&buf),
                            "bad={bad:#x} pos={pos} len={n}"
                        );
                        buf[pos] = b'a';
                    }
                }
            }
        }
    }
}

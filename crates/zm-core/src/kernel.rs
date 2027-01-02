//! Statically verified zerolang leaves linked into the executable.
use crate::model::SampleRef;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "profile-kernels")]
pub mod profile {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    macro_rules! counters {
        ($($id:ident),* $(,)?) => {
            $(pub(super) static $id: AtomicU64 = AtomicU64::new(0);)*
            pub fn calls() -> impl Iterator<Item = (&'static str, u64)> {
                [$((stringify!($id), $id.load(Relaxed))),*].into_iter()
            }
        };
    }
    counters! {
        ASCII, KEYDIFF, ZIP_TIMES, VOTE, RW_SAMPLES, ROUTE, INTERVALS, RENDEZVOUS, REPLICA_COMPARE,
        TIMESTAMP_DEDUP, INTERVAL_COVERAGE, HISTOGRAM_MERGE, BLOCK_DIFF, ARCHIVE_FILTER, INTERSECT,
        INVERSIONS, VALUE_INVERSIONS, FLOAT_FLAGS, MINIMUM, MAXIMUM, SUM_EXACT, AFFINE, EXPAND,
        FIRST_STALE, VARIATION, UNPACK, UNPACK_VALUES, PACK, PACK_WIDE, BUCKET_CHECK, FRESH,
        HEAD_RUN, WAL_GATHER, REPLICA_GATHER, INDEXED_EXPAND, QUERY_GATHER, INTEGER_CHECK,
        COLUMN_GATHER, ACCUMULATE, EVENTS, PACKED_FLAGS, PACKED_REDUCE, PACKED_BINS, KAHAN_SUM,
        LINEAR_REGRESSION, HIST_DECREASED, RW_V2_SAMPLES, BUCKET_DELTAS, XOR_DELTA_DECODE,
        TS_DELTA_ENCODE, TS_DELTA_DECODE, SAMPLE_TS_DELTA, JSON_SAFE, WELFORD_VAR4, POINT24_EXTREMA,
        POINT24_CLAMP, POINT24_DIV_SCALAR, HIST_SCALE, ASCII_SCAN, POSTINGS_DIFF, POSTINGS_UNION,
        TRANSPOSE_U32, UNTRANSPOSE_U32, TRANSPOSE_U64, UNTRANSPOSE_U64, FIND_DELIM4, PARSE_U64_DIGITS,
        SCALED_DOD_CHECK, SCALED_DOD_RECONSTRUCT, DENSE_EXTREMA, DENSE_BINOP_F64, DENSE_WELFORD,
        HIST_COMBINE_KAHAN
    }
}

#[cfg(zero_native)]
macro_rules! called {
    ($name:ident) => {
        #[cfg(feature = "profile-kernels")]
        $crate::kernel::profile::$name.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
}

macro_rules! native_chunks {
    ($len:expr, $min:expr, $step:expr, $max:expr, |$i:ident, $n:ident| $body:expr) => {{
        #[cfg(zero_native)]
        {
            $crate::kernel::chunks($len, $min, $step, $max, |$i, $n| $body)
        }
        #[cfg(not(zero_native))]
        {
            0usize
        }
    }};
}

#[cfg(zero_native)]
macro_rules! c_abi {
    ($($(#[$a:meta])* struct $n:ident { $($f:ident: $t:ty),* $(,)? })*) => {
        $($(#[$a])* #[repr(C)] struct $n { $($f: $t),* })*
    };
}

#[cfg(zero_native)]
macro_rules! link_leaves {
    ($($name:literal),+ $(,)?) => {
        core::arch::global_asm!(concat!(
            ".pushsection .text.zm_leaf, \"ax\"\n",
            $(".balign 32\n.globl zm_", $name, "\n.hidden zm_", $name, "\nzm_", $name, ":\n.incbin \"", env!("OUT_DIR"), "/", $name, ".bin\"\n",)+
            ".popsection\n"
        ));
    };
}

mod buckets;
pub use buckets::{Bucket, add_deltas, bucket_bits_advance, bucket_deltas};
pub mod codec;
pub mod distributed;
mod extrema;
pub use extrema::{FloatFlags, extreme, float_flags, sum_exact};
pub mod indexed;
pub mod miniblock;
mod pack;
pub use pack::pack;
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
pub mod scan;
pub mod steps;
mod unpack;
pub use unpack::Packed;
pub mod write;

pub const STALE_BITS: u64 = 0x7ff0_0000_0000_0002;
static ENABLED: AtomicBool = AtomicBool::new(cfg!(zero_native));

#[cfg(zero_native)]
pub(super) mod ffi {
    use super::{
        Bucket as Bkt,
        promql::{Point24 as P24, WelfordSlot as Ws},
        steps::Slot,
    };
    use crate::{
        layout::{Last, Row},
        model::{Input as In, Key},
    };
    type P = [u64; 2];
    type Cu = *const u8;
    type Mu = *mut u8;
    type C64 = *const u64;
    type M64 = *mut u64;
    type C32 = *const u32;
    type M32 = *mut u32;
    type Cf = *const f64;
    type Mf = *mut f64;
    type Cp = *const P24;
    type Ci = *const i64;
    link_leaves! {
        "first_stale", "variation", "affine", "expand", "keydiff", "ascii", "ascii_scan", "json_safe",
        "inversions", "value_inversions", "bucket_check", "histogram_merge", "bucket_deltas",
        "xor_delta_decode", "ts_delta_encode", "ts_delta_decode", "sample_ts_delta",
        "rendezvous", "timestamp_dedup", "replica_compare", "interval_coverage", "block_diff",
        "minimum", "maximum", "sum_exact", "float_flags", "indexed_expand", "pack", "pack_wide",
        "packed_flags", "packed_reduce", "packed_bins", "intersect", "archive_filter", "postings_diff",
        "postings_union", "kahan_sum", "linear_regression", "hist_decreased", "welford_var4",
        "point24_extrema", "point24_clamp", "point24_div_scalar", "hist_scale", "query_gather",
        "integer_check", "rw_samples", "rw_v2_samples", "zip_times", "vote", "intervals", "route",
        "accumulate", "events", "unpack", "unpack_values", "head_run", "replica_gather", "fresh",
        "wal_gather", "column_gather", "transpose_u32", "untranspose_u32", "transpose_u64",
        "untranspose_u64", "find_delim4", "parse_u64_digits", "scaled_dod_check",
        "scaled_dod_reconstruct", "dense_extrema", "dense_binop_f64", "dense_welford",
        "hist_combine_kahan"
    }
    macro_rules! ext {
        ($($(#[$a:meta])* fn $n:ident($($p:ident: $t:ty),*) $(-> $r:ty)?;)+) => {
            unsafe extern "C" { $($(#[$a])* pub(super) fn $n($($p: $t),*) $(-> $r)?;)+ }
        };
    }
    ext! {
        fn zm_keydiff(a: Cu, b: Cu, n: usize) -> u64;
        fn zm_ascii(a: Cu, n: usize) -> u64;
        fn zm_ascii_scan(a: Cu, n: usize) -> u64;
        fn zm_json_safe(a: Cu, n: usize) -> u64;
        fn zm_inversions(a: *const P, n: usize) -> u64;
        fn zm_value_inversions(a: *const P, n: usize) -> u64;
        fn zm_first_stale(w: C64, n: usize) -> usize;
        fn zm_variation(w: C64, n: usize) -> u64;
        fn zm_affine(r: Cu, n: usize) -> u64;
        fn zm_expand(p: *mut P, n: usize);
        fn zm_histogram_merge(a: *mut i64, n: usize, b: Ci) -> u64;
        fn zm_bucket_check(o: *const Bkt, nw: *const Bkt, n: usize) -> u64;
        fn zm_bucket_deltas(c: C64, n: usize, o: *mut i64, l: C64) -> u64;
        fn zm_xor_delta_decode(s: Cu, sf: usize, i: C64, o: usize, d: M64) -> i64;
        fn zm_ts_delta_encode(t: Ci, n: usize, d: Mu) -> usize;
        fn zm_ts_delta_decode(s: Cu, sf: usize, i: Ci, o: usize, d: *mut i64) -> i64;
        fn zm_sample_ts_delta(s: Cu, n: usize, d: Mu) -> usize;
        fn zm_rendezvous(l: *mut P, n: usize);
        fn zm_timestamp_dedup(r: Cu, n: usize, s: *mut P);
        fn zm_replica_compare(a: Cu, n: usize, b: Cu) -> u64;
        fn zm_interval_coverage(c: *const usize, n: usize, m: *const usize) -> u64;
        fn zm_block_diff(a: Cu, n: usize, b: Cu) -> u64;
        fn zm_minimum(b: C64, n: usize) -> u64;
        fn zm_maximum(b: C64, n: usize) -> u64;
        fn zm_sum_exact(b: C64, n: usize) -> u64;
        fn zm_float_flags(b: C64, n: usize) -> u64;
        fn zm_indexed_expand(d: *mut In, n: usize, s: Cu, st: usize, p: Cu) -> usize;
        fn zm_pack(d: Mu, n: usize, s: C64, st: usize, p: Cu) -> usize;
        fn zm_pack_wide(d: Mu, n: usize, s: C64, st: usize, p: Cu) -> usize;
        fn zm_packed_flags(s: Cu, n: usize, st: Mu, stride: usize);
        fn zm_packed_reduce(s: Cu, n: usize, st: Mu, stride: usize);
        #[cfg(target_arch = "aarch64")] fn zm_packed_bins(s: Cu, n: usize, d: Mu, a: Cu, g: usize, st: usize, l: usize) -> usize;
        #[cfg(not(target_arch = "aarch64"))] fn zm_packed_bins(s: Cu, n: usize, d: Mu, a: Cu, g: usize, st: usize) -> usize;
        fn zm_archive_filter(a: C32, n: usize, b: C32) -> u64;
        fn zm_intersect(a: C32, n: usize, b: C32, o: M32) -> usize;
        fn zm_postings_diff(a: C32, n: usize, b: C32, o: M32, c: M32) -> usize;
        fn zm_postings_union(a: C32, n: usize, b: C32, o: M32, s: M32) -> usize;
        fn zm_kahan_sum(a: Cp, b: Cp, c: Cp, d: Cp, l: usize, s: Mf);
        fn zm_linear_regression(p: Cp, l: usize, t: Ci, s: Mf);
        fn zm_hist_decreased(p: Cf, c: Cf, n: usize) -> u64;
        fn zm_welford_var4(a: Cp, b: Cp, c: Cp, d: Cp, l: usize, s: Mf);
        fn zm_point24_extrema(p: Cp, l: usize, s: M64) -> u64;
        fn zm_point24_clamp(p: *mut P24, l: usize, b: Cf);
        fn zm_point24_div_scalar(p: *mut P24, l: usize, s: Cf, r: u64);
        fn zm_hist_scale(b: Mf, n: usize, f: Cf, d: u64) -> u64;
        fn zm_query_gather(v: M64, n: usize, p: *const P, a: *const P) -> u64;
        fn zm_integer_check(v: C64, n: usize, l: C64) -> u64;
        fn zm_rw_samples(w: Cu, r: *mut In, k: *const Key) -> u64;
        fn zm_rw_v2_samples(w: Cu, r: *mut In, a: Mu, m: C64) -> u64;
        fn zm_intervals(i: *const P, n: usize, s: *mut P);
        fn zm_zip_times(a: *const P, n: usize, b: *const P, d: *mut P) -> u64;
        fn zm_vote(a: *const P, n: usize, b: *const P, c: *const P, d: *mut P) -> u64;
        fn zm_route(l: M64, o: usize, k: Cu, c: C64);
        fn zm_accumulate(s: *mut Slot, n: usize, r: Cf);
        fn zm_events(w: C64, n: usize, m: M64, c: u64);
        fn zm_unpack_values(d: M64, n: usize, s: Cu, st: usize, p: Cu) -> usize;
        fn zm_unpack(d: *mut P, n: usize, s: Cu, st: usize, p: Cu) -> usize;
        fn zm_fresh(l: *const Last, n: usize, t: Ci) -> u64;
        fn zm_wal_gather(d: M64, n: usize, s: *const In, st: *mut P) -> u64;
        fn zm_replica_gather(d: M64, n: usize, s: *const In, p: *const P, l: *const Last) -> u64;
        fn zm_head_run(d: *mut Row, n: usize, l: M32, s: C64, a: Cu, lt: *mut Last);
        fn zm_column_gather(d: M64, n: usize, s: Cu, st: *mut P) -> u64;
        fn zm_transpose_u32(s: C32, n: usize, p0: Mu, p1: Mu, p2: Mu, p3: Mu) -> usize;
        fn zm_untranspose_u32(d: M32, n: usize, p0: Cu, p1: Cu, p2: Cu, p3: Cu) -> usize;
        fn zm_transpose_u64(s: C64, db: usize, d: Mu, st: usize, n: usize) -> usize;
        fn zm_untranspose_u64(d: M64, sb: usize, s: Cu, st: usize, n: usize) -> usize;
        fn zm_find_delim4(b: Cu, n: usize, d: u64) -> usize;
        fn zm_parse_u64_digits(b: Cu, n: usize, o: M64) -> usize;
        fn zm_scaled_dod_check(w: C64, n: usize, s: Cf, o: *mut i64) -> usize;
        fn zm_scaled_dod_reconstruct(d: Ci, n: usize, st: *mut i64, s: Cf, o2: u64, o: M64);
        fn zm_dense_extrema(s: *mut Slot, n: usize, r: Cf, m: u64);
        fn zm_dense_binop_f64(d: Mf, n: usize, v: Cf, s: Cf, op: u64);
        fn zm_dense_welford(s: *mut Ws, n: usize, r: Cf, c: Cf);
        fn zm_hist_combine_kahan(d: Mf, c: Mf, s: Cf, n: usize, f: Cf, fl: u64) -> u64;
    }
}

pub fn set_enabled(on: bool) {
    ENABLED.store(on && cfg!(zero_native), Ordering::Relaxed);
}
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

#[cfg(zero_native)]
#[inline]
fn byte_shuffle_enabled() -> bool {
    #[cfg(target_arch = "x86_64")]
    if !std::is_x86_feature_detected!("ssse3") {
        return false;
    }
    enabled()
}

#[cfg(zero_native)]
#[inline]
pub(super) fn chunks(
    len: usize,
    min: usize,
    step: usize,
    max: usize,
    mut f: impl FnMut(usize, usize) -> bool,
) -> usize {
    if len < min || !enabled() {
        return 0;
    }
    let mut i = 0;
    while len - i >= step {
        let n = (len - i).min(max) & !(step - 1);
        if !f(i, n) {
            break;
        }
        i += n;
    }
    i
}

#[inline]
pub fn ordered(pairs: &[[u64; 2]]) -> bool {
    sorted_pairs::<false>(pairs)
}
#[inline]
pub fn value_bits_ordered(pairs: &[[u64; 2]]) -> bool {
    sorted_pairs::<true>(pairs)
}
#[inline]
fn sorted_pairs<const VALUES: bool>(pairs: &[[u64; 2]]) -> bool {
    let key = |p: &[u64; 2]| if VALUES { p[1] } else { p[0] ^ (1u64 << 63) };
    #[allow(unused_mut)]
    let mut ok = true;
    let done = native_chunks!(pairs.len(), 16, 4, 256, |i, n| {
        let p = unsafe { pairs.as_ptr().add(i) };
        let bad = if VALUES {
            called!(VALUE_INVERSIONS);
            unsafe { ffi::zm_value_inversions(p, n * 16) }
        } else {
            called!(INVERSIONS);
            unsafe { ffi::zm_inversions(p, n * 16) }
        };
        ok = bad == 0 && (i + n == pairs.len() || key(&pairs[i + n - 1]) <= key(&pairs[i + n]));
        ok
    });
    ok && pairs[done..].is_sorted_by_key(key)
}
#[inline]
pub fn ascii(bytes: &[u8]) -> bool {
    #[cfg(zero_native)]
    if bytes.len() >= 100 && enabled() {
        if bytes.len() >= 193 && (cfg!(target_arch = "x86_64") || (bytes.len() & 63) != 0) {
            let mut rest = bytes;
            while rest.len() >= 64 {
                let n = rest.len().min(4096);
                called!(ASCII_SCAN);
                if unsafe { ffi::zm_ascii_scan(rest.as_ptr(), n) } != 0 {
                    return false;
                }
                rest = &rest[n..];
            }
            return rest.is_ascii();
        }
        if matches!(bytes.len(), 100..=127 | 152..=191) {
            called!(ASCII);
            return unsafe { ffi::zm_ascii(bytes.as_ptr(), bytes.len()) < 128 };
        }
    }
    bytes.is_ascii()
}
#[inline]
pub fn is_json_safe(bytes: &[u8]) -> bool {
    #[allow(unused_mut)]
    let mut rest = bytes;
    #[cfg(zero_native)]
    if rest.len() >= 16 && enabled() {
        while rest.len() >= 16 {
            let n = rest.len().min(4096);
            called!(JSON_SAFE);
            if unsafe { ffi::zm_json_safe(rest.as_ptr(), n) } != 0 {
                return false;
            }
            rest = &rest[n..];
        }
    }
    !rest.iter().any(|&b| b < 0x20 || b == b'"' || b == b'\\')
}
#[inline]
pub fn key_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    #[cfg(zero_native)]
    if (64..=4096).contains(&a.len()) && enabled() {
        called!(KEYDIFF);
        return unsafe { ffi::zm_keydiff(a.as_ptr(), b.as_ptr(), a.len()) == 0 };
    }
    a == b
}
#[inline]
pub fn affine(rows: &[SampleRef<'_>]) -> bool {
    if rows.len() < 3 {
        return true;
    }
    #[cfg(zero_native)]
    if rows.len() >= 24 && enabled() {
        const {
            assert!(
                size_of::<SampleRef>() == 32
                    && std::mem::offset_of!(SampleRef, ts) == 0
                    && std::mem::offset_of!(SampleRef, bits) == 8
            );
        }
        let mut tail = rows;
        loop {
            let part = &tail[..tail.len().min(128)];
            called!(AFFINE);
            if unsafe { ffi::zm_affine(part.as_ptr().cast(), std::mem::size_of_val(part)) } != 0 {
                return false;
            }
            if tail.len() <= 128 {
                return true;
            }
            tail = &tail[126..];
        }
    }
    let (dt, db) = (
        rows[1].ts.wrapping_sub(rows[0].ts),
        rows[1].bits.wrapping_sub(rows[0].bits),
    );
    rows[1..]
        .windows(2)
        .all(|w| w[1].ts.wrapping_sub(w[0].ts) == dt && w[1].bits.wrapping_sub(w[0].bits) == db)
}
#[inline]
pub fn expand(out: &mut Vec<[u64; 2]>, first: [u64; 2], delta: [u64; 2], count: usize) {
    out.reserve(count);
    let step = |i: u64| {
        [
            first[0].wrapping_add(i.wrapping_mul(delta[0])),
            first[1].wrapping_add(i.wrapping_mul(delta[1])),
        ]
    };
    let done = native_chunks!(count, 10, 1, 256, |done, n| {
        let (len, buf) = (out.len(), &mut out.spare_capacity_mut()[..n]);
        buf[0].write(step(done as u64));
        if n > 1 {
            buf[1].write(delta);
            called!(EXPAND);
            unsafe { ffi::zm_expand(buf.as_mut_ptr().cast(), n * 16) };
        }
        unsafe { out.set_len(len + n) };
        true
    });
    out.extend((done as u64..count as u64).map(step));
}
#[inline]
pub fn first_stale(values: &[u64]) -> Option<usize> {
    #[cfg(zero_native)]
    if values.len() >= 12 && enabled() {
        for (i, ch) in values.chunks(512).enumerate() {
            let n = std::mem::size_of_val(ch);
            called!(FIRST_STALE);
            let off = unsafe { ffi::zm_first_stale(ch.as_ptr(), n) };
            if off < n {
                return Some(i * 512 + off / 8);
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
#[inline]
pub fn variation(values: &[u64]) -> u64 {
    let Some(&base) = values.first() else {
        return 0;
    };
    #[cfg(zero_native)]
    if values.len() >= 2048 && enabled() {
        return values.chunks(512).fold(0, |m, ch| {
            called!(VARIATION);
            m | (base ^ ch[0])
                | unsafe { ffi::zm_variation(ch.as_ptr(), std::mem::size_of_val(ch)) }
        });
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

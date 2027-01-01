//! Exhaustive edge-case and scalar-reference parity tests for all Zerolang kernels.
//! Runs identically under both default (`zerolang`) and `--no-default-features` (pure Rust).
use crate::{
    kernel::{
        self, Bucket, FloatFlags, Packed, STALE_BITS, add_deltas, ascii, bucket_bits_advance,
        bucket_deltas, codec, distributed, extreme, first_stale, float_flags, indexed,
        is_json_safe, key_equal, ordered, pack, packed, postings, promql, query, replicas, steps,
        sum_exact, value_bits_ordered, variation, write,
    },
    layout::{Last, Row, Run},
    model::{Batch, Input, Point, SampleRef},
};
use std::mem::MaybeUninit;

#[test]
fn ascii_matches_slice_is_ascii_across_all_lengths_and_positions() {
    for len in [
        0, 1, 63, 64, 65, 99, 100, 126, 127, 128, 129, 151, 152, 190, 191, 192, 193, 255, 256, 319,
        511, 512, 1024, 4095, 4096, 4097, 4159, 4160, 8200,
    ] {
        let mut buf = vec![0x7fu8; len];
        assert!(ascii(&buf), "all-ascii len={len}");
        if len > 0 {
            for pos in [
                0,
                1,
                63,
                64,
                127,
                128,
                191,
                192,
                len / 2,
                len.saturating_sub(64),
                len - 1,
            ] {
                if pos >= len {
                    continue;
                }
                for bad in [0x80u8, 0x81, 0xfe, 0xff] {
                    buf[pos] = bad;
                    assert_eq!(
                        ascii(&buf),
                        buf.is_ascii(),
                        "len={len} pos={pos} bad={bad:#x}"
                    );
                    buf[pos] = 0x7f;
                }
            }
        }
    }
}

#[test]
fn bucket_deltas_and_bits_advance_edge_cases() {
    assert_eq!(bucket_deltas(&[]), Some(vec![]));
    assert_eq!(bucket_deltas(&[0]), Some(vec![0]));
    assert_eq!(bucket_deltas(&[i64::MAX as u64]), Some(vec![i64::MAX]));
    assert_eq!(bucket_deltas(&[(i64::MAX as u64) + 1]), None);
    assert_eq!(bucket_deltas(&[u64::MAX]), None);

    for n in [1, 7, 8, 9, 15, 16, 17, 24, 511, 512, 513, 1025] {
        let mut counts: Vec<u64> = (0..n)
            .map(|i| match i % 5 {
                0 => 0,
                1 => i64::MAX as u64,
                2 => 42,
                3 => 1_000_000_000_000,
                _ => i as u64,
            })
            .collect();
        let expected: Vec<i64> = counts
            .iter()
            .scan(0i64, |prev, &c| {
                let cur = c as i64;
                let d = cur - *prev;
                *prev = cur;
                Some(d)
            })
            .collect();
        assert_eq!(bucket_deltas(&counts), Some(expected), "n={n}");

        for bad_at in [0, n / 2, n - 1] {
            let saved = counts[bad_at];
            counts[bad_at] = (i64::MAX as u64) + 1;
            assert_eq!(bucket_deltas(&counts), None, "overflow n={n} at={bad_at}");
            counts[bad_at] = u64::MAX;
            assert_eq!(bucket_deltas(&counts), None, "u64max n={n} at={bad_at}");
            counts[bad_at] = saved;
        }
    }

    // bucket_bits_advance: empty, 1, 12, 256, 257, NaN, -0.0, +0.0, Inf
    assert!(bucket_bits_advance(&[], &[]));
    assert!(!bucket_bits_advance(
        &[Bucket {
            index: 0,
            count: 1.0
        }],
        &[]
    ));
    for n in [1, 4, 11, 12, 13, 255, 256, 257, 513] {
        let old: Vec<Bucket> = (0..n)
            .map(|i| Bucket {
                index: i as i64 - 10,
                count: (i as f64) + 0.5,
            })
            .collect();
        let mut new = old.clone();
        assert!(bucket_bits_advance(&old, &new), "equal n={n}");
        for idx in [0, n / 2, n - 1] {
            new[idx].count += 1.0;
            assert!(bucket_bits_advance(&old, &new), "advance n={n} idx={idx}");
            new[idx].count = old[idx].count - 0.25;
            assert!(!bucket_bits_advance(&old, &new), "decrease n={n} idx={idx}");
            new[idx].count = old[idx].count;
            new[idx].index += 1;
            assert!(
                !bucket_bits_advance(&old, &new),
                "index diff n={n} idx={idx}"
            );
            new[idx].index = old[idx].index;
        }
    }
    // Unsigned bit order distinguishes +0.0 (0x0) from -0.0 (0x8000...)
    let pos_zero = vec![
        Bucket {
            index: 1,
            count: 0.0
        };
        16
    ];
    let neg_zero = vec![
        Bucket {
            index: 1,
            count: -0.0
        };
        16
    ];
    assert!(bucket_bits_advance(&pos_zero, &neg_zero));
    assert!(!bucket_bits_advance(&neg_zero, &pos_zero));
}

#[test]
fn add_deltas_empty_and_single_element() {
    let mut empty: Vec<i64> = vec![];
    assert!(add_deltas(&mut empty, &[]));
    let mut one = vec![i64::MAX];
    assert!(!add_deltas(&mut one, &[1]));
    assert_eq!(one, vec![i64::MAX]);
}

#[test]
fn xor_delta_decode_and_ts_delta_encode_edge_and_malformed_cases() {
    // Empty and 1-element
    assert_eq!(codec::xor_delta_decode(&[], 123, &mut []).unwrap(), 0);
    let mut one = [0u64; 1];
    assert_eq!(
        codec::xor_delta_decode(&[0], 0xdead_beef, &mut one).unwrap(),
        1
    );
    assert_eq!(one, [0xdead_beef]);

    // Malformed XOR descriptors at offset 0 and past SIMD threshold (16+ words)
    for bad_desc in [0x10u8, 0x20, 0x09, 0x18, 0x63, 0x72, 0x81, 0xff] {
        let mut src = vec![0u8; 64];
        src[0] = bad_desc;
        let mut dst = vec![0u64; 24];
        assert!(
            codec::xor_delta_decode(&src, 0, &mut dst).is_err(),
            "bad_desc={bad_desc:#x} at 0"
        );
        src[0] = 0;
        src[15] = bad_desc;
        assert!(
            codec::xor_delta_decode(&src, 0, &mut dst).is_err(),
            "bad_desc={bad_desc:#x} at 15"
        );
    }

    // Truncated stream (both short and past SIMD threshold)
    let mut dst = vec![0u64; 24];
    assert!(codec::xor_delta_decode(&[0; 23], 0, &mut dst).is_err());
    let mut trunc = vec![0u8; 20];
    trunc[19] = 0x04; // needs 4 payload bytes, 0 left
    assert!(codec::xor_delta_decode(&trunc, 0, &mut dst[..20]).is_err());

    // Special float bit patterns (NaN, StaleNaN, -0.0, +0.0, Inf, -Inf)
    let specials = [
        0.0f64.to_bits(),
        (-0.0f64).to_bits(),
        f64::NAN.to_bits(),
        STALE_BITS,
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        f64::from_bits(1).to_bits(),
        u64::MAX,
    ];
    for n in [1, 15, 16, 17, 255, 256, 257, 600] {
        let words: Vec<u64> = (0..=n).map(|i| specials[i % specials.len()]).collect();
        let mut enc = Vec::new();
        for pair in words.windows(2) {
            let x = pair[0] ^ pair[1];
            if x == 0 {
                enc.push(0);
            } else {
                let st = (x.trailing_zeros() >> 3) as usize;
                let en = 8 - (x.leading_zeros() >> 3) as usize;
                enc.push(((st << 4) | (en - st)) as u8);
                enc.extend_from_slice(&x.to_le_bytes()[st..en]);
            }
        }
        let mut dec = vec![0u64; n];
        let consumed = codec::xor_delta_decode(&enc, words[0], &mut dec).unwrap();
        assert_eq!(consumed, enc.len(), "n={n}");
        assert_eq!(dec, &words[1..], "n={n}");
    }

    // ts_delta_encode: empty, 1, 2, 16, 17, 256, 257, 513, including negative/wrapping deltas
    for n in [0, 1, 2, 16, 17, 256, 257, 513] {
        let ts: Vec<i64> = (0..n)
            .map(|i| match i % 7 {
                0 => i64::MIN,
                1 => i64::MAX,
                2 => -1,
                3 => 0,
                4 => 127,
                5 => 128,
                _ => 1_700_000_000_000 + (i as i64) * 15_000,
            })
            .collect();
        let mut got = Vec::new();
        codec::ts_delta_encode(&ts, &mut got);
        let mut exp = Vec::new();
        for pair in ts.windows(2) {
            let mut v = pair[1].wrapping_sub(pair[0]) as u64;
            while v >= 0x80 {
                exp.push(((v & 0x7f) as u8) | 0x80);
                v >>= 7;
            }
            exp.push(v as u8);
        }
        assert_eq!(got, exp, "ts_delta_encode n={n}");
    }
}

#[test]
fn promql_kernels_edge_cases_and_parity() {
    // Empty
    assert_eq!(promql::kahan_sum4(&[], &[], &[], &[]), [None; 4]);
    assert_eq!(promql::linear_regression(&[], 0), (0.0, 0.0, 0.0, 0.0));
    assert!(!promql::hist_decreased(&[], &[]));

    // 1-element and NaN / Inf / -0.0 / overflow
    let mk = |vals: &[f64]| -> Vec<promql::Point24> {
        vals.iter()
            .enumerate()
            .map(|(i, &val)| promql::Point24 {
                ts: (i as i64) * 1000,
                val,
                st: 0,
            })
            .collect()
    };
    let s_ok = mk(&[1.0, 2.0, 3.0, 4.0, 5.0]);
    let s_nan = mk(&[1.0, f64::NAN, 3.0, 4.0, 5.0]);
    let s_inf = mk(&[1.0, 2.0, f64::INFINITY, 4.0, 5.0]);
    let s_ovf = mk(&[1e308, 1e308, -1e308, 0.0, 0.0]);
    let res = promql::kahan_sum4(&s_ok, &s_nan, &s_inf, &s_ovf);
    assert_eq!(res[0], Some((15.0, 0.0)));
    assert_eq!(res[1], None);
    assert_eq!(res[2], None);
    assert_eq!(res[3], None);

    // -0.0 preservation (exact bit-for-bit match with scalar Neumaier reference)
    let nz = mk(&[-0.0, -0.0, -0.0, -0.0, -0.0]);
    let res_nz = promql::kahan_sum4(&nz, &nz, &nz, &nz);
    let (mut rs, mut rc) = (-0.0f64, 0.0f64);
    for _ in 1..nz.len() {
        let t = rs + -0.0;
        rc += if rs.abs() >= (-0.0f64).abs() {
            (rs - t) + -0.0
        } else {
            (-0.0 - t) + rs
        };
        rs = t;
    }
    for lane in res_nz {
        let (s, c) = lane.unwrap();
        assert_eq!(s.to_bits(), rs.to_bits());
        assert_eq!(c.to_bits(), rc.to_bits());
    }

    // linear_regression with huge timestamp differences (no panic on i64 wrap)
    let extreme_ts = vec![
        promql::Point24 {
            ts: i64::MAX,
            val: 1.0,
            st: 0,
        },
        promql::Point24 {
            ts: i64::MAX - 1000,
            val: 2.0,
            st: 0,
        },
        promql::Point24 {
            ts: i64::MAX - 2000,
            val: 3.0,
            st: 0,
        },
        promql::Point24 {
            ts: i64::MAX - 3000,
            val: 4.0,
            st: 0,
        },
        promql::Point24 {
            ts: i64::MIN,
            val: 5.0,
            st: 0,
        },
    ];
    let (sx, sy, sxy, sx2) = promql::linear_regression(&extreme_ts, -10);
    assert!(sx.is_finite() && sy.is_finite() && sxy.is_finite() && sx2.is_finite());

    // hist_decreased edge cases: -0.0 vs +0.0, NaN, Inf, -Inf across boundaries
    for n in [1, 7, 8, 15, 16, 17, 512, 513] {
        let mut prev = vec![0.0f64; n];
        let mut cur = vec![-0.0f64; n];
        assert!(!promql::hist_decreased(&prev, &cur), "-0 == +0 n={n}");
        prev[n - 1] = f64::INFINITY;
        cur[n - 1] = f64::INFINITY;
        assert!(!promql::hist_decreased(&prev, &cur), "inf==inf n={n}");
        cur[n - 1] = f64::NAN;
        assert!(!promql::hist_decreased(&prev, &cur), "nan n={n}");
        cur[n - 1] = f64::NEG_INFINITY;
        assert!(promql::hist_decreased(&prev, &cur), "-inf < +inf n={n}");
    }
}

#[test]
#[should_panic(expected = "equal-length")]
fn kahan_sum4_rejects_mismatched_lengths() {
    let a = [promql::Point24 {
        ts: 0,
        val: 1.0,
        st: 0,
    }; 4];
    let b = [promql::Point24 {
        ts: 0,
        val: 1.0,
        st: 0,
    }; 2];
    let _ = promql::kahan_sum4(&a, &b, &a, &a);
}

#[test]
#[should_panic(expected = "nonempty")]
fn extreme_rejects_empty_slice() {
    let _ = extreme::<true>(&[]);
}

#[test]
fn query_gather_and_exact_integers_edge_cases() {
    assert_eq!(query::gather(&[]), None);
    assert_eq!(query::gather(&[[42, 99]]), Some((1, vec![99])));
    // Duplicate / non-increasing
    assert_eq!(query::gather(&[[10, 1], [10, 2]]), None);
    assert_eq!(query::gather(&[[10, 1], [9, 2]]), None);
    // Unrepresentable total span (i64 overflow)
    assert_eq!(
        query::gather(&[[i64::MIN as u64, 1], [i64::MAX as u64, 2]]),
        None
    );
    // Regular and irregular across chunk boundaries (16, 17, 256, 257, 520)
    for n in [2, 16, 17, 256, 257, 520] {
        let mut pairs: Vec<[u64; 2]> = (0..n)
            .map(|i| [(1000 + i as i64 * 15) as u64, (i as f64).to_bits()])
            .collect();
        let (stride, vals) = query::gather(&pairs).unwrap();
        assert_eq!(stride, 15, "regular n={n}");
        assert_eq!(vals.len(), n);
        // Make last timestamp irregular (requires n >= 3; any 2 distinct points form a 1-step grid)
        pairs[n - 1][0] += 1;
        let (stride, vals) = query::gather(&pairs).unwrap();
        assert_eq!(stride, if n == 2 { 16 } else { 0 }, "irregular n={n}");
        assert_eq!(vals.len(), n);
        // Duplicate at boundary
        pairs[n - 1][0] = pairs[n - 2][0];
        assert_eq!(query::gather(&pairs), None, "dup n={n}");
    }

    // exact_integers: empty, 1, 16, 513, -0.0, +0.0, fractional, bound edge
    assert!(query::exact_integers(&[]));
    assert!(query::exact_integers(&[0.0f64.to_bits()]));
    assert!(!query::exact_integers(&[(-0.0f64).to_bits()]));
    assert!(!query::exact_integers(&[(-0.0f64).to_bits(); 16]));
    assert!(query::exact_integers(&[0.0f64.to_bits(); 16]));
    for n in [1, 8, 15, 16, 17, 512, 513] {
        let bound = ((1u64 << 53) / n as u64) as f64;
        let mut vals = vec![bound.to_bits(); n];
        assert!(query::exact_integers(&vals), "at bound n={n}");
        vals[n - 1] = (-bound).to_bits();
        assert!(query::exact_integers(&vals), "neg bound n={n}");
        vals[n - 1] = (bound + 2.0).to_bits();
        assert!(!query::exact_integers(&vals), "above bound n={n}");
        vals[n - 1] = 1.5f64.to_bits();
        assert!(!query::exact_integers(&vals), "non-integer n={n}");
    }
}

#[test]
fn write_and_indexed_kernels_edge_cases_and_u32_overflow_safety() {
    // Empty inputs
    let mut words = vec![123];
    assert_eq!(write::gather(&[], 0, 100, &mut words), 0);
    assert!(words.is_empty());
    assert!(write::fresh(&[], 100));
    assert!(write::replica_gather(&[], 0, 100, &[], &mut words));
    assert!(words.is_empty());

    // u32::MAX overflow boundary: first = u32::MAX - 2, 6 rows wrapping to 0, 1, 2
    let ts = 1_700_000_000_000i64;
    let first = u32::MAX - 2;
    let mut inputs = Vec::new();
    let mut latest = Vec::new();
    for i in 0..6u32 {
        inputs.push(Input::resolved(first.wrapping_add(i), ts, (i as u64) + 1));
        latest.push(Last {
            ts: ts - 1,
            sub_ns: 0,
            flags: 0,
        });
    }
    let mask = write::gather(&inputs, first, ts, &mut words);
    // Only IDs u32::MAX-2, u32::MAX-1, u32::MAX (3 rows) are valid; wrapped 0 must stop prefix!
    assert_eq!(words, vec![1, 2, 3]);
    assert_eq!(mask, (1 ^ 2) | (1 ^ 3));
    assert!(write::replica_gather(
        &inputs, first, ts, &latest, &mut words
    ));
    assert_eq!(words, vec![1, 2, 3]);

    // write::append_rows parity
    let src_words = [10u64, 20, 30, 40, 50, 60, 70, 80];
    let mut dst = [MaybeUninit::<Row>::uninit(); 8];
    let mut links = [0u32; 8];
    let mut lat = [Last::default(); 8];
    let recent = Last {
        ts,
        sub_ns: 0,
        flags: 0,
    };
    let done = write::append_rows(&mut dst, &mut links, &mut lat, &src_words, recent, 100);
    if kernel::enabled() {
        assert_eq!(done, 8);
        for i in 0..8 {
            let row = unsafe { dst[i].assume_init() };
            let r_ts = row.ts;
            let r_val = row.value;
            let r_prev = row.prev;
            assert_eq!((r_ts, r_val, r_prev), (ts, src_words[i], 0));
            assert_eq!(links[i], 101 + i as u32);
            assert_eq!(lat[i], recent);
        }
    } else {
        assert_eq!(done, 0);
    }

    // indexed::expand on empty literal run, constant run (width=0), and large XOR runs
    let mut batch = Batch::default();
    indexed::expand(&mut batch, 0, ts, Run::literal(&[]));
    assert!(batch.points.is_empty());

    let const_bytes = 42.0f64.to_bits().to_le_bytes();
    indexed::expand(
        &mut batch,
        10,
        ts,
        Run::new(&const_bytes, 100, 0, 0, 42.0f64.to_bits()),
    );
    assert_eq!(batch.points.len(), 100);
    for (i, p) in batch.points.iter().enumerate() {
        assert_eq!(p.key.resolved(), Some(10 + i as u32));
        assert_eq!(p.bits, 42.0f64.to_bits());
    }

    for width in [1usize, 2, 3, 4, 5, 6] {
        let base = 0x4059_0000_0000_0000u64;
        let offset = 8 - width;
        let count = 130;
        let vals: Vec<u64> = (0..count)
            .map(|i| {
                if i == 0 {
                    base
                } else {
                    base ^ (((i as u64 * 17 + 3) & ((1u64 << (width * 8)) - 1)) << (offset * 8))
                }
            })
            .collect();
        let mut raw = base.to_le_bytes().to_vec();
        pack(&mut raw, &vals[1..], base, offset, width);
        indexed::expand(
            &mut batch,
            7,
            ts,
            Run::new(&raw, count, width, offset, base),
        );
        assert_eq!(batch.points.len(), count);
        for (i, p) in batch.points.iter().enumerate() {
            assert_eq!(p.key.resolved(), Some(7 + i as u32));
            assert_eq!(p.bits, vals[i], "width={width} i={i}");
        }
    }
}

#[test]
fn packed_classify_reduce_bins_parity() {
    let base = 100.0f64.to_bits();
    for width in 1..=4 {
        let offset = 8 - width;
        let n = 128;
        let vals: Vec<u64> = (0..n).map(|i| ((100 + i) as f64).to_bits()).collect();
        // Verify values fit the chosen window against base
        let mask = variation(&vals);
        let req_off = if mask == 0 {
            0
        } else {
            mask.trailing_zeros() as usize / 8
        };
        let req_w = if mask == 0 {
            1
        } else {
            8 - mask.leading_zeros() as usize / 8 - req_off
        };
        if req_w > width || req_off + width > 8 {
            continue;
        }
        let mut data = Vec::new();
        pack(&mut data, &vals[1..], base, req_off, width);
        let col = Packed {
            first: 1000,
            step: 15_000,
            base,
            offset: req_off,
            width,
            data: &data,
        };
        if let Some((flags, exact)) = col.classify() {
            assert_eq!(
                flags,
                FloatFlags {
                    ascending: true,
                    vector_extrema: true
                }
            );
            assert!(exact);
        }
        let red = col.reduce(0..n);
        assert_eq!(red.min, 100.0);
        assert_eq!(red.max, (100 + n - 1) as f64);
        assert_eq!(red.sum, (0..n).map(|i| (100 + i) as f64).sum::<f64>());

        for bin_w in [1, 2, 4, 8, 16] {
            let mut mins = Vec::new();
            let mut maxs = Vec::new();
            let mut sums = Vec::new();
            col.bins(0..n, bin_w, packed::Stat::Min, &mut mins);
            col.bins(0..n, bin_w, packed::Stat::Max, &mut maxs);
            col.bins(0..n, bin_w, packed::Stat::Sum, &mut sums);
            assert_eq!(mins.len(), n / bin_w);
            for b in 0..n / bin_w {
                let lo = (100 + b * bin_w) as f64;
                let hi = (100 + (b + 1) * bin_w - 1) as f64;
                let s: f64 = (b * bin_w..(b + 1) * bin_w).map(|i| (100 + i) as f64).sum();
                assert_eq!(mins[b], lo, "width={width} bin_w={bin_w} b={b}");
                assert_eq!(maxs[b], hi, "width={width} bin_w={bin_w} b={b}");
                assert_eq!(sums[b], s, "width={width} bin_w={bin_w} b={b}");
            }
        }
        let _ = offset;
    }
}

#[test]
fn remaining_kernels_empty_and_single_element_smoke() {
    assert!(ordered(&[]));
    assert!(ordered(&[[0, 0]]));
    assert!(value_bits_ordered(&[]));
    assert!(value_bits_ordered(&[[0, 0]]));
    assert!(is_json_safe(b""));
    assert!(key_equal(b"", b""));
    assert_eq!(first_stale(&[]), None);
    assert_eq!(variation(&[]), 0);
    assert_eq!(sum_exact(&[]), 0.0);
    assert_eq!(sum_exact(&[(-5.0f64).to_bits()]), -5.0);
    assert_eq!(
        float_flags(&[]),
        Some(FloatFlags {
            ascending: true,
            vector_extrema: true
        })
    );
    let mut empty_out = [0u32; 0];
    assert_eq!(postings::intersect(&[], &[], &mut empty_out), 0);
    assert_eq!(postings::diff(&[], &[], &mut empty_out), 0);
    assert_eq!(postings::union(&[], &[], &mut empty_out), 0);
    assert!(!postings::overlaps(&[], &[]));
    let mut scores = [];
    distributed::rendezvous(&[], &mut scores);
    assert_eq!(distributed::run_starts(&[], 0), 0);
    assert!(distributed::same_points(&[], &[]));
    assert!(distributed::covered(&[], 10));
    assert!(distributed::same_block(&[], &[]));
    assert_eq!(replicas::merge(&[vec![], vec![]]), Some(vec![]));
    let mut empty_pts: Vec<Point> = vec![];
    replicas::intervals(&mut empty_pts);
    let mut slots = [];
    steps::accumulate(&mut slots, &[]);
    let mut ev = vec![];
    steps::events(&[], false, &mut ev);
    assert!(ev.is_empty());
    let sample_ref = SampleRef::float(0, 1.0);
    assert!(kernel::affine(&[sample_ref]));
}

fn bits_eq(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits()
}
fn opt_bits_eq(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (Some(x), Some(y)) => bits_eq(x, y),
        (None, None) => true,
        _ => false,
    }
}

#[test]
fn prop_i11_write_gather_u32_max_unresolved_key_parity() {
    use crate::prop;
    prop::check(
        "i11_write_gather_u32_max",
        256,
        |r| {
            let tail = 1 + r.next_usize(11) as u32;
            let first = u32::MAX - tail + 1;
            let total = tail as usize + 1 + r.next_usize(11);
            let ts = r.edge_i64();
            let inject_unres = r.bool();
            let break_at = r.next_usize(total + 2);
            let vals: Vec<u64> = (0..total).map(|_| r.next_u64()).collect();
            let last_ts: Vec<(i64, u32, u8)> = (0..total)
                .map(|_| {
                    let lt = if r.next_usize(5) == 0 {
                        ts
                    } else {
                        ts.saturating_sub(1 + r.next_usize(999) as i64)
                    };
                    (
                        lt,
                        if r.next_usize(10) == 0 { 1 } else { 0 },
                        if r.next_usize(10) == 0 { 1 } else { 0 },
                    )
                })
                .collect();
            (
                first,
                ts,
                tail as usize,
                inject_unres,
                break_at,
                vals,
                last_ts,
            )
        },
        |(first, ts, tail, inject_unres, break_at, vals, last_ts)| {
            if vals.len() > 2 {
                vec![(
                    *first,
                    *ts,
                    (*tail).min(vals.len() - 1),
                    *inject_unres,
                    *break_at,
                    vals[..vals.len() - 1].to_vec(),
                    last_ts[..last_ts.len() - 1].to_vec(),
                )]
            } else {
                Vec::new()
            }
        },
        |&(first, ts, tail, inject_unres, break_at, ref vals, ref last_ts)| {
            // Build an unresolved Key whose raw words [off=0, len=1] equal 0x1_0000_0000 (u32::MAX + 1)!
            let mut batch = Batch::default();
            let unres_key = batch
                .canonical_key(&{
                    let mut k = Vec::new();
                    crate::model::encode_key(&mut [(crate::model::NAME, "x")], &mut k).unwrap();
                    k
                })
                .unwrap();
            let mut inputs: Vec<Input> = vals
                .iter()
                .enumerate()
                .map(|(i, &bits)| {
                    if i == tail && inject_unres {
                        // Place an unresolved key right at the u32::MAX + 1 wraparound slot!
                        let mut b = Batch::default();
                        b.push(unres_key, SampleRef::float(ts, f64::from_bits(bits)))
                            .unwrap();
                        b.points[0]
                    } else if i == break_at {
                        Input::resolved(first.wrapping_add(i as u32), ts.wrapping_add(1), bits)
                    } else {
                        Input::resolved(first.wrapping_add(i as u32), ts, bits)
                    }
                })
                .collect();
            // Also craft exact raw off=0, len=1 unresolved key at `tail` via Batch arena when !inject_unres
            if !inject_unres && tail < inputs.len() {
                let mut b = Batch::default();
                let k = b.key(&mut [(crate::model::NAME, "a")]).unwrap();
                b.push(k, SampleRef::float(ts, f64::from_bits(vals[tail])))
                    .unwrap();
                inputs[tail] = b.points[0];
            }
            let latest: Vec<Last> = last_ts
                .iter()
                .map(|&(t, sub, flags)| Last {
                    ts: t,
                    sub_ns: sub,
                    flags: u32::from(flags),
                })
                .collect();

            // Scalar reference for gather
            let (mut ref_w, mut ref_mask) = (Vec::new(), 0u64);
            let base = inputs[0].bits;
            for (i, p) in inputs.iter().enumerate() {
                let Some(exp) = u32::try_from(i).ok().and_then(|o| first.checked_add(o)) else {
                    break;
                };
                if !p.plain_at(exp, ts) {
                    break;
                }
                ref_mask |= p.bits ^ base;
                ref_w.push(p.bits);
            }
            let mut got_w = Vec::new();
            let got_mask = write::gather(&inputs, first, ts, &mut got_w);
            if got_w != ref_w || got_mask != ref_mask {
                return Err(format!(
                    "gather mismatch: got len={} mask={got_mask:#x}, ref len={} mask={ref_mask:#x}",
                    got_w.len(),
                    ref_w.len()
                ));
            }
            if got_w.len() > tail {
                return Err(format!(
                    "gather wrapped past u32::MAX! len={} > tail={tail}",
                    got_w.len()
                ));
            }

            // Scalar reference for replica_gather
            let (mut ref_rw, mut ref_valid) = (Vec::new(), true);
            for (i, p) in inputs.iter().enumerate() {
                let Some(exp) = u32::try_from(i).ok().and_then(|o| first.checked_add(o)) else {
                    break;
                };
                if !p.plain_at(exp, ts) {
                    break;
                }
                let l = &latest[i];
                ref_valid &= l.ts < ts && l.sub_ns == 0 && l.flags == 0;
                ref_rw.push(p.bits);
            }
            let mut got_rw = Vec::new();
            let got_valid = write::replica_gather(&inputs, first, ts, &latest, &mut got_rw);
            if got_rw != ref_rw || got_valid != ref_valid {
                return Err(format!(
                    "replica_gather mismatch: got len={} valid={got_valid}, ref len={} valid={ref_valid}",
                    got_rw.len(),
                    ref_rw.len()
                ));
            }
            Ok(())
        },
    );
}

#[test]
fn prop_i11_promql_0ulp_parity() {
    use crate::prop;
    fn kahan_ref(sum: &mut f64, c: &mut f64, inc: f64) {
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
    fn go_ext(x: f64, y: f64, max: bool) -> f64 {
        let inf = if max {
            f64::INFINITY
        } else {
            f64::NEG_INFINITY
        };
        if x == inf || y == inf {
            return inf;
        }
        if x.is_nan() || y.is_nan() {
            return f64::NAN;
        }
        if x == 0.0 && y == 0.0 {
            return if x.is_sign_negative() ^ max { x } else { y };
        }
        if (x > y) == max { x } else { y }
    }
    prop::check(
        "i11_promql_0ulp",
        256,
        |r| {
            let n = [0, 1, 3, 4, 7, 8, 12, 16, 33, 64, 130][r.next_usize(11)];
            let t0 = r.next_usize(1_000_000) as i64 * 1000;
            let quad: [Vec<promql::Point24>; 4] = std::array::from_fn(|_| {
                (0..n)
                    .map(|i| promql::Point24 {
                        ts: t0 + (i as i64) * 15_000 + r.next_usize(500) as i64,
                        val: if r.next_usize(4) == 0 {
                            r.edge_f64()
                        } else {
                            ((r.next_usize(2000) as f64) - 1000.0) * 0.125
                        },
                        st: 0,
                    })
                    .collect()
            });
            let (lo, hi, sc) = (r.edge_f64(), r.edge_f64(), r.edge_f64());
            (t0, quad, lo, hi, sc)
        },
        |(t0, quad, lo, hi, sc)| {
            if quad[0].len() > 1 {
                let half = quad[0].len() / 2;
                vec![(
                    *t0,
                    std::array::from_fn(|k| quad[k][..half].to_vec()),
                    *lo,
                    *hi,
                    *sc,
                )]
            } else {
                Vec::new()
            }
        },
        |(t0, quad, lo, hi, sc)| {
            let n = quad[0].len();
            // 1. kahan_sum4
            let got_k = promql::kahan_sum4(&quad[0], &quad[1], &quad[2], &quad[3]);
            for k in 0..4 {
                let ref_k = if n == 0 {
                    None
                } else {
                    let (mut sum, mut c) = (quad[k][0].val, 0.0);
                    let mut ok = sum.is_finite();
                    for p in &quad[k][1..] {
                        if !ok {
                            break;
                        }
                        kahan_ref(&mut sum, &mut c, p.val);
                        ok &= sum.is_finite() && c.is_finite();
                    }
                    ok.then_some((sum, c))
                };
                match (got_k[k], ref_k) {
                    (Some((gs, gc)), Some((rs, rc))) if bits_eq(gs, rs) && bits_eq(gc, rc) => {}
                    (None, None) => {}
                    _ => return Err(format!("kahan_sum4[{k}] got={:?} ref={ref_k:?}", got_k[k])),
                }
            }
            // 2. welford_var4
            let got_w = promql::welford_var4(&quad[0], &quad[1], &quad[2], &quad[3]);
            for k in 0..4 {
                let ref_w = if n == 0 || !quad[k][0].val.is_finite() {
                    None
                } else {
                    let (mut m, mut cm, mut a, mut ca) = (quad[k][0].val, 0.0, 0.0, 0.0);
                    let mut ok = true;
                    for (i, p) in quad[k].iter().enumerate().skip(1) {
                        if !p.val.is_finite() {
                            ok = false;
                            break;
                        }
                        let d1 = p.val - (m + cm);
                        kahan_ref(&mut m, &mut cm, d1 / (i + 1) as f64);
                        kahan_ref(&mut a, &mut ca, d1 * (p.val - (m + cm)));
                    }
                    (ok && [m, cm, a, ca].iter().all(|v| v.is_finite())).then_some(a + ca)
                };
                if !opt_bits_eq(got_w[k], ref_w) {
                    return Err(format!(
                        "welford_var4[{k}] got={:?} ref={ref_w:?}",
                        got_w[k]
                    ));
                }
            }
            // 3. linear_regression
            let glr = promql::linear_regression(&quad[0], *t0);
            let (mut s, mut c) = ([0.0; 4], [0.0; 4]);
            for p in &quad[0] {
                let (x, y) = ((p.ts.wrapping_sub(*t0) as f64) / 1000.0, p.val);
                for (k, v) in [x, y, x * y, x * x].into_iter().enumerate() {
                    kahan_ref(&mut s[k], &mut c[k], v);
                }
            }
            let rlr = (s[0] + c[0], s[1] + c[1], s[2] + c[2], s[3] + c[3]);
            if !(bits_eq(glr.0, rlr.0)
                && bits_eq(glr.1, rlr.1)
                && bits_eq(glr.2, rlr.2)
                && bits_eq(glr.3, rlr.3))
            {
                return Err(format!("linreg got={glr:?} ref={rlr:?}"));
            }
            // 4. point24_extrema, clamp, div_scalar, hist_decreased, hist_scale
            if n > 0 {
                for is_max in [false, true] {
                    let g = promql::point24_extrema(&quad[0], is_max);
                    let mut r = quad[0][0].val;
                    for p in &quad[0][1..] {
                        if r.is_nan() || (is_max && p.val > r) || (!is_max && p.val < r) {
                            r = p.val;
                        }
                    }
                    if !bits_eq(g, r) {
                        return Err(format!("extrema(max={is_max}) got={g:?} ref={r:?}"));
                    }
                }
            }
            let (mut cl, mut ref_cl) = (quad[0].clone(), quad[0].clone());
            promql::point24_clamp(&mut cl, *lo, *hi);
            for p in &mut ref_cl {
                p.val = go_ext(*lo, go_ext(*hi, p.val, false), true);
            }
            for (i, (a, b)) in cl.iter().zip(&ref_cl).enumerate() {
                if !bits_eq(a.val, b.val) && !(a.val == 0.0 && b.val == 0.0) {
                    return Err(format!(
                        "clamp[{i}] lo={lo} hi={hi} got={} ref={}",
                        a.val, b.val
                    ));
                }
            }
            for rev in [false, true] {
                let mut dv = quad[0].clone();
                promql::point24_div_scalar(&mut dv, *sc, rev);
                for (i, (a, orig)) in dv.iter().zip(&quad[0]).enumerate() {
                    let exp = if rev { *sc / orig.val } else { orig.val / *sc };
                    if !bits_eq(a.val, exp) {
                        return Err(format!(
                            "div_scalar(rev={rev})[{i}] got={} ref={exp}",
                            a.val
                        ));
                    }
                }
            }
            let prev: Vec<f64> = quad[0].iter().map(|p| p.val).collect();
            let cur: Vec<f64> = quad[1].iter().map(|p| p.val).collect();
            if promql::hist_decreased(&prev, &cur) != prev.iter().zip(&cur).any(|(p, c)| c < p) {
                return Err("hist_decreased mismatch".into());
            }
            for is_div in [false, true] {
                let (mut b, mut rb) = (prev.clone(), prev.clone());
                let gz = promql::hist_scale(&mut b, *sc, is_div);
                let mut rz = false;
                for v in &mut rb {
                    *v = if is_div { *v / *sc } else { *v * *sc };
                    rz |= *v == 0.0;
                }
                if gz != rz || !b.iter().zip(&rb).all(|(&x, &y)| bits_eq(x, y)) {
                    return Err(format!("hist_scale(div={is_div}) mismatch"));
                }
            }
            // 5. extrema::float_flags, sum_exact, extreme
            let words: Vec<u64> = prev.iter().map(|v| v.to_bits()).collect();
            let ff = float_flags(&words);
            let all_ok = words.iter().all(|&w| f64::from_bits(w).is_finite());
            if ff.is_some() != all_ok {
                return Err(format!(
                    "float_flags presence mismatch: got={ff:?} all_ok={all_ok}"
                ));
            }
            if let Some(f) = ff {
                let exp_asc = words.is_sorted() && words.last().is_none_or(|&w| w >> 63 == 0);
                let exp_vec = words
                    .iter()
                    .all(|&w| w == 0 || (w & !(1u64 << 63)) >= (1u64 << 52));
                if f.ascending != exp_asc || f.vector_extrema != exp_vec {
                    return Err(format!(
                        "float_flags mismatch: got={f:?} exp=({exp_asc},{exp_vec})"
                    ));
                }
                if !words.is_empty() && f.vector_extrema {
                    let emin = extreme::<false>(&words);
                    let emax = extreme::<true>(&words);
                    let rmin = words
                        .iter()
                        .map(|&w| f64::from_bits(w))
                        .fold(f64::INFINITY, f64::min);
                    let rmax = words
                        .iter()
                        .map(|&w| f64::from_bits(w))
                        .fold(f64::NEG_INFINITY, f64::max);
                    if !bits_eq(emin, rmin) || !bits_eq(emax, rmax) {
                        return Err(format!(
                            "extreme mismatch ({emin},{emax}) vs ({rmin},{rmax})"
                        ));
                    }
                }
            }
            let ints: Vec<u64> = (0..n)
                .map(|i| (((i as i64) - 50) as f64).to_bits())
                .collect();
            let ref_sum = ints.iter().fold(0.0f64, |acc, &w| acc + f64::from_bits(w));
            if !bits_eq(sum_exact(&ints), ref_sum) {
                return Err("sum_exact mismatch".into());
            }
            Ok(())
        },
    );
}

#[test]
fn prop_i11_codec_postings_buckets_strings_parity() {
    use crate::prop;
    prop::check(
        "i11_codec_postings_buckets_strings",
        256,
        |r| {
            let n = [0, 1, 15, 16, 17, 63, 64, 65, 128, 257][r.next_usize(10)];
            let words: Vec<u64> = (0..n)
                .map(|_| {
                    if r.bool() {
                        r.edge_f64().to_bits()
                    } else {
                        r.next_u64()
                    }
                })
                .collect();
            let ts: Vec<i64> = (0..n)
                .scan(r.next_usize(1_000_000) as i64, |acc, _| {
                    *acc = acc.saturating_add(r.next_usize(60_000) as i64);
                    Some(*acc)
                })
                .collect();
            let mut a: Vec<u32> = (0..n).map(|_| r.next_usize(300) as u32).collect();
            let mut b: Vec<u32> = (0..n).map(|_| r.next_usize(300) as u32).collect();
            a.sort_unstable();
            a.dedup();
            b.sort_unstable();
            b.dedup();
            let bytes: Vec<u8> = (0..n).map(|_| r.next_usize(256) as u8).collect();
            let cnts: Vec<u64> = (0..n)
                .map(|_| {
                    if r.next_usize(40) == 0 {
                        u64::MAX
                    } else {
                        r.next_usize(100_000) as u64
                    }
                })
                .collect();
            (words, ts, a, b, bytes, cnts)
        },
        |(words, ts, a, b, bytes, cnts)| {
            if words.len() > 1 {
                let m = words.len() / 2;
                vec![(
                    words[..m].to_vec(),
                    ts[..m].to_vec(),
                    a[..a.len() / 2].to_vec(),
                    b[..b.len() / 2].to_vec(),
                    bytes[..m].to_vec(),
                    cnts[..m].to_vec(),
                )]
            } else {
                Vec::new()
            }
        },
        |(words, ts, a, b, bytes, cnts)| -> Result<(), String> {
            // 1. XOR delta roundtrip
            if let Some((&base, rest)) = words.split_first() {
                let mut enc = Vec::new();
                let mut prev = base;
                for &w in rest {
                    let x = w ^ prev;
                    if x == 0 {
                        enc.push(0);
                    } else {
                        let off = (x.trailing_zeros() / 8) as usize;
                        let wid = 8 - (x.leading_zeros() / 8) as usize - off;
                        enc.push(((off as u8) << 4) | wid as u8);
                        enc.extend_from_slice(&x.to_le_bytes()[off..off + wid]);
                    }
                    prev = w;
                }
                let mut dec = vec![0u64; rest.len()];
                let used = codec::xor_delta_decode(&enc, base, &mut dec)
                    .map_err(|e| format!("xor_delta_decode err: {e}"))?;
                if used != enc.len() || dec != rest {
                    return Err("xor_delta_decode mismatch".into());
                }
            }
            // 2. Timestamp delta encode/decode + sample_ts_delta
            if ts.len() >= 2 {
                let mut enc = Vec::new();
                codec::ts_delta_encode(ts, &mut enc);
                let mut dec = vec![0i64; ts.len() - 1];
                let used = codec::ts_delta_decode(&enc, ts[0], &mut dec)
                    .map_err(|e| format!("ts_delta_decode err: {e}"))?;
                if used != enc.len() || dec != ts[1..] {
                    return Err("ts_delta roundtrip mismatch".into());
                }
                let srefs: Vec<SampleRef<'_>> =
                    ts.iter().map(|&t| SampleRef::float(t, 1.0)).collect();
                let mut enc2 = Vec::new();
                codec::sample_ts_delta(&srefs, &mut enc2);
                if enc2 != enc {
                    return Err("sample_ts_delta != ts_delta_encode".into());
                }
            }
            // 3. Postings intersect / diff / union / overlaps
            let mut out = vec![0u32; a.len() + b.len()];
            let ri: Vec<u32> = a
                .iter()
                .copied()
                .filter(|x| b.binary_search(x).is_ok())
                .collect();
            let rd: Vec<u32> = a
                .iter()
                .copied()
                .filter(|x| b.binary_search(x).is_err())
                .collect();
            let mut ru = a.clone();
            ru.extend_from_slice(b);
            ru.sort_unstable();
            ru.dedup();
            let ni = postings::intersect(a, b, &mut out);
            if out[..ni] != ri {
                return Err("postings::intersect mismatch".into());
            }
            let nd = postings::diff(a, b, &mut out);
            if out[..nd] != rd {
                return Err("postings::diff mismatch".into());
            }
            let nu = postings::union(a, b, &mut out);
            if out[..nu] != ru {
                return Err("postings::union mismatch".into());
            }
            if postings::overlaps(a, b) != !ri.is_empty() {
                return Err("postings::overlaps mismatch".into());
            }
            // 4. ascii / is_json_safe / key_equal / first_stale / variation / bucket_deltas
            if ascii(bytes) != bytes.is_ascii() {
                return Err("ascii mismatch".into());
            }
            let exp_js = !bytes.iter().any(|&c| c < 0x20 || c == b'"' || c == b'\\');
            if is_json_safe(bytes) != exp_js {
                return Err("is_json_safe mismatch".into());
            }
            if !key_equal(bytes, bytes) {
                return Err("key_equal self false".into());
            }
            if !bytes.is_empty() {
                let mut flipped = bytes.clone();
                flipped[bytes.len() / 2] ^= 1;
                if key_equal(bytes, &flipped) {
                    return Err("key_equal missed flip".into());
                }
            }
            if first_stale(words) != words.iter().position(|&w| w == STALE_BITS) {
                return Err("first_stale mismatch".into());
            }
            let exp_var = words
                .first()
                .map_or(0, |&b0| words.iter().fold(0, |m, &w| m | (b0 ^ w)));
            if variation(words) != exp_var {
                return Err("variation mismatch".into());
            }
            let exp_bd: Option<Vec<i64>> = cnts
                .iter()
                .try_fold((0i64, Vec::with_capacity(cnts.len())), |(p, mut v), &c| {
                    let cur = i64::try_from(c).ok()?;
                    v.push(cur - p);
                    Some((cur, v))
                })
                .map(|x| x.1);
            if bucket_deltas(cnts) != exp_bd {
                return Err("bucket_deltas mismatch".into());
            }
            Ok(())
        },
    );
}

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
            let tail = 1 + r.next_usize(7) as u32;
            let first = u32::MAX - tail + 1;
            let total = (tail as usize + 1 + r.next_usize(9)).max(4);
            let ts = r.edge_i64();
            let exact_carry = r.next_usize(4) != 0;
            let break_at = if r.bool() {
                total + 1
            } else {
                r.next_usize(total + 2)
            };
            let vals: Vec<u64> = (0..total).map(|_| r.next_u64()).collect();
            let last_ts: Vec<(i64, u32, u8)> = (0..total)
                .map(|_| {
                    let lt = if r.next_usize(8) == 0 {
                        ts
                    } else {
                        ts.saturating_sub(1 + r.next_usize(999) as i64)
                    };
                    (
                        lt,
                        if r.next_usize(12) == 0 { 1 } else { 0 },
                        if r.next_usize(12) == 0 { 1 } else { 0 },
                    )
                })
                .collect();
            (
                first,
                ts,
                tail as usize,
                exact_carry,
                break_at,
                vals,
                last_ts,
            )
        },
        |(first, ts, tail, exact_carry, break_at, vals, last_ts)| {
            if vals.len() > 4 && *tail < vals.len() - 1 {
                vec![(
                    *first,
                    *ts,
                    *tail,
                    *exact_carry,
                    *break_at,
                    vals[..vals.len() - 1].to_vec(),
                    last_ts[..last_ts.len() - 1].to_vec(),
                )]
            } else {
                Vec::new()
            }
        },
        |&(first, ts, tail, exact_carry, break_at, ref vals, ref last_ts)| {
            let inputs: Vec<Input> = vals
                .iter()
                .enumerate()
                .map(|(i, &bits)| {
                    if i >= tail {
                        if exact_carry {
                            // Exact 64-bit ASM carry value past u32::MAX: (off=i-tail, len=1) => (1<<32)|(i-tail)
                            Input::unresolved_for_test((i - tail) as u32, 1, ts, bits)
                        } else {
                            Input::unresolved_for_test(0, 13, ts, bits)
                        }
                    } else if i == break_at {
                        Input::resolved(first.wrapping_add(i as u32), ts.wrapping_add(1), bits)
                    } else {
                        Input::resolved(first.wrapping_add(i as u32), ts, bits)
                    }
                })
                .collect();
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
                    *acc += 1 + r.next_usize(60_000) as i64;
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

// ---------------------------------------------------------------------------------------------
// v0.8 leaves: MIN2 byte planes, ingest scanners, SCALED_DOD, dense SoA PromQL, histogram combine.
// Every wrapper is checked against an independent scalar reference (bit-exact; NaN-lenient only
// where IEEE-754 leaves the propagated NaN payload implementation-defined).
// ---------------------------------------------------------------------------------------------

const V8_SPECIAL_BITS: [u64; 16] = [
    0,
    1 << 63,
    STALE_BITS,
    0x7ff8_0000_0000_0001,
    0x7ff8_0000_dead_beef,
    0x7ff0_0000_0000_0000,
    0xfff0_0000_0000_0000,
    1,
    0x8000_0000_0000_0001,
    0x000f_ffff_ffff_ffff,
    0x7fef_ffff_ffff_ffff,
    0xffef_ffff_ffff_ffff,
    0x3ff0_0000_0000_0000,
    0x4415_af1d_78b5_8c40,
    0xc415_af1d_78b5_8c40,
    u64::MAX,
];
const V8_POW10: [f64; 10] = [1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];
const V8_MAX_SCALED: f64 = 4_503_599_627_370_495.0;
const V8_SIZES: [usize; 22] = [
    0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 127, 128, 129, 511, 512, 513, 1030,
];

fn v8_f64(r: &mut crate::prop::Rng, special_one_in: usize) -> f64 {
    if special_one_in == usize::MAX {
        (r.range_i64(-1_000_000, 1_000_000) as f64) * 1e-3
    } else if r.next_usize(special_one_in) == 0 {
        f64::from_bits(*r.choose(&V8_SPECIAL_BITS))
    } else if r.bool() {
        r.edge_f64()
    } else {
        (r.range_i64(-1_000_000, 1_000_000) as f64) * 1e-3
    }
}
fn v8_kahan(sum: &mut f64, c: &mut f64, inc: f64) {
    let t = *sum + inc;
    if t.is_infinite() || sum.is_infinite() || inc.is_infinite() {
        (*sum, *c) = (t, 0.0);
        return;
    }
    let big = sum.abs() >= inc.abs();
    *c += (if big { *sum } else { inc } - t) + if big { inc } else { *sum };
    *sum = t;
}
fn v8_scale_word(bits: u64, scale: f64, max_scaled: f64) -> Option<i64> {
    if bits == 1 << 63 || (bits >> 52) & 0x7ff == 0x7ff {
        return None;
    }
    let s = (f64::from_bits(bits) * scale).round();
    // Mirrors zm-storage `scale_word`: a NaN `max_scaled` rejects everything.
    if !(s.is_finite() && s.abs() <= max_scaled) {
        return None;
    }
    let si = s as i64;
    (((si as f64) / scale).to_bits() == bits).then_some(si)
}
fn v8_binop(l: f64, r: f64, op: promql::DenseBinOp) -> f64 {
    use promql::DenseBinOp::*;
    match op {
        Add => l + r,
        Sub => l - r,
        Mul => l * r,
        Div => l / r,
        RSub => r - l,
        RDiv => r / l,
    }
}
const V8_OPS: [promql::DenseBinOp; 6] = {
    use promql::DenseBinOp::*;
    [Add, Sub, Mul, Div, RSub, RDiv]
};
fn v8_welford_ref(s: &mut promql::WelfordSlot, v: f64, n: f64) {
    let d1 = v - (s.mean + s.c_mean);
    v8_kahan(&mut s.mean, &mut s.c_mean, d1 / n);
    let d2 = v - (s.mean + s.c_mean);
    v8_kahan(&mut s.m2, &mut s.c_m2, d1 * d2);
}
fn v8_welford_eq(a: &promql::WelfordSlot, b: &promql::WelfordSlot) -> bool {
    // Rust leaves the sign/payload of NaNs produced by arithmetic unspecified (operand order of
    // commutative ops is codegen-dependent on x86_64), so NaN results compare as a class.
    [
        (a.mean, b.mean),
        (a.c_mean, b.c_mean),
        (a.m2, b.m2),
        (a.c_m2, b.c_m2),
    ]
    .iter()
    .all(|&(x, y)| bits_eq(x, y))
}
fn v8_hist_ref(dst: &mut [f64], comp: Option<&mut [f64]>, src: &[f64], f: f64, div: bool) -> bool {
    let sc = |x: f64| {
        if !div {
            f * x
        } else if f == 1.0 {
            x
        } else {
            x / f
        }
    };
    let mut hz = false;
    match comp {
        Some(c) => {
            for ((d, cv), &x) in dst.iter_mut().zip(c.iter_mut()).zip(src) {
                v8_kahan(d, cv, sc(x));
                hz |= *d == 0.0 && *cv == 0.0;
            }
        }
        None => {
            for (d, &x) in dst.iter_mut().zip(src) {
                *d += sc(x);
                hz |= *d == 0.0;
            }
        }
    }
    hz
}
fn v8_planes<const W: usize>(vals: &[u64], stride: usize, start: usize) -> Vec<u8> {
    let mut p = vec![0x5au8; (W - 1) * stride + start + vals.len() + 3];
    for (i, &v) in vals.iter().enumerate() {
        for b in 0..W {
            p[b * stride + start + i] = (v >> (8 * b)) as u8;
        }
    }
    p
}

#[test]
fn v8_miniblock_transpose_untranspose_match_scalar_planes() {
    use crate::{kernel::miniblock, prop::Rng};
    let mut r = Rng::new(0x4d49_4e32);
    for n in V8_SIZES
        .into_iter()
        .chain([71, 1000, 4095, 4096, 4097, 4103, 8200])
    {
        let v32: Vec<u32> = (0..n)
            .map(|i| match i % 4 {
                0 => r.edge_u32(),
                1 => (V8_SPECIAL_BITS[i % 16] >> 32) as u32,
                _ => r.next_u32(),
            })
            .collect();
        let v64: Vec<u64> = (0..n)
            .map(|i| match i % 3 {
                0 => V8_SPECIAL_BITS[i % 16],
                1 => r.edge_i64() as u64,
                _ => r.next_u64(),
            })
            .collect();
        let mut got = vec![0xa5u8; 3];
        miniblock::transpose_u32(&v32, &mut got);
        let mut want = vec![0xa5u8; 3];
        for b in 0..4 {
            want.extend(v32.iter().map(|&v| (v >> (8 * b)) as u8));
        }
        assert_eq!(got, want, "transpose_u32 n={n}");
        let mut got64 = vec![0x3cu8; 5];
        miniblock::transpose_u64(&v64, &mut got64);
        let mut want64 = vec![0x3cu8; 5];
        for b in 0..8 {
            want64.extend(v64.iter().map(|&v| (v >> (8 * b)) as u8));
        }
        assert_eq!(got64, want64, "transpose_u64 n={n}");
        let windows = [
            (0, n),
            (n.min(1), n.saturating_sub(1)),
            (n / 3, n - n / 3),
            (n / 2, (n - n / 2).min(9)),
            (n.saturating_sub(70), n.min(70)),
        ];
        for (start, len) in windows {
            let mut d32 = vec![0xdead_beef; len];
            miniblock::untranspose_u32(&got[3..], n, start, &mut d32);
            assert_eq!(
                d32,
                &v32[start..start + len],
                "untranspose_u32 n={n} s={start}"
            );
            let mut d64 = vec![u64::MAX; len];
            miniblock::untranspose_u64(&got64[5..], n, start, &mut d64);
            assert_eq!(
                d64,
                &v64[start..start + len],
                "untranspose_u64 n={n} s={start}"
            );
        }
    }
    // Padded strides, zero stride, and strides beyond the u64 leaf bound (scalar path).
    for (n, stride, start) in [
        (100usize, 137usize, 0usize),
        (64, 64, 0),
        (72, 0, 5),
        (40, 41, 1),
        (9, 1 << 20, 3),
        (130, (1 << 20) + 3, 7),
    ] {
        let vals: Vec<u64> = (0..n).map(|_| r.next_u64()).collect();
        if stride >= start + n {
            let p8 = v8_planes::<8>(&vals, stride, start);
            let mut d = vec![0u64; n];
            miniblock::untranspose_u64(&p8, stride, start, &mut d);
            assert_eq!(d, vals, "untranspose_u64 stride={stride}");
            let v32: Vec<u64> = vals.iter().map(|&v| v & 0xffff_ffff).collect();
            let p4 = v8_planes::<4>(&v32, stride, start);
            let mut d32 = vec![0u32; n];
            miniblock::untranspose_u32(&p4, stride, start, &mut d32);
            assert!(d32.iter().zip(&v32).all(|(&a, &b)| u64::from(a) == b));
        } else {
            // Overlapping planes: every plane aliases the same bytes.
            let p = vec![0x81u8; 8 * stride + start + n];
            let mut d = vec![0u64; n];
            miniblock::untranspose_u64(&p, stride, start, &mut d);
            assert!(d.iter().all(|&v| v == 0x8181_8181_8181_8181));
        }
    }
    let big: Vec<u64> = (0..(1u64 << 20) + 9)
        .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        .collect();
    let mut out = vec![];
    miniblock::transpose_u64(&big, &mut out);
    let mut tail = vec![0u64; 75];
    miniblock::untranspose_u64(&out, big.len(), big.len() - 75, &mut tail);
    assert_eq!(tail, &big[big.len() - 75..]);
}

#[test]
#[should_panic(expected = "out of bounds")]
fn v8_untranspose_rejects_short_planes() {
    let mut d = [0u64; 16];
    crate::kernel::miniblock::untranspose_u64(&[0u8; 127], 16, 0, &mut d);
}

#[test]
fn v8_find_delim4_and_parse_u64_digits_match_scalar() {
    use crate::{kernel::scan, prop::Rng};
    let ref_find = |b: &[u8], d: [u8; 4]| b.iter().position(|x| d.contains(x)).unwrap_or(b.len());
    let mut r = Rng::new(0x5a47_454e);
    let base: Vec<u8> = (0..9000).map(|_| b'a' + r.next_usize(26) as u8).collect();
    let delims = [
        *b" ,=\n",
        *b"{}\"\\",
        [0, 0xff, 0x80, 0x7f],
        [b'x'; 4],
        *b"\t\t\r\r",
    ];
    for len in (0..=80).chain([
        127, 128, 129, 4095, 4096, 4097, 4111, 4112, 8191, 8192, 8193, 9000,
    ]) {
        for d in delims {
            let mut buf = base[..len].to_vec();
            assert_eq!(
                scan::find_delim4(&buf, d[0], d[1], d[2], d[3]),
                ref_find(&buf, d)
            );
            for pos in [
                0,
                1,
                15,
                16,
                17,
                31,
                63,
                64,
                len / 2,
                4095,
                4096,
                4097,
                8192,
                len.saturating_sub(1),
            ] {
                if pos >= len {
                    continue;
                }
                for &dk in &d {
                    let saved = buf[pos];
                    buf[pos] = dk;
                    if pos + 5 < len {
                        buf[len - 1] = d[3];
                    }
                    let want = ref_find(&buf, d);
                    assert_eq!(
                        scan::find_delim4(&buf, d[0], d[1], d[2], d[3]),
                        want,
                        "len={len} pos={pos}"
                    );
                    buf[pos] = saved;
                    buf[len - 1] = base[len - 1];
                }
            }
        }
    }
    for v in 0..=255u8 {
        let fill = if v == b'a' { b'b' } else { b'a' };
        let mut buf = vec![fill; 64];
        assert_eq!(scan::find_delim4(&buf, v, v, v, v), 64);
        for pos in 0..64 {
            buf[pos] = v;
            assert_eq!(
                scan::find_delim4(&buf[..], v, fill ^ 1, v, v),
                pos,
                "v={v:#x}"
            );
            assert_eq!(
                scan::find_delim4(&buf[pos / 2..], v, v, v, v),
                pos - pos / 2
            );
            buf[pos] = fill;
        }
    }

    let ref_parse = |b: &[u8]| {
        let (mut a, mut i) = (0u64, 0usize);
        while i < b.len().min(19) && b[i].is_ascii_digit() {
            a = a * 10 + u64::from(b[i] - b'0');
            i += 1;
        }
        (a, i)
    };
    let digits: Vec<u8> = (0..4200).map(|i| b'0' + ((i * 7 + 3) % 10) as u8).collect();
    for len in (0..=40).chain([4095, 4096, 4097, 4200]) {
        let mut buf = digits[..len].to_vec();
        assert_eq!(scan::parse_u64_digits(&buf), ref_parse(&buf));
        for pos in 0..len.min(21) {
            for v in 0..=255u8 {
                let saved = buf[pos];
                buf[pos] = v;
                assert_eq!(
                    scan::parse_u64_digits(&buf),
                    ref_parse(&buf),
                    "len={len} pos={pos} v={v:#x}"
                );
                buf[pos] = saved;
            }
        }
    }
    assert_eq!(
        scan::parse_u64_digits(b"9999999999999999999"),
        (9_999_999_999_999_999_999, 19)
    );
    assert_eq!(
        scan::parse_u64_digits(b"18446744073709551615"),
        (1_844_674_407_370_955_161, 19)
    );
    assert_eq!(scan::parse_u64_digits(b"00000000000000000000042"), (0, 19));
    assert_eq!(
        scan::parse_u64_digits(b"1700000000123 42"),
        (1_700_000_000_123, 13)
    );
}

#[test]
fn v8_scaled_dod_check_and_reconstruct_match_scalar() {
    use crate::prop::Rng;
    let mut r = Rng::new(0x5343_414c);
    for (k, &scale) in V8_POW10.iter().enumerate() {
        for n in V8_SIZES.into_iter().chain([515, 1024, 1029, 2051]) {
            let words: Vec<u64> = (0..n)
                .map(|i| {
                    let (m, div) = match i % 5 {
                        0 => (r.range_i64(-(1 << 40), 1 << 40), scale),
                        1 => (0, scale),
                        2 => (r.range_i64(-10_000, 10_000), V8_POW10[r.next_usize(k + 1)]),
                        _ => (r.range_i64(-10_000_000, 10_000_000), scale),
                    };
                    ((m as f64) / div).to_bits()
                })
                .collect();
            let check = |words: &[u64], max: f64| {
                let mut out = vec![-42i64];
                let ok = codec::scaled_dod_check(words, scale, max, &mut out);
                let want: Option<Vec<i64>> = words
                    .iter()
                    .map(|&w| v8_scale_word(w, scale, max))
                    .collect();
                assert_eq!(ok, want.is_some(), "k={k} n={}", words.len());
                match want {
                    Some(w) => assert_eq!(&out[1..], &w[..]),
                    None => assert_eq!(out, [-42]),
                }
            };
            check(&words, V8_MAX_SCALED);
            assert!(
                words
                    .iter()
                    .all(|&w| v8_scale_word(w, scale, V8_MAX_SCALED).is_some())
            );
            let mut bad = words.clone();
            for pos in [0, 1, 3, 4, n / 2, n.saturating_sub(4), n.saturating_sub(1)] {
                if pos >= n {
                    continue;
                }
                for &b in V8_SPECIAL_BITS.iter().chain(&[
                    0.1f64.to_bits(),
                    2.5f64.to_bits(),
                    (2f64.powi(51) + 0.5).to_bits(),
                ]) {
                    let saved = bad[pos];
                    bad[pos] = b;
                    check(&bad, V8_MAX_SCALED);
                    bad[pos] = saved;
                }
            }
            if n <= 129 {
                for max in [100.0, 0.0, -1.0, f64::NAN, 9_007_199_254_740_992.0, 1e300] {
                    check(&words, max);
                }
            }
        }
    }
    // Half-ULP ties in [2^51, 2^52), magnitude bound, and parameters outside the leaf domain.
    let ties: Vec<u64> = (0..64)
        .map(|i| (2f64.powi(51) + (i as f64) * 0.5).to_bits())
        .chain((0..64).map(|i| (V8_MAX_SCALED - 40.0 + i as f64).to_bits()))
        .collect();
    for scale in [
        1.0,
        10.0,
        0.5,
        3.0,
        -10.0,
        0.0,
        f64::INFINITY,
        f64::NAN,
        1e-310,
    ] {
        for max in [V8_MAX_SCALED, f64::NAN, 1e300] {
            let mut out = vec![];
            let ok = codec::scaled_dod_check(&ties, scale, max, &mut out);
            let want: Option<Vec<i64>> =
                ties.iter().map(|&w| v8_scale_word(w, scale, max)).collect();
            assert_eq!(ok, want.is_some(), "scale={scale} max={max}");
            assert_eq!(out, want.unwrap_or_default());
            for w in ties.iter().step_by(7) {
                assert_eq!(
                    codec::scale_word(*w, scale, max),
                    v8_scale_word(*w, scale, max)
                );
            }
        }
    }

    for order2 in [false, true] {
        for scale in [1.0, 10.0, 1e3, 1e9, 0.5, 3.0, 7.0] {
            for n in V8_SIZES.into_iter().chain([1031, 2048]) {
                let deltas: Vec<i64> = (0..n).map(|_| r.edge_i64()).collect();
                let (a0, d0) = (r.edge_i64(), r.edge_i64());
                let (mut ra, mut rd, mut want) = (a0, d0, vec![]);
                for &x in &deltas {
                    if order2 {
                        rd = rd.wrapping_add(x);
                    }
                    ra = ra.wrapping_add(if order2 { rd } else { x });
                    want.push(((ra as f64) / scale).to_bits());
                }
                let (mut a, mut d, mut out) = (a0, d0, vec![7u64]);
                codec::scaled_dod_reconstruct(&deltas, &mut a, &mut d, scale, order2, &mut out);
                assert_eq!((a, d), (ra, rd), "order2={order2} n={n}");
                assert_eq!(&out[1..], &want[..]);
                // Streaming across arbitrary split points carries (acc, delta) exactly.
                let (mut a, mut d, mut out, mut rest) = (a0, d0, vec![], &deltas[..]);
                while !rest.is_empty() {
                    let take = (1 + r.next_usize(600)).min(rest.len());
                    codec::scaled_dod_reconstruct(
                        &rest[..take],
                        &mut a,
                        &mut d,
                        scale,
                        order2,
                        &mut out,
                    );
                    rest = &rest[take..];
                }
                assert_eq!((a, d, out), (ra, rd, want));
            }
        }
    }
}

#[test]
fn v8_dense_extrema_binop_welford_match_scalar() {
    use crate::prop::Rng;
    use promql::WelfordSlot;
    let mut r = Rng::new(0x534f_4144);
    for n in V8_SIZES.into_iter().chain([255, 256, 257, 258, 515]) {
        for is_max in [false, true] {
            let mut slots: Vec<steps::Slot> = (0..n)
                .map(|_| steps::Slot {
                    value: v8_f64(&mut r, 4),
                    correction: f64::from_bits(r.next_u64()),
                })
                .collect();
            let mut want = slots.clone();
            for _ in 0..4 {
                let row: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 3)).collect();
                steps::accumulate_extrema(&mut slots, &row, is_max);
                for (w, &v) in want.iter_mut().zip(&row) {
                    if (is_max && v > w.value) || (!is_max && v < w.value) {
                        w.value = v;
                    }
                }
            }
            for (g, w) in slots.iter().zip(&want) {
                assert_eq!(
                    g.value.to_bits(),
                    w.value.to_bits(),
                    "extrema n={n} max={is_max}"
                );
                assert_eq!(g.correction.to_bits(), w.correction.to_bits());
            }
        }
        for op in V8_OPS {
            let lhs: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 4)).collect();
            let rhs: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 4)).collect();
            let mut got = lhs.clone();
            promql::dense_binop_vec(&mut got, &rhs, op);
            for ((g, &l), &rv) in got.iter().zip(&lhs).zip(&rhs) {
                assert!(bits_eq(*g, v8_binop(l, rv, op)), "{op:?} n={n} {l} {rv}");
            }
            for s in [
                2.5,
                -0.0,
                0.0,
                f64::INFINITY,
                f64::NAN,
                f64::from_bits(STALE_BITS),
                1e-310,
                -3.0,
            ] {
                let mut got = lhs.clone();
                promql::dense_binop_scalar(&mut got, s, op);
                for (g, &l) in got.iter().zip(&lhs) {
                    assert!(bits_eq(*g, v8_binop(l, s, op)), "{op:?} scalar={s} n={n}");
                }
            }
        }
        for special_one_in in [usize::MAX, 97, 5] {
            let mut slots: Vec<WelfordSlot> = (0..n)
                .map(|_| WelfordSlot {
                    mean: v8_f64(&mut r, special_one_in),
                    ..WelfordSlot::default()
                })
                .collect();
            let mut want = slots.clone();
            for cnt in 2..=14 {
                let row: Vec<f64> = (0..n)
                    .map(|i| {
                        if i % 13 == 0 {
                            let v = f64::from_bits(V8_SPECIAL_BITS[(i / 13 + cnt) % 16]);
                            if v.abs() <= 1e30 { v } else { 1e30 }
                        } else {
                            v8_f64(&mut r, special_one_in)
                        }
                    })
                    .collect();
                promql::dense_welford(&mut slots, &row, cnt as f64);
                for (w, &v) in want.iter_mut().zip(&row) {
                    v8_welford_ref(w, v, cnt as f64);
                }
            }
            for (i, (g, w)) in slots.iter().zip(&want).enumerate() {
                assert!(v8_welford_eq(g, w), "welford n={n} i={i} {g:?} vs {w:?}");
            }
        }
    }
    // Overflow, NaN and Inf lanes next to finite lanes (exact scalar replay of non-finite lanes).
    let init = [
        -0.0,
        1.0,
        2.0,
        3.0,
        1e308,
        -0.0,
        1e26,
        7.5,
        f64::MAX,
        -f64::MAX,
    ];
    let rows = [
        [
            -0.0,
            f64::NAN,
            4.0,
            f64::INFINITY,
            -1e308,
            f64::NEG_INFINITY,
            1.0,
            -7.5,
            -f64::MAX,
            f64::MAX,
        ],
        [0.0, 5.0, 6.0, 2.0, 0.0, 1.0, -1e26, 7.5, 1.0, -1.0],
        [1e-300, -5.0, 1e300, -1e300, 3.0, 2.0, 1e26, 0.0, 0.0, 0.0],
    ];
    for count in [0.0, f64::NAN, f64::INFINITY, 2.0] {
        let mut got: Vec<WelfordSlot> = init
            .iter()
            .map(|&m| WelfordSlot {
                mean: m,
                ..WelfordSlot::default()
            })
            .collect();
        let mut want = got.clone();
        for (k, row) in rows.iter().enumerate() {
            let n = if count == 2.0 { 2.0 + k as f64 } else { count };
            promql::dense_welford(&mut got, row, n);
            for (w, &v) in want.iter_mut().zip(row) {
                v8_welford_ref(w, v, n);
            }
        }
        for (g, w) in got.iter().zip(&want) {
            assert!(
                v8_welford_eq(g, w),
                "welford special count={count}: {g:?} vs {w:?}"
            );
        }
    }
}

#[test]
fn v8_hist_combine_kahan_matches_combine_side() {
    use crate::prop::Rng;
    let mut r = Rng::new(0x4849_5354);
    for n in V8_SIZES.into_iter().chain([514, 1027]) {
        for factor in [
            1.0,
            -1.0,
            2.5,
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            1e-310,
            3.0,
        ] {
            for is_div in [false, true] {
                for with_comp in [false, true] {
                    let dst0: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 6)).collect();
                    let comp0: Vec<f64> = (0..n)
                        .map(|i| {
                            if i % 3 == 0 {
                                0.0
                            } else {
                                v8_f64(&mut r, 8) * 1e-17
                            }
                        })
                        .collect();
                    let src: Vec<f64> = (0..n)
                        .map(|i| match i % 7 {
                            0 => -dst0[i],
                            1 => dst0[i],
                            _ => v8_f64(&mut r, 6),
                        })
                        .collect();
                    let (mut d, mut c) = (dst0.clone(), comp0.clone());
                    let (mut wd, mut wc) = (dst0.clone(), comp0.clone());
                    let (gz, wz) = if with_comp {
                        (
                            promql::hist_combine_kahan(
                                &mut d,
                                Some(&mut c[..]),
                                &src,
                                factor,
                                is_div,
                            ),
                            v8_hist_ref(&mut wd, Some(&mut wc[..]), &src, factor, is_div),
                        )
                    } else {
                        (
                            promql::hist_combine_kahan(&mut d, None, &src, factor, is_div),
                            v8_hist_ref(&mut wd, None, &src, factor, is_div),
                        )
                    };
                    let tag = format!("n={n} f={factor} div={is_div} comp={with_comp}");
                    assert_eq!(gz, wz, "has_zero {tag}");
                    assert!(d.iter().zip(&wd).all(|(&a, &b)| bits_eq(a, b)), "dst {tag}");
                    assert!(
                        c.iter().zip(&wc).all(|(&a, &b)| bits_eq(a, b)),
                        "comp {tag}"
                    );
                }
            }
        }
    }
    // Neumaier cancellation and exact zero-bucket detection (comp == 0 vs comp != 0).
    let mut d = vec![1e26; 64];
    let mut c = vec![0.0; 64];
    promql::hist_combine_kahan(&mut d, Some(&mut c[..]), &[1.0; 64], 1.0, false);
    assert!(!promql::hist_combine_kahan(
        &mut d,
        Some(&mut c[..]),
        &[1e26; 64],
        -1.0,
        false
    ));
    assert!(d.iter().zip(&c).all(|(&x, &y)| x == 0.0 && y == 1.0));
    let mut d = vec![2.5; 33];
    assert!(promql::hist_combine_kahan(
        &mut d, None, &[5.0; 33], -2.0, true
    ));
    assert!(d.iter().all(|&x| x.to_bits() == 0));
}

#[test]
fn prop_v8_leaves_0ulp_parity() {
    use crate::{
        kernel::{miniblock, scan},
        prop,
    };
    prop::check(
        "v8_leaves_0ulp",
        128,
        |r| (r.next_usize(1100), r.next_u64()),
        |&(n, s)| {
            prop::shrink_u64(n as u64)
                .into_iter()
                .map(|m| (m as usize, s))
                .collect()
        },
        |&(n, seed)| -> Result<(), String> {
            let mut r = prop::Rng::new(seed);
            let f: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 5)).collect();
            let g: Vec<f64> = (0..n).map(|_| v8_f64(&mut r, 5)).collect();
            let words: Vec<u64> = f.iter().map(|v| v.to_bits()).collect();
            // MIN2 byte planes round-trip.
            let mut planes = vec![];
            miniblock::transpose_u64(&words, &mut planes);
            let mut back = vec![0u64; n];
            miniblock::untranspose_u64(&planes, n, 0, &mut back);
            let w32: Vec<u32> = words.iter().map(|&w| (w >> 17) as u32).collect();
            let mut p32 = vec![];
            miniblock::transpose_u32(&w32, &mut p32);
            let mut b32 = vec![0u32; n];
            miniblock::untranspose_u32(&p32, n, 0, &mut b32);
            if back != words || b32 != w32 {
                return Err("miniblock round-trip mismatch".into());
            }
            // Scanners over the raw little-endian bytes.
            let bytes: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
            let d = [r.next_u32() as u8, b' ', b'\n', r.next_u32() as u8];
            let want = bytes
                .iter()
                .position(|b| d.contains(b))
                .unwrap_or(bytes.len());
            if scan::find_delim4(&bytes, d[0], d[1], d[2], d[3]) != want {
                return Err(format!("find_delim4 mismatch delims={d:?}"));
            }
            let digits: Vec<u8> = bytes.iter().map(|b| b'0' + b % 11).collect();
            let (v, c) = scan::parse_u64_digits(&digits);
            let c_want = digits
                .iter()
                .take(19)
                .take_while(|b| b.is_ascii_digit())
                .count();
            let v_want = digits[..c_want]
                .iter()
                .fold(0u64, |a, &b| a * 10 + u64::from(b - b'0'));
            if (v, c) != (v_want, c_want) {
                return Err("parse_u64_digits mismatch".into());
            }
            // SCALED_DOD.
            let scale = V8_POW10[r.next_usize(10)];
            let mut out = vec![];
            let ok = codec::scaled_dod_check(&words, scale, V8_MAX_SCALED, &mut out);
            let want: Option<Vec<i64>> = words
                .iter()
                .map(|&w| v8_scale_word(w, scale, V8_MAX_SCALED))
                .collect();
            if ok != want.is_some() || out != want.clone().unwrap_or_default() {
                return Err("scaled_dod_check mismatch".into());
            }
            let deltas: Vec<i64> = words
                .iter()
                .map(|&w| w as i64 >> r.next_usize(64))
                .collect();
            let order2 = r.bool();
            let (mut a, mut dl, mut rec) = (r.edge_i64(), r.edge_i64(), vec![]);
            let (mut ra, mut rd) = (a, dl);
            codec::scaled_dod_reconstruct(&deltas, &mut a, &mut dl, scale, order2, &mut rec);
            for (&x, &got) in deltas.iter().zip(&rec) {
                if order2 {
                    rd = rd.wrapping_add(x);
                }
                ra = ra.wrapping_add(if order2 { rd } else { x });
                if got != ((ra as f64) / scale).to_bits() {
                    return Err("scaled_dod_reconstruct word mismatch".into());
                }
            }
            if (a, dl) != (ra, rd) {
                return Err("scaled_dod_reconstruct state mismatch".into());
            }
            // Dense SoA operators.
            let is_max = r.bool();
            let mut slots: Vec<steps::Slot> = g
                .iter()
                .map(|&v| steps::Slot {
                    value: v,
                    correction: 0.5,
                })
                .collect();
            steps::accumulate_extrema(&mut slots, &f, is_max);
            for ((s, &v), &cur) in slots.iter().zip(&f).zip(&g) {
                let w = if (is_max && v > cur) || (!is_max && v < cur) {
                    v
                } else {
                    cur
                };
                if s.value.to_bits() != w.to_bits() || s.correction != 0.5 {
                    return Err("dense_extrema mismatch".into());
                }
            }
            let op = V8_OPS[r.next_usize(6)];
            let mut bv = f.clone();
            promql::dense_binop_vec(&mut bv, &g, op);
            let sc = v8_f64(&mut r, 3);
            let mut bs = f.clone();
            promql::dense_binop_scalar(&mut bs, sc, op);
            for i in 0..n {
                if !bits_eq(bv[i], v8_binop(f[i], g[i], op))
                    || !bits_eq(bs[i], v8_binop(f[i], sc, op))
                {
                    return Err(format!("dense_binop {op:?} mismatch at {i}"));
                }
            }
            let mut ws: Vec<promql::WelfordSlot> = g
                .iter()
                .map(|&m| promql::WelfordSlot {
                    mean: m,
                    ..Default::default()
                })
                .collect();
            let mut wr = ws.clone();
            for cnt in 2..5 {
                promql::dense_welford(&mut ws, &f, cnt as f64);
                for (w, &v) in wr.iter_mut().zip(&f) {
                    v8_welford_ref(w, v, cnt as f64);
                }
            }
            if !ws.iter().zip(&wr).all(|(a, b)| v8_welford_eq(a, b)) {
                return Err("dense_welford mismatch".into());
            }
            // Native histogram combine.
            let (factor, is_div) = (*r.choose(&[1.0, -1.0, 2.5, 0.0, f64::NAN]), r.bool());
            let (mut hd, mut hc, mut wd, mut wc) =
                (g.clone(), vec![0.0; n], g.clone(), vec![0.0; n]);
            let hz = promql::hist_combine_kahan(&mut hd, Some(&mut hc[..]), &f, factor, is_div);
            let wz = v8_hist_ref(&mut wd, Some(&mut wc[..]), &f, factor, is_div);
            if hz != wz
                || !hd.iter().zip(&wd).all(|(&a, &b)| bits_eq(a, b))
                || !hc.iter().zip(&wc).all(|(&a, &b)| bits_eq(a, b))
            {
                return Err("hist_combine_kahan mismatch".into());
            }
            Ok(())
        },
    );
}

#[cfg(all(feature = "profile-kernels", zero_native))]
#[test]
fn v8_wrappers_dispatch_to_native_leaves() {
    use crate::kernel::{miniblock, profile, scan};
    let count = |name: &str| {
        profile::calls()
            .find(|(n, _)| *n == name)
            .map_or(0, |(_, c)| c)
    };
    let names = [
        "TRANSPOSE_U32",
        "UNTRANSPOSE_U32",
        "TRANSPOSE_U64",
        "UNTRANSPOSE_U64",
        "FIND_DELIM4",
        "PARSE_U64_DIGITS",
        "SCALED_DOD_CHECK",
        "SCALED_DOD_RECONSTRUCT",
        "DENSE_EXTREMA",
        "DENSE_BINOP_F64",
        "DENSE_WELFORD",
        "HIST_COMBINE_KAHAN",
    ];
    let before: Vec<u64> = names.iter().map(|n| count(n)).collect();
    let (w32, w64) = ([7u32; 100], [9u64; 100]);
    let (mut p32, mut p64) = (vec![], vec![]);
    miniblock::transpose_u32(&w32, &mut p32);
    miniblock::transpose_u64(&w64, &mut p64);
    miniblock::untranspose_u32(&p32, 100, 0, &mut [0; 100]);
    miniblock::untranspose_u64(&p64, 100, 0, &mut [0; 100]);
    assert_eq!(scan::find_delim4(&[b'a'; 64], b' ', b',', b'=', b'\n'), 64);
    assert_eq!(
        scan::parse_u64_digits(b"1700000000000"),
        (1_700_000_000_000, 13)
    );
    assert!(codec::scaled_dod_check(
        &[1.5f64.to_bits(); 8],
        10.0,
        V8_MAX_SCALED,
        &mut vec![]
    ));
    codec::scaled_dod_reconstruct(&[1; 8], &mut 0, &mut 0, 10.0, true, &mut vec![]);
    steps::accumulate_extrema(&mut [steps::Slot::default(); 8], &[1.0; 8], true);
    promql::dense_binop_scalar(&mut [1.0; 8], 2.0, promql::DenseBinOp::Mul);
    promql::dense_welford(&mut [promql::WelfordSlot::default(); 8], &[1.0; 8], 2.0);
    promql::hist_combine_kahan(&mut [1.0; 8], None, &[1.0; 8], 1.0, false);
    for (n, b) in names.iter().zip(before) {
        assert!(count(n) > b, "{n} did not dispatch to its native leaf");
    }
}

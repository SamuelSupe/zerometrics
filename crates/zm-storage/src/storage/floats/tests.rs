use super::*;
use crate::{model::SampleRef, storage::codec};

#[test]
fn clipped_values_and_merged_samples_preserve_the_original_xor_words() {
    for width in 1..=4 {
        for offset in 0..=8 - width {
            let mut bit = 1u64 << (8 * offset);
            bit |= 1u64 << (8 * (offset + width - 1));
            let samples: Vec<_> = (0..2053)
                .map(|i| {
                    let word = 2f64.to_bits() ^ if i % 3 == 1 { bit } else { 0 };
                    SampleRef::float(-1533 + i * 113, f64::from_bits(word))
                })
                .collect();
            let (mut data, mut scratch) = (Vec::new(), Vec::new());
            codec::encode(&samples, &mut data, &mut scratch).unwrap();
            let grid = codec::regular_values(&data, &mut scratch).unwrap().unwrap();
            let col = Arc::new(
                Column::from_values(grid.first, grid.stride, &mut scratch, grid.packed).unwrap(),
            );
            for bounds in [
                0..1,
                0..2053,
                1..2,
                1..257,
                255..1032,
                2047..2053,
                2052..2053,
            ] {
                let view = Span {
                    column: col.clone(),
                    bounds: bounds.clone(),
                };
                let expected = &samples[bounds];
                let mut merged = vec![[17, 27]];
                view.append_to(&mut merged);
                assert_eq!(merged[0], [17, 27]);
                assert_eq!(merged.len(), expected.len() + 1);
                let bits = view.bits(&mut scratch);
                assert_eq!(bits.len(), expected.len());
                let expected_flags = kernel::float_flags(bits).unwrap();
                let expected_exact = expected_flags.vector_extrema
                    && samples.iter().all(|p| {
                        let f = f64::from_bits(p.bits);
                        f.abs() <= ((1u64 << 53) / samples.len() as u64) as f64 && f == f.trunc()
                    });
                if let Some((packed, start)) = view.packed() {
                    let result = packed.reduce(start..start + view.len());
                    assert_eq!(
                        result.min.to_bits(),
                        kernel::extreme::<false>(bits).to_bits()
                    );
                    assert_eq!(
                        result.max.to_bits(),
                        kernel::extreme::<true>(bits).to_bits()
                    );
                    if expected_exact {
                        assert_eq!(result.sum, kernel::sum_exact(bits));
                    }
                }
                for (i, p) in expected.iter().enumerate() {
                    assert_eq!(view.word(i), p.bits);
                    assert_eq!(bits[i], p.bits);
                    assert_eq!(merged[i + 1], [p.ts as u64, p.bits]);
                }
                assert_eq!(view.exact_sum(&mut scratch), expected_exact);
                if expected.len() == samples.len() {
                    assert_eq!(view.ascending(), expected_flags.ascending);
                    assert_eq!(view.vector_extrema(), expected_flags.vector_extrema);
                }
            }
        }
    }
}

#[test]
fn packed_boundaries_recheck_exceptional_lanes_before_shortcuts() {
    let mut words = vec![2048f64.to_bits(); 2053];
    let mut scratch = Vec::new();
    for index in [0, 1, 2, 3, 4, 1019, 1020, 1021, 2047, 2052] {
        for word in [
            0,
            (-0f64).to_bits(),
            1 << 40,
            2049f64.to_bits(),
            1.5f64.to_bits(),
            (-1f64).to_bits(),
            f64::INFINITY.to_bits(),
            f64::NAN.to_bits(),
        ] {
            words[index] = word;
            let mut data = vec![];
            kernel::pack(&mut data, &words[1..], words[0], 4, 4);
            let c = kernel::Packed {
                first: 1,
                step: 1,
                base: words[0],
                offset: 4,
                width: 4,
                data: &data,
            };
            let result = Column::from_values(0, 1, &mut scratch, Some(c));
            let Some(flags) = kernel::float_flags(&words) else {
                assert!(result.is_none());
                continue;
            };
            let s = Span {
                column: Arc::new(result.unwrap()),
                bounds: 0..words.len(),
            };
            assert_eq!(s.ascending(), flags.ascending);
            assert_eq!(s.vector_extrema(), flags.vector_extrema);
            assert_eq!(
                s.exact_sum(&mut scratch),
                flags.vector_extrema && f64::from_bits(word).fract() == 0.
            );
        }
        words[index] = 2048f64.to_bits();
    }
}

#[test]
fn clipped_column_with_a_mutable_tail_keeps_late_points_and_rejects_duplicate_times() {
    let pair = |t: i64| [t as u64, ((t * 7) as f64).to_bits()];
    let column = Arc::new(Column::new(&[-8, -4, 0, 4, 8].map(pair)).unwrap());
    let row = |tail: &[i64]| Row {
        base: Some(Span {
            column: column.clone(),
            bounds: 1..4,
        }),
        rest: tail.iter().copied().map(pair).collect(),
        ..Row::default()
    };
    for tail in [[8, 12, 16], [8, -2, 12], [-6, 10, 6]] {
        let mut expected = vec![-4, 0, 4];
        expected.extend(tail);
        expected.sort_unstable();
        let expected = expected.into_iter().map(pair).collect::<Vec<_>>();
        let mut scratch = vec![pair(99)];
        let input = row(&tail).input(&mut scratch).unwrap();
        assert_eq!(input.pairs(), expected);
        let mut actual = vec![];
        input.into_span().unwrap().append_to(&mut actual);
        assert_eq!(actual, expected);
    }
    let mut scratch = vec![pair(99)];
    assert_eq!(
        row(&[]).input(&mut scratch).unwrap().pairs(),
        [-4, 0, 4].map(pair)
    );
    let duplicate = row(&[9, 4]).input(&mut scratch).unwrap();
    assert_eq!(duplicate.pairs(), [-4, 0, 4, 4, 9].map(pair));
    assert!(matches!(duplicate.into_span(), Err(e) if e.is::<Unsupported>()));
    let mut late = row(&[9]);
    late.rest[0][1] = kernel::STALE_BITS;
    let source = late.input(&mut scratch).unwrap();
    assert_eq!(source.pairs()[3][1], kernel::STALE_BITS);
    assert!(matches!(source.into_span(), Err(e) if e.is::<Unsupported>()));
}

#[test]
fn plain_pairs_keep_irregular_grids_and_reject_invalid_time_ranges() {
    for len in [1, 2, 16, 17, 18, 256, 257, 258, 517] {
        let mut pairs: Vec<_> = (0..len)
            .map(|i| [(-512i64 + 3 * i as i64) as u64, (i as f64).to_bits()])
            .collect();
        let col = Column::new(&pairs).unwrap();
        assert_eq!(col.stride, if len == 1 { 1 } else { 3 });
        for i in 1..len {
            let prior = pairs[i][0];
            pairs[i][0] = pairs[i - 1][0];
            assert!(Column::new(&pairs).is_none(), "duplicate at {i}");
            pairs[i][0] = i64::MIN as u64;
            assert!(Column::new(&pairs).is_none(), "inversion at {i}");
            pairs[i][0] = prior.wrapping_add(1);
            let col = Column::new(&pairs).unwrap();
            if len > 2 {
                assert_eq!(col.stride, 0);
            }
            assert_eq!(col.time(i) as u64, pairs[i][0]);
            assert_eq!(col.slice(i..i + 1, &mut vec![]), &[pairs[i][1]]);
            pairs[i][0] = prior;
        }
    }
    assert!(Column::new(&[[i64::MIN as u64, 0], [0, 0]]).is_none());
    assert!(Column::new(&[[0, 0], [i64::MAX as u64, 0]]).is_some());
}

#[test]
fn plain_sum_uses_the_whole_column_bound_even_for_a_clipped_span() {
    let n = 1031;
    let bound = ((1u64 << 53) / n as u64) as f64;
    let mut pairs: Vec<_> = (0..n).map(|i| [i as u64, (-bound).to_bits()]).collect();
    for i in [0, 1, 7, 8, 511, 512, 513, 1023, 1024, n - 1] {
        for v in [
            0.,
            -0.,
            f64::from_bits(1),
            1.5,
            -1.5,
            bound,
            bound + 1.,
            -bound - 1.,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
            f64::from_bits(kernel::STALE_BITS),
        ] {
            pairs[i][1] = v.to_bits();
            let Some(col) = Column::new(&pairs) else {
                assert!(!v.is_finite());
                continue;
            };
            let span = Span {
                column: Arc::new(col),
                bounds: 9..33,
            };
            let expected = v.to_bits() != (-0f64).to_bits() && v.abs() <= bound && v.trunc() == v;
            assert_eq!(
                span.exact_sum(&mut vec![]),
                expected,
                "index={i}, value={v:?}"
            );
        }
        pairs[i][1] = (-bound).to_bits();
    }
}

#[test]
fn packed_integer_limit_excludes_the_first_nonexact_subset() {
    // The odd length leaves room below the limit for a fractional value in
    // the same exponent band. All variants fit a four-byte XOR delta.
    let len = 2047;
    let bound = ((1u64 << 53) / len as u64) as f64;
    let mut scratch = vec![];
    let mut data = vec![];
    for sign in [1., -1.] {
        let base = (sign * bound).to_bits();
        let mut words = vec![base; len];
        for i in [1, 2, 3, 4, 1020, 1021, 1022, 1023, 1024, len - 1] {
            for (one, exact) in [(bound, true), (bound + 1., false), (bound - 0.5, false)] {
                words[i] = (sign * one).to_bits();
                assert_eq!((words[i] ^ base) >> 32, 0);
                data.clear();
                kernel::pack(&mut data, &words[1..], base, 0, 4);
                let c = kernel::Packed {
                    first: 1,
                    step: 1,
                    base,
                    offset: 0,
                    width: 4,
                    data: &data,
                };
                let col = Column::from_values(0, 1, &mut scratch, Some(c)).unwrap();
                let span = Span {
                    column: Arc::new(col),
                    bounds: 0..len,
                };
                assert_eq!(
                    span.exact_sum(&mut scratch),
                    exact,
                    "i={i} v={}",
                    sign * one
                );
            }
            words[i] = base;
        }
    }
}

#[test]
fn packed_bins_neutralize_partial_vectors_and_preserve_clipped_boundaries() {
    use crate::kernel::packed::Stat;
    let mut actual = Vec::new();
    for (width, offset) in [(1, 5), (2, 5), (3, 4), (4, 4)] {
        let words: Vec<_> = (0..8192)
            .map(|i| {
                let f = 65536. + 16. * ((i * 17) % 191) as f64;
                (if width == 4 && i % 5 == 0 { -f } else { f }).to_bits()
            })
            .collect();
        let mut bytes = vec![];
        kernel::pack(&mut bytes, &words[1..], words[0], offset, width);
        let c = kernel::Packed {
            first: 1,
            step: 1,
            base: words[0],
            offset,
            width,
            data: &bytes,
        };
        for n in [
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 15, 32, 127, 151, 256, 257, 511, 1020, 1023, 1024,
        ] {
            for start in [0, 1, 17, words.len().saturating_sub(9 * n)] {
                let end = start + (words.len() - start) / n * n;
                for op in [Stat::Sum, Stat::Min, Stat::Max] {
                    c.bins(start..end, n, op, &mut actual);
                    assert_eq!(actual.len(), (end - start) / n);
                    for (b, &v) in words[start..end].chunks_exact(n).zip(&actual) {
                        let floats = b.iter().copied().map(f64::from_bits);
                        let expected = match op {
                            Stat::Min => floats.fold(f64::INFINITY, f64::min),
                            Stat::Max => floats.fold(f64::NEG_INFINITY, f64::max),
                            Stat::Sum => floats.sum(),
                        };
                        assert_eq!(
                            v.to_bits(),
                            expected.to_bits(),
                            "width={width} n={n} start={start}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn multi_span_kway_merge_parity() {
    let mk_span = |pts: &[(i64, f64)]| -> Span {
        let pairs: Vec<[u64; 2]> = pts.iter().map(|&(t, v)| [t as u64, v.to_bits()]).collect();
        let col = Arc::new(Column::new(&pairs).unwrap());
        Span {
            column: col,
            bounds: 0..pts.len(),
        }
    };
    let check_merge = |spans: Vec<Span>, rest: Vec<[u64; 2]>| {
        let mut expected = Vec::new();
        for sp in &spans {
            sp.append_to(&mut expected);
        }
        expected.extend_from_slice(&rest);
        expected.sort_unstable_by_key(|p| p[0] as i64);

        let row_for_finish = Row {
            base: spans.first().map(|s| Span {
                column: s.column.clone(),
                bounds: s.bounds.clone(),
            }),
            extra: spans[1..]
                .iter()
                .map(|s| Span {
                    column: s.column.clone(),
                    bounds: s.bounds.clone(),
                })
                .collect(),
            rest: rest.clone(),
            rest_runs: SmallVec::new(),
        };
        let merged_span = row_for_finish.finish().unwrap().unwrap();
        let mut got_finish = Vec::new();
        merged_span.append_to(&mut got_finish);
        assert_eq!(got_finish, expected);

        let row_for_input = Row {
            base: spans.first().map(|s| Span {
                column: s.column.clone(),
                bounds: s.bounds.clone(),
            }),
            extra: spans[1..]
                .iter()
                .map(|s| Span {
                    column: s.column.clone(),
                    bounds: s.bounds.clone(),
                })
                .collect(),
            rest,
            rest_runs: SmallVec::new(),
        };
        let mut scratch = Vec::new();
        let win = row_for_input.input(&mut scratch).unwrap();
        assert_eq!(win.pairs(), expected.as_slice());
    };

    // 1. Disjoint contiguous regular spans (fast stride concat path).
    let s1 = mk_span(
        &(0..16)
            .map(|i| (1000 + i * 10, i as f64))
            .collect::<Vec<_>>(),
    );
    let s2 = mk_span(
        &(16..32)
            .map(|i| (1000 + i * 10, i as f64))
            .collect::<Vec<_>>(),
    );
    let s3 = mk_span(
        &(32..48)
            .map(|i| (1000 + i * 10, i as f64))
            .collect::<Vec<_>>(),
    );
    check_merge(vec![s2, s1, s3], vec![]);

    // 2. 2-way overlapping interleaved spans (normal + late).
    let a = mk_span(
        &(0..40)
            .map(|i| (1000 + i * 20, i as f64))
            .collect::<Vec<_>>(),
    );
    let b = mk_span(
        &(0..35)
            .map(|i| (1007 + i * 20, 100.0 + i as f64))
            .collect::<Vec<_>>(),
    );
    check_merge(vec![a, b], vec![]);

    // 3. 5-way overlapping irregular spans + head tail.
    let five: Vec<Span> = (0..5)
        .map(|k| {
            let pts: Vec<(i64, f64)> = (0..25)
                .map(|i| (5000 + i * 100 + k * 13 + (i % 3), (k * 100 + i) as f64))
                .collect();
            mk_span(&pts)
        })
        .collect();
    let head_tail = vec![[5002u64, 9.5f64.to_bits()], [7800u64, 19.5f64.to_bits()]];
    check_merge(five, head_tail);

    // 4. 12-way overlapping spans (exercises BinaryHeap path > 8 runs).
    let twelve: Vec<Span> = (0..12)
        .map(|k| {
            let pts: Vec<(i64, f64)> = (0..10)
                .map(|i| (10_000 + i * 200 + k * 11, (k * 10 + i) as f64))
                .collect();
            mk_span(&pts)
        })
        .collect();
    check_merge(twelve, vec![]);
}

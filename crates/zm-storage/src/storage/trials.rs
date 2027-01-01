//! Bench-only access to private storage layouts (`#[cfg(all(feature = "bench", target_arch = "aarch64"))]`).
use crate::{
    catalog::Catalog,
    kernel::{
        self, Packed, enabled, extreme, float_flags, pack, packed::Stat, steps, sum_exact,
        variation, write,
    },
    model::{Batch, NAME, SampleRef},
    storage::head::{Head, Last},
};
use std::hint::black_box;

pub fn run(mut measure: impl FnMut(&str, usize, &mut dyn FnMut())) {
    let (mut catalog, mut batch, mut points, mut values) =
        (Catalog::default(), Batch::default(), Vec::new(), Vec::new());
    for i in 0..4096 {
        let key = batch
            .key(&mut [(NAME, "load"), ("id", &i.to_string())])
            .unwrap();
        catalog.insert(key.hash, batch.key_bytes(key)).unwrap();
        let value = (20000 + ((i * 217) % 10007)) as f64;
        batch.push(key, SampleRef::float(1234, value)).unwrap();
        points.push(SampleRef::float(3 * i, value));
        values.push(value.to_bits());
    }
    batch.resolve(&catalog);
    let mut scratch = Vec::with_capacity(4096);
    let latest = vec![Last::from_sample(SampleRef::float(1233, 5.)); 4096];
    for n in [16, 32, 64, 128, 256, 1024, 2000, 4096] {
        measure("fresh", n, &mut || {
            black_box(write::fresh(black_box(&latest[..n]), 1234));
        });
        measure("wal_gather", n, &mut || {
            black_box(write::gather(
                black_box(&batch.points[..n]),
                0,
                1234,
                &mut scratch,
            ));
            black_box(&scratch);
        });
        let (mut head, mut updated) = (Head::for_series(n), vec![Last::default(); n]);
        measure("head_run", n, &mut || {
            if head.len() + n > 65536 {
                head = Head::for_series(n);
            }
            head.append_run(0, head.len() as i64, black_box(&values[..n]), &mut updated);
            black_box(&head);
        });
        measure("column_gather", n, &mut || {
            let src = black_box(&points[..n]);
            let mask = write::regular(src, &mut scratch).unwrap_or_else(|| {
                scratch.clear();
                let step = src[1].ts - src[0].ts;
                for (i, p) in src.iter().enumerate() {
                    if i != 0 && p.ts - src[i - 1].ts != step {
                        return u64::MAX;
                    }
                    scratch.push(p.bits);
                }
                variation(&scratch)
            });
            black_box((mask, &scratch));
        });
    }
    let counters: Vec<_> = (0..4096).map(|i| ((i % 197) as f64).to_bits()).collect();
    let row: Vec<_> = (0..4096).map(|i| (i as f64 + 0.5).cos() * 1e10).collect();
    let (mut slots, mut events) = (vec![steps::Slot::default(); 4096], Vec::with_capacity(4096));
    for n in [8, 16, 32, 64, 121, 150, 256, 512, 1950, 4096] {
        for changes in [false, true] {
            measure(
                if changes {
                    "events_changes"
                } else {
                    "events_resets"
                },
                n,
                &mut || {
                    events.clear();
                    steps::events(black_box(&counters[..n]), changes, &mut events);
                    black_box(&events);
                },
            );
        }
        measure("accumulate", n, &mut || {
            steps::accumulate(&mut slots[..n], black_box(&row[..n]));
            black_box(&slots);
        });
    }
    for width in 1..=4 {
        let offset = [5, 6, 4, 4][width - 1];
        let input: Vec<_> = (0..4096)
            .map(|i| {
                let sign = if i % 3 == 2 { -1. } else { 1. };
                match width {
                    1 => 65536. + 16. * (i % 193) as f64,
                    2 => sign * (65536. + 4096. * (i % 16) as f64),
                    3 => f64::from_bits(values[i]),
                    _ => sign * f64::from_bits(values[i]),
                }
                .to_bits()
            })
            .collect();
        let (base, mut bytes, mut output) = (input[0], Vec::new(), Vec::new());
        pack(&mut bytes, &input[1..], base, offset, width);
        for step in [8, 15, 32, 75] {
            let n = 1950 / step * step;
            let col = Packed {
                first: 2,
                step: 2,
                base,
                width,
                offset,
                data: &bytes[..(n - 1) * width],
            };
            for sum in [false, true] {
                measure(
                    &format!("bins_{}_{width}", if sum { "sum" } else { "max" }),
                    step,
                    &mut || {
                        let c = black_box(col);
                        if enabled() {
                            c.bins(
                                0..n,
                                step,
                                if sum { Stat::Sum } else { Stat::Max },
                                &mut output,
                            );
                        } else {
                            scratch.clear();
                            scratch.push(c.base);
                            c.append_values(&mut scratch);
                            output.clear();
                            for g in scratch.chunks_exact(step) {
                                output.push(if sum {
                                    sum_exact(g)
                                } else {
                                    extreme::<true>(g)
                                });
                            }
                        }
                        black_box(&output);
                    },
                );
            }
        }
        for n in [32, 64, 128, 150, 512, 1950, 4096] {
            let col = Packed {
                first: 2,
                step: 2,
                base,
                width,
                offset,
                data: &bytes[..(n - 1) * width],
            };
            assert!(
                input[..n]
                    .iter()
                    .enumerate()
                    .all(|(i, &v)| col.word(i) == v)
            );
            if n >= 128 {
                measure(&format!("packed_flags_{width}"), n, &mut || {
                    let c = black_box(col);
                    let flags = c.classify().unwrap_or_else(|| {
                        scratch.clear();
                        scratch.push(c.base);
                        c.append_values(&mut scratch);
                        let info = float_flags(&scratch).unwrap();
                        let limit = ((1u64 << 53) / n as u64) as f64;
                        let exact = info.vector_extrema
                            && scratch.iter().all(|&w| {
                                let x = f64::from_bits(w);
                                x.abs() <= limit && x.trunc() == x
                            });
                        (info, exact)
                    });
                    black_box(flags);
                });
            }
            for sum in [false, true] {
                measure(
                    &format!("packed_{}_{width}", if sum { "sum" } else { "max" }),
                    n,
                    &mut || {
                        let c = black_box(col);
                        let value = if enabled() {
                            let r = c.reduce(0..n);
                            if sum { r.sum } else { r.max }
                        } else {
                            scratch.clear();
                            scratch.push(c.base);
                            c.append_values(&mut scratch);
                            if sum {
                                sum_exact(&scratch)
                            } else {
                                extreme::<true>(&scratch)
                            }
                        };
                        black_box(value);
                    },
                );
            }
        }
    }
    kernel::set_enabled(true);
}

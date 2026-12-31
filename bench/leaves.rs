//! Paired in-process CPU-time trials, including the actual Rust wrapper and
//! its chunking, alignment and capacity handling.
use std::{hint::black_box, mem::MaybeUninit};
use zerometrics::{kernel, model::SampleRef};

fn cpu_ns() -> u64 {
    let mut now = MaybeUninit::uninit();
    // SAFETY: CLOCK_THREAD_CPUTIME_ID fills the provided timespec on success.
    unsafe {
        assert_eq!(
            libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, now.as_mut_ptr()),
            0
        );
        let t = now.assume_init();
        t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
    }
}

fn measure<T>(name: &str, n: usize, mut f: impl FnMut() -> T) {
    let mut times = [Vec::new(), Vec::new()];
    for iteration in 0..8 {
        for mode in [iteration % 2, 1 - iteration % 2] {
            kernel::set_enabled(mode != 0);
            let batch = 64.max(16384 / n);
            for _ in 0..batch {
                black_box(f());
            }
            let start = cpu_ns();
            let mut count = 0;
            loop {
                for _ in 0..batch {
                    black_box(f());
                }
                count += batch;
                let elapsed = cpu_ns() - start;
                if elapsed > 3_000_000 {
                    times[mode].push(elapsed as f64 / count as f64);
                    break;
                }
            }
        }
    }
    let median = |xs: &[f64]| {
        let mut t = xs.to_vec();
        t.sort_unstable_by(f64::total_cmp);
        (t[3] + t[4]) / 2.
    };
    let r = median(&times[0]);
    let z = median(&times[1]);
    println!(
        "{}",
        serde_json::json!({"kernel":name,"rows":n,"rust_ns":r,"enabled_ns":z,"speedup":r/z,"rust_trials":times[0],"enabled_trials":times[1]})
    );
}

fn main() {
    assert!(
        kernel::enabled(),
        "build with zerolang enabled on Linux aarch64 or x86_64"
    );
    #[cfg(target_arch = "aarch64")]
    if std::env::args().nth(1).as_deref() == Some("--runs") {
        zerometrics::storage::trials::run(|name, n, f| measure(name, n, f));
        return;
    }
    #[cfg(target_arch = "aarch64")]
    {
        let values: Vec<_> = (0..4096)
            .map(|i| ((i as f64 + 1.).sin() * 1000.).to_bits())
            .collect();
        let integers: Vec<_> = values
            .iter()
            .map(|&x| f64::from_bits(x).round().to_bits())
            .collect();
        for n in [
            4, 8, 12, 15, 16, 24, 30, 32, 48, 64, 96, 128, 150, 256, 512, 1024, 1950, 4096,
        ] {
            measure("maximum", n, || {
                kernel::extreme::<true>(black_box(&values[..n]))
            });
            measure("float_flags", n, || {
                kernel::float_flags(black_box(&values[..n]))
            });
            measure("minimum", n, || {
                kernel::extreme::<false>(black_box(&values[..n]))
            });
            measure("sum_exact", n, || {
                kernel::sum_exact(black_box(&integers[..n]))
            });
        }
    }
    #[cfg(target_arch = "aarch64")]
    for keys in [1, 1024, 32768] {
        let source: Vec<_> = (0..keys * 233).map(|i| (i * 17) as u8 & 127).collect();
        let copy = source.clone();
        for n in [
            64, 80, 96, 100, 106, 112, 114, 120, 124, 127, 128, 129, 144, 153, 160, 176, 191, 192,
        ] {
            let mut i = 0usize;
            measure(&format!("ascii_{keys}"), n, || {
                i = i.wrapping_add(1);
                let start = ((i * 12589) & (keys - 1)) * 233 + i % 3;
                kernel::ascii(black_box(&source[start..start + black_box(n)]))
            });
        }
        for n in [64, 85, 100, 106, 114, 121, 128, 138] {
            let mut i = 0usize;
            measure(&format!("key_equal_{keys}"), n, || {
                i = i.wrapping_add(1);
                let start = ((i * 12589) & (keys - 1)) * 233 + i % 3;
                let end = start + black_box(n);
                kernel::key_equal(black_box(&source[start..end]), black_box(&copy[start..end]))
            });
        }
    }
    let mut out = Vec::<[u64; 2]>::with_capacity(4096);
    #[cfg(target_arch = "aarch64")]
    for n in [
        4, 8, 12, 16, 20, 24, 30, 32, 64, 96, 128, 256, 257, 512, 513, 1024, 2048,
    ] {
        let a: Vec<_> = (0..n)
            .map(|i| kernel::Bucket {
                index: i as i64 - 50,
                count: (28 + i) as f64,
            })
            .collect();
        let b: Vec<_> = a
            .iter()
            .map(|&x| kernel::Bucket {
                index: x.index,
                count: x.count + 1.,
            })
            .collect();
        measure("bucket_check", n, || {
            kernel::bucket_bits_advance(black_box(&a), black_box(&b))
        });
    }
    #[cfg(target_arch = "aarch64")]
    for width in 1..=6 {
        let words: Vec<_> = (0..8192u64)
            .map(|i| i.wrapping_mul(0x9ada_91a7_9349_ad67))
            .collect();
        let mut packed = Vec::with_capacity(8192 * 6 + 16);
        let mut values = Vec::with_capacity(8192);
        let bytes: Vec<u8> = (0..4 * 8192 + 13).map(|i| (i * 251 + 17) as u8).collect();
        for n in [
            12, 16, 24, 30, 32, 48, 64, 96, 108, 127, 128, 129, 180, 256, 360, 512, 720, 1024,
            2048, 4096, 8192,
        ] {
            measure(&format!("pack_{width}"), n, || {
                packed.clear();
                kernel::pack(
                    &mut packed,
                    black_box(&words[..n]),
                    black_box(0x43b0_0000_0000_0000),
                    black_box(8 - width),
                    black_box(width),
                );
                black_box(packed.as_slice());
            });
            if width > 4 {
                continue;
            }
            let col = kernel::Packed {
                first: 1_795_000_000_000,
                step: 10_000,
                base: 0x43b0_0000_0000_0000,
                offset: 8 - width,
                width,
                data: &bytes[3..3 + n * width],
            };
            measure(&format!("unpack_{width}"), n, || {
                out.clear();
                black_box(col).append(&mut out);
                black_box(out.as_slice());
            });
            measure(&format!("unpack_values_{width}"), n, || {
                values.clear();
                black_box(col).append_values(&mut values);
                black_box(values.as_slice());
            });
        }
    }
    for n in [
        3, 6, 12, 18, 30, 64, 108, 127, 128, 129, 256, 360, 512, 720, 2048, 3072, 4096, 8192,
    ] {
        let t = 1_795_000_000_000;
        let input: Vec<_> = (0..n)
            .map(|i| SampleRef::float(t + i as i64 * 10000, (524288 + i * 13) as f64))
            .collect();
        let words: Vec<_> = input.iter().map(|p| p.bits).collect();
        let first = [t as u64, words[0]];
        let delta = [10000, words[1] - words[0]];
        let pairs: Vec<_> = input.iter().map(|p| [p.ts as u64, p.bits]).collect();
        measure("ordered", n, || kernel::ordered(black_box(&pairs)));
        measure("value_ordered", n, || {
            kernel::value_bits_ordered(black_box(&pairs))
        });
        measure("affine", n, || kernel::affine(black_box(&input)));
        measure("expand", n, || {
            out.clear();
            kernel::expand(&mut out, black_box(first), black_box(delta), black_box(n));
            black_box(out.as_slice());
        });
        measure("first_stale", n, || kernel::first_stale(black_box(&words)));
        measure("variation", n, || kernel::variation(black_box(&words)));
    }
    // 0.6.0 new zerolang leaf benchmarks
    let t0 = 1_700_000_000_000i64;
    let p24: Vec<Vec<kernel::promql::Point24>> = (0..4)
        .map(|k| {
            (0..1024)
                .map(|i| kernel::promql::Point24 {
                    ts: t0 + i * 15000,
                    val: ((i as f64 + k as f64 * 0.37) * 0.12345).sin() * 1000.0,
                    st: 0,
                })
                .collect()
        })
        .collect();
    let hprev: Vec<f64> = (0..1024).map(|i| i as f64).collect();
    let hcur: Vec<f64> = (0..1024).map(|i| i as f64 + 1.0).collect();
    let bcounts: Vec<u64> = (0..512).map(|i| (i * 17 + 3) as u64).collect();
    for n in [64, 256, 1024] {
        measure("kahan_sum4", n, || {
            kernel::promql::kahan_sum4(
                black_box(&p24[0][..n]),
                black_box(&p24[1][..n]),
                black_box(&p24[2][..n]),
                black_box(&p24[3][..n]),
            )
        });
        measure("linear_regression", n, || {
            kernel::promql::linear_regression(black_box(&p24[0][..n]), t0)
        });
        measure("hist_decreased", n, || {
            kernel::promql::hist_decreased(black_box(&hprev[..n]), black_box(&hcur[..n]))
        });
    }
    for n in [64, 256, 512] {
        measure("bucket_deltas", n, || {
            kernel::bucket_deltas(black_box(&bcounts[..n]))
        });
    }
    let xwords: Vec<u64> = (0..257u64)
        .map(|i| {
            if i % 7 == 0 {
                0x4059_0000_0000_0000
            } else {
                i.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x4059_0000_0000_0000
            }
        })
        .collect();
    let mut xenc = Vec::new();
    for pair in xwords.windows(2) {
        let x = pair[0] ^ pair[1];
        if x == 0 {
            xenc.push(0);
        } else {
            let st = (x.trailing_zeros() >> 3) as usize;
            let en = 8 - (x.leading_zeros() >> 3) as usize;
            xenc.push(((st << 4) | (en - st)) as u8);
            xenc.extend_from_slice(&x.to_le_bytes()[st..en]);
        }
    }
    let mut xdec = vec![0u64; 256];
    measure("xor_delta_decode", 256, || {
        kernel::codec::xor_delta_decode(black_box(&xenc), xwords[0], &mut xdec).unwrap()
    });
    let irr_ts: Vec<i64> = (0..257)
        .map(|i| 1_700_000_000_000 + i * 15000 + (i * 73) % 4000)
        .collect();
    let mut ts_out = Vec::with_capacity(2576);
    measure("ts_delta_encode", 256, || {
        ts_out.clear();
        kernel::codec::ts_delta_encode(black_box(&irr_ts), &mut ts_out);
        black_box(ts_out.len())
    });
}

//! Deterministic shrinking property tests (`zm_core::prop`) covering every
//! fixed `zm-storage` bug and formal invariants I3, I4, I5, I6, I8, I10, I12, I16.
use super::*;
type EmptySel<'a> = (&'a [Matcher], fn(usize, &str) -> bool);
use crate::{
    catalog::Matcher,
    config::{Config, Tier, WalMode},
    ingest::{histogram, otlp, remote},
    model::{DELTA, HISTOGRAM, MAX_SERIES_BYTES, NAME, SampleRef, SelectionLimit, SeriesId},
    storage::{
        codec::{
            self,
            miniblock::{
                MINI_MAGIC, MINI_MAGIC_V1, MINI_MAX_POINTS, MINI_MAX_SERIES, MiniCursor,
                MiniHeader, MiniPageBuilder, MiniPageView, encode_v1_page,
            },
        },
        exemplars::{EXEMPLARS_FILE, ExemplarStore},
        floats::Column,
        head::{Head, LatestSummary},
        journal::{Journal, SERIES, WAL},
        pool::Pool,
        segment::{self, Buffers, cache::Blocks},
        selection::accumulate_delta_series,
    },
    wire::{Count, Histogram, Span, ZeroCount},
};
use opentelemetry_proto::tonic::{
    common::v1::{AnyValue, ArrayValue, KeyValue, KeyValueList, any_value::Value},
    metrics::v1::{
        Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric::Data,
        number_data_point,
    },
};
use prost::Message;
use std::{
    fs::OpenOptions,
    io::{Seek, SeekFrom, Write},
    sync::Arc,
    time::Duration,
};
use zm_core::prop::{Rng, check, shrink_i64, shrink_u64, shrink_vec};

fn sample_hist_bytes(total: u64) -> Vec<u8> {
    let h = Histogram {
        count: Some(Count::Int(total)),
        sum: total as f64,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: Some(ZeroCount::Int(total)),
        ..Default::default()
    };
    let mut buf = Vec::new();
    h.encode(&mut buf).unwrap();
    buf
}

fn gen_sorted_points(r: &mut Rng, max_len: usize) -> Vec<(i64, u64)> {
    let len = 1 + r.next_usize(max_len.max(1));
    let mode = r.next_usize(4);
    let mut ts = match mode {
        0 => r.range_i64(-10_000, 10_000),
        1 => r.range_i64(i64::MIN / 4, i64::MAX / 4),
        _ => r.range_i64(0, 1_000_000),
    };
    let stride = match mode {
        0 => r.range_i64(1, 60_000),
        1 => 15_000,
        _ => 1_000,
    };
    let val_mode = r.next_usize(5);
    let base_f = r.range_i64(-10_000, 10_000) as f64 / 10.0;
    let step_f = r.range_i64(-100, 100) as f64 / 10.0;
    let mut out: Vec<(i64, u64)> = Vec::with_capacity(len);
    for i in 0..len {
        if i > 0 {
            let step = if mode <= 1 {
                stride
            } else {
                r.range_i64(1, 100_000)
            };
            ts = ts.saturating_add(step);
            if ts <= out[i - 1].0 {
                break;
            }
        }
        let bits = match val_mode {
            0 => base_f.to_bits(),
            1 => (base_f + step_f * i as f64).to_bits(),
            2 => (r.range_i64(-50_000, 50_000) as f64 / 100.0).to_bits(),
            3 => r.edge_f64().to_bits(),
            _ => {
                if r.bool() {
                    r.edge_f64().to_bits()
                } else {
                    (i as f64 * 0.25).to_bits()
                }
            }
        };
        out.push((ts, bits));
    }
    out
}

/// I3: Standard codec (SCALED_DOD / PACKED / AFFINE / XOR) and MiniBlock/MiniCursor
/// preserve exact timestamps and 0-ULP raw IEEE-754 bit patterns (including -0.0,
/// StaleNaN, non-canonical NaNs, ±Inf, subnormals) across arbitrary ranges and `last_only`.
#[test]
fn prop_i3_codec_and_miniblock_zero_ulp_roundtrip() {
    #[derive(Clone, Debug)]
    struct Case {
        series: Vec<Vec<(i64, u64)>>,
        lo: i64,
        hi: i64,
        last_only: bool,
    }
    check(
        "i3_codec_miniblock_0ulp",
        160,
        |r| {
            let n_series = 1 + r.next_usize(12);
            let mut series = Vec::with_capacity(n_series);
            let (mut min_t, mut max_t) = (i64::MAX, i64::MIN);
            for _ in 0..n_series {
                let max_pts = if r.bool() { MINI_MAX_POINTS } else { 80 };
                let pts = gen_sorted_points(r, max_pts);
                min_t = min_t.min(pts[0].0);
                max_t = max_t.max(pts.last().unwrap().0);
                series.push(pts);
            }
            let (lo, hi) = match r.next_usize(4) {
                0 => (i64::MIN, i64::MAX),
                1 => {
                    let a = r.range_i64(min_t, max_t);
                    let b = r.range_i64(min_t, max_t);
                    (a.min(b), a.max(b))
                }
                2 => (max_t.saturating_add(1), min_t.saturating_sub(1)),
                _ => {
                    let mid = min_t.saturating_add((max_t.saturating_sub(min_t)) / 2);
                    (mid, mid)
                }
            };
            Case {
                series,
                lo,
                hi,
                last_only: r.bool(),
            }
        },
        |c| {
            let mut out = Vec::new();
            for s in shrink_vec(&c.series, |pts| {
                shrink_vec(pts, |&(t, b)| {
                    shrink_i64(t).into_iter().map(|nt| (nt, b)).collect()
                })
            }) {
                if !s.is_empty()
                    && s.iter()
                        .all(|v| !v.is_empty() && v.windows(2).all(|w| w[0].0 < w[1].0))
                {
                    out.push(Case {
                        series: s,
                        ..c.clone()
                    });
                }
            }
            out
        },
        |c| -> Result<()> {
            let (mut buf, mut out_pairs, mut words) =
                (Vec::new(), Vec::<[u64; 2]>::new(), Vec::new());
            for pts in &c.series {
                buf.clear();
                let refs: Vec<SampleRef<'_>> = pts
                    .iter()
                    .map(|&(ts, bits)| SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    })
                    .collect();
                codec::encode(&refs, &mut buf, &mut words)?;
                let mut expected: Vec<[u64; 2]> = pts
                    .iter()
                    .filter(|&&(t, _)| t >= c.lo && t <= c.hi)
                    .map(|&(t, b)| [t as u64, b])
                    .collect();
                let exp_present = !expected.is_empty();
                if c.last_only && expected.len() > 1 {
                    let last = *expected.last().unwrap();
                    expected.clear();
                    expected.push(last);
                }
                ensure!(
                    codec::has_point_in(&buf, c.lo, c.hi)? == exp_present,
                    "has_point_in mismatch"
                );
                out_pairs.clear();
                codec::decode_selected(&buf, c.lo, c.hi, &mut out_pairs, c.last_only)?;
                ensure!(out_pairs == expected, "codec 0-ULP mismatch");
                if let Some(grid) = codec::regular_values(&buf, &mut words)? {
                    let mut col_words = Vec::new();
                    if let Some(p) = grid.packed {
                        col_words.push(p.base);
                        p.append_values(&mut col_words);
                    } else {
                        col_words.extend_from_slice(&words);
                    }
                    ensure!(col_words.len() == pts.len(), "regular_values len mismatch");
                    for (i, &(t, b)) in pts.iter().enumerate() {
                        ensure!(
                            grid.first + grid.stride * i as i64 == t && col_words[i] == b,
                            "regular_values bit mismatch at {i}"
                        );
                    }
                }
            }
            let mut mb = MiniPageBuilder::new();
            let mut eligible_rows = Vec::new();
            for (idx, pts) in c.series.iter().enumerate() {
                let refs: Vec<SampleRef<'_>> = pts
                    .iter()
                    .map(|&(ts, bits)| SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    })
                    .collect();
                if codec::miniblock::eligible(&refs) {
                    let sid = idx as SeriesId * 3 + 1;
                    if mb.can_fit(sid, &refs, usize::MAX) {
                        mb.push(sid, &refs);
                        eligible_rows.push((sid, pts));
                    }
                }
            }
            if !eligible_rows.is_empty() {
                let (mut raw, mut ids_out) = (Vec::new(), Vec::new());
                mb.finish(&mut raw, &mut ids_out)?;
                let hdr = MiniHeader::parse(&raw)?;
                let view = MiniPageView::from_header(&raw, hdr);
                ensure!(
                    view.series_count() == eligible_rows.len(),
                    "miniblock count mismatch"
                );
                let mut cur = MiniCursor::default();
                for (i, &(sid, pts)) in eligible_rows.iter().enumerate() {
                    ensure!(
                        view.id(i) == sid && view.find_id(sid) == Some(i),
                        "miniblock id mismatch"
                    );
                    let mut expected: Vec<[u64; 2]> = pts
                        .iter()
                        .filter(|&&(t, _)| t >= c.lo && t <= c.hi)
                        .map(|&(t, b)| [t as u64, b])
                        .collect();
                    ensure!(
                        view.has_point_in(i, c.lo, c.hi)? == !expected.is_empty(),
                        "mini has_point_in mismatch"
                    );
                    if c.last_only && expected.len() > 1 {
                        let last = *expected.last().unwrap();
                        expected.clear();
                        expected.push(last);
                    }
                    out_pairs.clear();
                    view.decode_series_cursor(
                        i,
                        Some(&mut cur),
                        c.lo,
                        c.hi,
                        &mut out_pairs,
                        c.last_only,
                    )?;
                    ensure!(out_pairs == expected, "miniblock 0-ULP mismatch");
                }
            }
            Ok(())
        },
    );
}

/// I4 + BUG-13: `ts == i64::MIN` never bypasses temporality checks (even across
/// checkpoint/restart/PagedLast eviction), and `validate_summary` matches the main
/// writer loop on delta sample-type mismatches and forward delta overlaps.
#[test]
fn prop_i4_bug13_min_ts_and_delta_validation() {
    #[derive(Clone, Debug)]
    struct Case {
        first_min: bool,
        first_delta: bool,
        first_hist: bool,
        second_delta: bool,
        second_hist: bool,
        second_ts: i64,
        overlap_start: bool,
        restart_between: bool,
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    check(
        "i4_bug13_min_ts_delta_validation",
        48,
        |r| Case {
            first_min: r.next_usize(3) != 0,
            first_delta: r.bool(),
            first_hist: r.bool(),
            second_delta: r.bool(),
            second_hist: r.bool(),
            second_ts: r.range_i64(10, 5_000),
            overlap_start: r.bool(),
            restart_between: r.bool(),
        },
        |c| {
            let mut out = Vec::new();
            for ts in shrink_i64(c.second_ts).into_iter().filter(|&t| t >= 10) {
                out.push(Case {
                    second_ts: ts,
                    ..c.clone()
                });
            }
            if c.restart_between {
                out.push(Case {
                    restart_between: false,
                    ..c.clone()
                });
            }
            if c.overlap_start {
                out.push(Case {
                    overlap_start: false,
                    ..c.clone()
                });
            }
            if c.first_hist {
                out.push(Case {
                    first_hist: false,
                    ..c.clone()
                });
            }
            if c.second_hist {
                out.push(Case {
                    second_hist: false,
                    ..c.clone()
                });
            }
            if c.first_min {
                out.push(Case {
                    first_min: false,
                    ..c.clone()
                });
            }
            out
        },
        |c| -> Result<()> {
            rt.block_on(async {
                let dir = tempfile::tempdir()?;
                let cfg = Config {
                    data_dir: dir.path().into(),
                    expected_series: 16,
                    ..Default::default()
                };
                let db = Database::open(cfg.clone())?;
                let push_one = |b: &mut Batch,
                                ts: i64,
                                is_delta: bool,
                                is_hist: bool,
                                start_ns: u64|
                 -> Result<()> {
                    let k = b.key(&mut [(NAME, "m_i4")]).unwrap();
                    let flags =
                        (if is_delta { DELTA } else { 0 }) | (if is_hist { HISTOGRAM } else { 0 });
                    if is_hist {
                        let detail = sample_hist_bytes(5);
                        b.push_timed(k, ts, 5.0, start_ns, 0, flags, &detail)?;
                    } else {
                        b.push_timed(k, ts, 5.0, start_ns, 0, flags, &[])?;
                    }
                    Ok(())
                };
                let ts1 = if c.first_min { i64::MIN } else { 0 };
                let mut b1 = Batch::default();
                push_one(&mut b1, ts1, c.first_delta, c.first_hist, 0)?;
                let out1 = db.write_at(b1, ts1).await?;
                ensure!(
                    out1.inserted == 1 && out1.rejected == 0,
                    "first sample must insert for {c:?}, got {out1:?}"
                );
                let db = if c.restart_between {
                    db.checkpoint().await?;
                    drop(db);
                    Database::open(cfg)?
                } else {
                    db
                };
                let (test_overlap, start2) =
                    if !c.first_min && c.first_delta && c.second_delta && c.overlap_start {
                        let mut mid = Batch::default();
                        push_one(&mut mid, 1_000, true, c.first_hist, 500_000_000)?;
                        db.write_at(mid, 10_000).await?;
                        (true, 999_000_000u64)
                    } else {
                        let s2 = if c.second_delta {
                            (c.second_ts.max(1) as u64) * 1_000_000 - 1_000_000
                        } else {
                            0
                        };
                        (false, s2)
                    };
                let ts2 = if test_overlap { 2_000 } else { c.second_ts };
                let mut b2 = Batch::default();
                push_one(&mut b2, ts2, c.second_delta, c.second_hist, start2)?;
                let out = db.write_at(b2, 20_000).await?;
                let must_reject = (c.first_delta != c.second_delta)
                    || (c.first_delta && c.first_hist != c.second_hist)
                    || test_overlap;
                if must_reject {
                    ensure!(
                        out.rejected == 1 && out.inserted == 0,
                        "expected invalid transition to reject for {c:?}, got {out:?}"
                    );
                } else {
                    ensure!(
                        out.inserted == 1 && out.rejected == 0,
                        "expected valid write to insert for {c:?}, got {out:?}"
                    );
                }
                // BUG-13b: validate_summary must atomically reject intra-batch delta overlap
                // on BOTH brand-new AND already-existing series so zero summary points leak.
                let mut sum_new = Batch::default();
                let k = sum_new.key(&mut [(NAME, "m_i4_sum")]).unwrap();
                sum_new.push_timed(k, 10_000, 1.0, 9_000_000_000, 0, DELTA, &[])?;
                sum_new.push_timed(k, 11_000, 2.0, 9_500_000_000, 0, DELTA, &[])?;
                sum_new.summaries.push(0..2);
                let out_s = db.write_at(sum_new, 20_000).await?;
                ensure!(
                    out_s.inserted == 0 && out_s.rejected == 1,
                    "BUG-13b (new): summary with overlapping deltas must reject atomically, got {out_s:?}"
                );
                let mut seed_ex = Batch::default();
                let kx = seed_ex.key(&mut [(NAME, "m_i4_sum_ex")]).unwrap();
                seed_ex.push_timed(kx, 5_000, 1.0, 4_000_000_000, 0, DELTA, &[])?;
                ensure!(db.write_at(seed_ex, 20_000).await?.inserted == 1, "seed_ex");
                let mut sum_ex = Batch::default();
                let kx2 = sum_ex.key(&mut [(NAME, "m_i4_sum_ex")]).unwrap();
                sum_ex.push_timed(kx2, 10_000, 1.0, 9_000_000_000, 0, DELTA, &[])?;
                sum_ex.push_timed(kx2, 11_000, 2.0, 9_500_000_000, 0, DELTA, &[])?;
                sum_ex.summaries.push(0..2);
                let out_ex = db.write_at(sum_ex, 20_000).await?;
                ensure!(
                    out_ex.inserted == 0 && out_ex.rejected == 1,
                    "BUG-13b (existing): summary with overlapping deltas must reject atomically, got {out_ex:?}"
                );
                Ok(())
            })
        },
    );
}

/// I5 + BUG-01: `Core::defs_sync_state` epoch-guards `defs_durable` across
/// `series.log` compaction, and `WalMode::Async` `Writer::sync()` guarantees
/// all committed series survive immediate reopen.
#[test]
fn prop_i5_bug01_async_wal_defs_durable_and_compaction_epoch() {
    #[derive(Clone, Debug)]
    enum Op {
        Enqueue(u64),
        Complete { epoch: u64, bytes: u64 },
        Compact { new_epoch: u64, durable: u64 },
    }
    let dir = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let db_check = rt.block_on(async {
        Database::open(Config {
            data_dir: dir.path().into(),
            wal: WalMode::Async,
            flush_interval: Duration::from_secs(3600),
            expected_series: 64,
            ..Default::default()
        })
        .unwrap()
    });
    let core = db_check.inner.core.clone();
    check(
        "i5_bug01_defs_epoch_core",
        256,
        |r| {
            let mut ops = Vec::new();
            let (mut epoch, mut len) = (0u64, 0u64);
            for _ in 0..1 + r.next_usize(24) {
                match r.next_usize(5) {
                    0..=1 => {
                        len += r.range_u64(16, 4096);
                        ops.push(Op::Enqueue(len));
                    }
                    2..=3 => {
                        let e = if epoch > 0 && r.bool() {
                            epoch - 1
                        } else {
                            epoch
                        };
                        ops.push(Op::Complete {
                            epoch: e,
                            bytes: r.range_u64(0, len + 4096),
                        });
                    }
                    _ => {
                        epoch += 1;
                        len = r.range_u64(0, 512);
                        ops.push(Op::Compact {
                            new_epoch: epoch,
                            durable: len,
                        });
                    }
                }
            }
            ops
        },
        |ops| shrink_vec(ops, |_| vec![]),
        |ops| -> Result<()> {
            core.reset_defs_durable(0, 0);
            let (mut cur_epoch, mut cur_len, mut exp_durable) = (0u64, 0u64, 0u64);
            for op in ops {
                match *op {
                    Op::Enqueue(l) => cur_len = l,
                    Op::Complete { epoch, bytes } => {
                        core.record_defs_durable(epoch, bytes);
                        if epoch == cur_epoch {
                            exp_durable = exp_durable.max(bytes);
                        }
                    }
                    Op::Compact { new_epoch, durable } => {
                        core.reset_defs_durable(new_epoch, durable);
                        (cur_epoch, cur_len, exp_durable) = (new_epoch, durable, durable);
                    }
                }
                ensure!(
                    core.is_defs_durable(cur_epoch, cur_len) == (exp_durable >= cur_len),
                    "Core::is_defs_durable diverged from epoch model"
                );
            }
            Ok(())
        },
    );
    drop(core);
    drop(db_check);

    rt.block_on(async {
        let dir2 = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir2.path().into(),
            wal: WalMode::Async,
            flush_interval: Duration::from_secs(3600),
            expected_series: 64,
            ..Default::default()
        };
        let db = Database::open(cfg.clone()).unwrap();
        for round in 0..4usize {
            let mut b = Batch::default();
            for i in 0..16usize {
                let tag = format!("s-{round}-{i}");
                let k = b.key(&mut [(NAME, "async_dur"), ("tag", &tag)]).unwrap();
                b.push(
                    k,
                    SampleRef::float(1_000 + (round * 100 + i) as i64, i as f64),
                )
                .unwrap();
            }
            db.write_at(b, 5_000 + round as i64).await.unwrap();
            if round == 1 {
                db.checkpoint().await.unwrap();
            }
        }
        drop(db);
        let reopened = Database::open(cfg).unwrap();
        assert_eq!(reopened.snapshot().series_count(), 64);

        // BUG-01a: when periodic Flush is enqueued (defs_enqueued == defs.length) but has NOT
        // completed yet (defs_durable < defs.length), Writer::sync() must STILL sync defs!
        let dir3 = tempfile::tempdir().unwrap();
        let cfg3 = Config {
            data_dir: dir3.path().into(),
            wal: WalMode::Async,
            flush_interval: Duration::from_millis(1),
            expected_series: 16,
            ..Default::default()
        };
        let loaded = Database::load(cfg3, None).unwrap();
        let (seal_tx, _seal_rx) = crossbeam_channel::bounded(1);
        let (flush_tx, flush_rx) = crossbeam_channel::bounded(1);
        let core3 = loaded.core.clone();
        let mut writer = super::super::writer::Writer::new(
            loaded.core,
            loaded.wal,
            loaded.defs,
            loaded.active,
            loaded.last,
            super::super::writer::NotifySender::new(seal_tx),
            None,
            Some(super::super::writer::NotifySender::new(flush_tx)),
        );
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "async_bug01a")]).unwrap();
        b.push(k, SampleRef::float(1_000, 1.0)).unwrap();
        let mut ws = [super::super::writer::Write {
            batch: b,
            cost: 64,
            received: 1_000,
            reply: (),
            outcome: Default::default(),
        }];
        writer.commit::<false>(&mut ws, &mut Vec::new()).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        // Enqueue periodic Flush without draining flush_rx -> defs_enqueued bumped, NOT durable yet!
        let (_cmd_tx, cmd_rx) = crossbeam_channel::bounded(1);
        let mut pend = None;
        let _ = writer.step(&cmd_rx, &mut pend).unwrap();
        let _held_flush = flush_rx
            .try_recv()
            .expect("periodic flush must be enqueued");
        assert_eq!(
            core3
                .stats
                .defs_durable
                .load(std::sync::atomic::Ordering::Acquire),
            0
        );
        // Now Writer::sync() MUST sync defs even though defs_enqueued == defs.length!
        writer.sync().unwrap();
        assert!(
            core3
                .stats
                .defs_durable
                .load(std::sync::atomic::Ordering::Acquire)
                > 0,
            "BUG-01a: Writer::sync() skipped syncing defs when periodic flush was still in flight!"
        );
    });
}

/// I5 + BUG-12: Active journal recovery cleanly truncates extended-`i_size` torn
/// tails (zero tail, partial frame header + zeros, final frame CRC mismatch) in both
/// `recover_bound` and `recover_bound_batched`, while rejecting mid-file corruptions.
#[test]
fn prop_i5_bug12_journal_active_torn_tail_recovery() {
    #[derive(Clone, Debug)]
    enum TailKind {
        ZeroBytes(usize),
        PartialHeader { bytes: usize, extra_zeros: usize },
        FinalFrameBadCrc { extra_zeros: usize },
    }
    #[derive(Clone, Debug)]
    struct Case {
        frames: Vec<Vec<u8>>,
        tail: TailKind,
        series_domain: bool,
    }
    check(
        "i5_bug12_journal_torn_tail",
        96,
        |r| {
            let n = 1 + r.next_usize(6);
            let frames = (0..n)
                .map(|_| {
                    (0..1 + r.next_usize(128))
                        .map(|_| (r.next_u32() & 0xff) as u8)
                        .collect()
                })
                .collect();
            let tail = match r.next_usize(3) {
                0 => TailKind::ZeroBytes(1 + r.next_usize(4096)),
                1 => TailKind::PartialHeader {
                    bytes: 1 + r.next_usize(15),
                    extra_zeros: r.next_usize(1024),
                },
                _ => TailKind::FinalFrameBadCrc {
                    extra_zeros: r.next_usize(512),
                },
            };
            Case {
                frames,
                tail,
                series_domain: r.bool(),
            }
        },
        |c| {
            shrink_vec(&c.frames, |_| vec![])
                .into_iter()
                .filter(|f| !f.is_empty())
                .map(|frames| Case {
                    frames,
                    ..c.clone()
                })
                .collect()
        },
        |c| -> Result<()> {
            let magic = if c.series_domain { SERIES } else { WAL };
            let dir = tempfile::tempdir()?;
            for batched in [false, true] {
                let name = if batched {
                    "j_batch.log"
                } else {
                    "j_single.log"
                };
                let path = dir.path().join(name);
                let mut j = Journal::new(dir.path(), name, magic)?;
                for f in &c.frames {
                    j.append(f)?;
                }
                let good_len = j.length;
                match c.tail {
                    TailKind::ZeroBytes(z) => {
                        let mut f = OpenOptions::new().write(true).open(&path)?;
                        f.seek(SeekFrom::End(0))?;
                        f.write_all(&vec![0u8; z])?;
                    }
                    TailKind::PartialHeader { bytes, extra_zeros } => {
                        let mut hdr = Vec::with_capacity(20);
                        hdr.extend_from_slice(&magic);
                        hdr.extend_from_slice(&123u32.to_le_bytes());
                        hdr.extend_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
                        hdr.extend_from_slice(&0u64.to_le_bytes());
                        let mut f = OpenOptions::new().write(true).open(&path)?;
                        f.seek(SeekFrom::End(0))?;
                        f.write_all(&hdr[..bytes])?;
                        f.write_all(&vec![0u8; extra_zeros])?;
                    }
                    TailKind::FinalFrameBadCrc { extra_zeros } => {
                        j.append(b"torn-last-frame-payload")?;
                        let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
                        f.seek(SeekFrom::Start(good_len + 20))?;
                        f.write_all(b"XXXX")?;
                        if extra_zeros > 0 {
                            f.seek(SeekFrom::End(0))?;
                            f.write_all(&vec![0u8; extra_zeros])?;
                        }
                    }
                }
                drop(j);
                let mut got = Vec::new();
                let recovered = if batched {
                    Journal::recover_bound_batched(&path, magic, None, true, 64 * 1024, |fs| {
                        got.extend(fs.into_iter().map(|rf| rf.data));
                        Ok(())
                    })?
                } else {
                    Journal::recover_bound(&path, magic, None, true, |data| {
                        got.push(data.to_vec());
                        Ok(())
                    })?
                };
                ensure!(
                    got == c.frames,
                    "recovered frames mismatch (batched={batched})"
                );
                ensure!(
                    recovered.length == good_len,
                    "torn tail not truncated cleanly"
                );
                ensure!(
                    std::fs::metadata(&path)?.len() == good_len,
                    "file len mismatch after truncate"
                );

                if c.frames.len() >= 2 && !batched {
                    let mid_name = "j_mid.log";
                    let mid_path = dir.path().join(mid_name);
                    let mut jm = Journal::new(dir.path(), mid_name, magic)?;
                    for f in &c.frames {
                        jm.append(f)?;
                    }
                    drop(jm);
                    let mut f = OpenOptions::new().read(true).write(true).open(&mid_path)?;
                    f.seek(SeekFrom::Start(20))?;
                    let mut b = [0u8; 1];
                    std::io::Read::read_exact(&mut f, &mut b)?;
                    f.seek(SeekFrom::Start(20))?;
                    f.write_all(&[b[0] ^ 0xff])?;
                    ensure!(
                        Journal::recover_bound(&mid_path, magic, None, true, |_| Ok(())).is_err(),
                        "mid-file corruption must never be silently truncated"
                    );
                }
            }
            Ok(())
        },
    );
}

/// I6 + I10: `segment::seal` & `segment::merge` preserve exact point multiset,
/// sorted timestamps, `retain_from` filtering, and valid ZMSEG007 index bounds across
/// arbitrary overlapping segments, zstd on/off, and parallel wide merges/scans.
#[test]
fn prop_i6_i10_segment_seal_merge_multiset_and_parallel_equivalence() {
    type SegRows = Vec<(u32, Vec<(i64, u64)>)>;
    #[derive(Clone, Debug)]
    struct Case {
        segs: Vec<SegRows>,
        retain_from: i64,
        lo: i64,
        hi: i64,
        zstd: bool,
    }
    check(
        "i6_i10_seal_merge_multiset",
        48,
        |r| {
            let n_segs = 1 + r.next_usize(3);
            let n_series = 1 + r.next_usize(12);
            let mut segs = Vec::with_capacity(n_segs);
            let mut used_ts = std::collections::HashSet::<(u32, i64)>::new();
            let (mut min_t, mut max_t) = (i64::MAX, i64::MIN);
            for seg_idx in 0..n_segs {
                let mut rows = Vec::new();
                for sid in 0..n_series as u32 {
                    if r.next_usize(3) == 0 && !(seg_idx == 0 && sid == 0) {
                        continue;
                    }
                    let mut t = r.range_i64(0, 5_000) + seg_idx as i64 * 1_000;
                    let cnt = 1 + r.next_usize(12);
                    let mut pts = Vec::with_capacity(cnt);
                    for _ in 0..cnt {
                        while !used_ts.insert((sid, t)) {
                            t += 1;
                        }
                        pts.push((t, r.edge_f64().to_bits()));
                        min_t = min_t.min(t);
                        max_t = max_t.max(t);
                        t += r.range_i64(1, 500);
                    }
                    rows.push((sid, pts));
                }
                if !rows.is_empty() {
                    segs.push(rows);
                }
            }
            let retain_from = if min_t < max_t && r.bool() {
                r.range_i64(min_t, max_t)
            } else {
                i64::MIN
            };
            let (a, b) = (
                r.range_i64(min_t - 10, max_t + 10),
                r.range_i64(min_t - 10, max_t + 10),
            );
            Case {
                segs,
                retain_from,
                lo: a.min(b),
                hi: a.max(b),
                zstd: r.bool(),
            }
        },
        |c| {
            let mut out = Vec::new();
            if c.zstd {
                out.push(Case {
                    zstd: false,
                    ..c.clone()
                });
            }
            if c.retain_from != i64::MIN {
                out.push(Case {
                    retain_from: i64::MIN,
                    ..c.clone()
                });
            }
            if c.segs.len() > 1 {
                for i in 0..c.segs.len() {
                    let mut segs = c.segs.clone();
                    segs.remove(i);
                    out.push(Case { segs, ..c.clone() });
                }
            }
            for (si, seg) in c.segs.iter().enumerate() {
                if seg.len() > 1 {
                    let mut segs = c.segs.clone();
                    segs[si].pop();
                    out.push(Case { segs, ..c.clone() });
                }
            }
            out
        },
        |c| -> Result<()> {
            let dir = tempfile::tempdir()?;
            let mut built = Vec::new();
            let mut expected: std::collections::BTreeMap<u32, Vec<(i64, u64)>> = Default::default();
            for (si, seg_rows) in c.segs.iter().enumerate() {
                let mut head = Head::new();
                for (sid, pts) in seg_rows {
                    for &(ts, bits) in pts {
                        head.append(
                            *sid,
                            SampleRef {
                                ts,
                                bits,
                                detail: &[],
                            },
                            false,
                        );
                        if ts >= c.retain_from {
                            expected.entry(*sid).or_default().push((ts, bits));
                        }
                    }
                }
                let mut latest = LatestSummary::default();
                let seg = segment::seal(
                    dir.path(),
                    format!("s{si}.zms"),
                    &head,
                    false,
                    &mut latest,
                    None,
                    0,
                    c.zstd,
                )?;
                built.push(seg);
            }
            let merged = segment::merge(
                dir.path(),
                "merged.zms".into(),
                &built,
                1,
                c.retain_from,
                None,
                0,
                c.zstd,
            )?;
            let ids: Vec<u32> = expected.keys().copied().collect();
            let mut got = vec![Vec::new(); ids.len()];
            merged.collect(&ids, c.lo, c.hi, &mut got, &mut Buffers::default())?;
            for (sid, row) in ids.iter().zip(&got) {
                let mut exp: Vec<(i64, u64)> = expected[sid]
                    .iter()
                    .copied()
                    .filter(|&(t, _)| t >= c.lo && t <= c.hi)
                    .collect();
                exp.sort_unstable();
                let got_pairs: Vec<(i64, u64)> = row.iter().map(|p| (p.ts, p.bits)).collect();
                ensure!(
                    got_pairs.windows(2).all(|w| w[0].0 <= w[1].0),
                    "unsorted timestamps"
                );
                let mut g_sorted = got_pairs;
                g_sorted.sort_unstable();
                ensure!(g_sorted == exp, "series {sid} multiset mismatch");
            }
            Ok(())
        },
    );

    // Parallel Rayon seal + parallel select_rows (> 4,096 series) bit-exact check.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            data_dir: dir.path().into(),
            expected_series: 5_000,
            ..Default::default()
        })
        .unwrap();
        let n = 4_500usize;
        let mut b = Batch::default();
        for i in 0..n {
            let tag = format!("k{i:05}");
            let k = b.key(&mut [(NAME, "par_metric"), ("id", &tag)]).unwrap();
            b.push(k, SampleRef::float(1_000, (i as f64) * 1.5))
                .unwrap();
            b.push(k, SampleRef::float(2_000, (i as f64) * 2.5))
                .unwrap();
        }
        db.write_at(b, 2_000).await.unwrap();
        db.checkpoint().await.unwrap();
        let snap = db.snapshot();
        let ids: Vec<SeriesId> = (0..n as SeriesId).collect();
        let rows = snap
            .query_rows(&ids, 0, 5_000, usize::MAX, || Ok(()))
            .unwrap();
        assert_eq!(rows.len(), n);
        for (i, row) in rows.iter().enumerate() {
            let selection::Selected::Plain(pts) = row else {
                panic!("expected plain")
            };
            assert_eq!(pts.len(), 2);
            assert_eq!(pts[0], [1_000, ((i as f64) * 1.5).to_bits()]);
            assert_eq!(pts[1], [2_000, ((i as f64) * 2.5).to_bits()]);
        }
    });
}

/// I8: `Blocks` cache obeys shard byte budgets and returns bit-exact columns across
/// concurrent threads for both MiniBlock and Standard pages.
#[test]
fn prop_i8_blocks_cache_budget_and_concurrent_decode() {
    let dir = tempfile::tempdir().unwrap();
    let mut head = Head::new();
    let n_series = 600u32;
    for sid in 0..n_series {
        let pts = if sid % 2 == 0 { 4 } else { 20 };
        for k in 0..pts {
            head.append(
                sid,
                SampleRef::float(1_000 + k as i64 * 1_000, (sid as f64) + k as f64 * 0.125),
                false,
            );
        }
    }
    let mut latest = LatestSummary::default();
    let seg = segment::seal(
        dir.path(),
        "i8.zms".into(),
        &head,
        false,
        &mut latest,
        None,
        0,
        false,
    )
    .unwrap();
    let blocks = Arc::new(Blocks::new(1));
    let stats = Arc::new(Stats::default());
    let ids: Vec<u32> = (0..n_series).collect();
    let mut ref_rows = vec![Vec::new(); n_series as usize];
    seg.collect(
        &ids,
        i64::MIN,
        i64::MAX,
        &mut ref_rows,
        &mut Buffers::default(),
    )
    .unwrap();
    let ref_rows = Arc::new(ref_rows);
    let mut threads = Vec::new();
    for t in 0..4usize {
        let (seg, blocks, stats, ref_rows) =
            (seg.clone(), blocks.clone(), stats.clone(), ref_rows.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = Rng::new(Rng::seed_for("i8_blocks") ^ (t as u64 + 1));
            let mut buf = Buffers::default();
            let mut scratch = Vec::new();
            for _ in 0..16 {
                let mut qids: Vec<u32> = (0..64)
                    .map(|_| rng.next_usize(n_series as usize) as u32)
                    .collect();
                qids.sort_unstable();
                qids.dedup();
                let mut cols: Vec<Vec<(i64, u64)>> = vec![Vec::new(); qids.len()];
                blocks
                    .visit(
                        &seg,
                        &qids,
                        i64::MIN..=i64::MAX,
                        &mut buf,
                        &stats,
                        &|| Ok(()),
                        |k, col| {
                            let bits = col.bits_all(&mut scratch);
                            for (idx, &b) in bits.iter().enumerate() {
                                cols[k].push((col.time_at(idx), b));
                            }
                            Ok(())
                        },
                    )
                    .unwrap();
                for (k, &sid) in qids.iter().enumerate() {
                    let exp: Vec<(i64, u64)> = ref_rows[sid as usize]
                        .iter()
                        .map(|p| (p.ts, p.bits))
                        .collect();
                    assert_eq!(cols[k], exp, "thread {t} series {sid} mismatch");
                }
                assert!(blocks.bytes() <= 1024 * 1024, "cache exceeded 1 MiB budget");
            }
        }));
    }
    for h in threads {
        h.join().unwrap();
    }
}

/// I12 + BUG-14 + BUG-15 + BUG-29:
/// - `try_series_matching_json` returns typed `SelectionLimit::Series` (HTTP 422).
/// - `try_fast_label_names_matching_json` / `try_fast_label_values_matching_json` bail out
///   when rollups exist (even on empty selectors); inverted ranges `hi < lo` return `[]`
///   with zero `derived_names()` leak.
/// - `accumulate_delta_series` never leaks an expired `boundary` anchor when
///   `lo <= boundary.part.max` and always keeps sorted order.
#[test]
fn prop_i12_bug14_bug15_bug29_labels_selection_and_boundary() {
    #[derive(Clone, Debug)]
    struct DeltaCase {
        prefix: Vec<(i64, f64)>,
        boundary: Option<(i64, f64)>,
        selected: Vec<(i64, f64)>,
    }
    check(
        "bug29_accumulate_delta_boundary",
        192,
        |r| {
            let lo = r.range_i64(100, 500);
            let mut ts = 10i64;
            let mut prefix = Vec::new();
            for _ in 0..r.next_usize(4) {
                ts += r.range_i64(1, 20);
                if ts < lo {
                    prefix.push((ts, r.range_u64(1, 50) as f64));
                }
            }
            let boundary = Some((
                if r.bool() {
                    r.range_i64(lo, lo + 200)
                } else {
                    r.range_i64(1, lo - 1)
                },
                r.range_u64(1, 100) as f64,
            ));
            let mut selected = Vec::new();
            let mut st = lo;
            for _ in 0..1 + r.next_usize(6) {
                st += r.range_i64(1, 80);
                if boundary.is_none_or(|(bt, _)| bt != st) {
                    selected.push((st, r.range_u64(1, 50) as f64));
                }
            }
            DeltaCase {
                prefix,
                boundary,
                selected,
            }
        },
        |c| {
            let mut out = Vec::new();
            if c.boundary.is_some() {
                out.push(DeltaCase {
                    boundary: None,
                    ..c.clone()
                });
            }
            for prefix in shrink_vec(&c.prefix, |_| vec![]) {
                out.push(DeltaCase {
                    prefix,
                    ..c.clone()
                });
            }
            for selected in shrink_vec(&c.selected, |_| vec![]) {
                if !selected.is_empty() {
                    out.push(DeltaCase {
                        selected,
                        ..c.clone()
                    });
                }
            }
            out
        },
        |c| -> Result<()> {
            let mut all_raw: Vec<(i64, f64, u8)> = Vec::new();
            for &(t, v) in &c.prefix {
                all_raw.push((t, v, 0));
            }
            if let Some((bt, bv)) = c.boundary {
                all_raw.push((bt, bv, 1));
            }
            for &(t, v) in &c.selected {
                all_raw.push((t, v, 2));
            }
            all_raw.sort_by_key(|&(t, _, tag)| (t, tag));
            let mut prev_t = 0i64;
            let (mut pref_pts, mut bnd_pt, mut sel_pts) = (Vec::new(), None, Vec::new());
            let (mut ref_all, mut ref_tags) = (Vec::new(), Vec::new());
            for (t, v, tag) in all_raw {
                let mut b = Batch::default();
                let k = b.key(&mut [(NAME, "d")]).unwrap();
                b.push_timed(k, t, v, (prev_t.max(0) as u64) * 1_000_000, 0, DELTA, &[])
                    .unwrap();
                let pt = b.sample(&b.points[0]).to_owned();
                prev_t = t;
                ref_all.push(pt.clone());
                ref_tags.push(tag);
                match tag {
                    0 => pref_pts.push(pt),
                    1 => bnd_pt = Some(pt),
                    _ => sel_pts.push(pt),
                }
            }
            crate::delta::accumulate(&mut ref_all)?;
            let expected_sel: Vec<(i64, u64)> = ref_all
                .iter()
                .zip(&ref_tags)
                .filter_map(|(p, &tag)| (tag == 2).then_some((p.ts, p.bits)))
                .collect();
            accumulate_delta_series(&mut pref_pts, bnd_pt, &mut sel_pts)?;
            let got_sel: Vec<(i64, u64)> = sel_pts.iter().map(|p| (p.ts, p.bits)).collect();
            ensure!(
                got_sel == expected_sel,
                "boundary leaked or misordered: got {got_sel:?} vs {expected_sel:?}"
            );
            ensure!(
                got_sel.windows(2).all(|w| w[0].0 < w[1].0),
                "output timestamps unsorted"
            );
            Ok(())
        },
    );

    // BUG-15 with materialized rollup window via Replica (deterministic, zero sleeps).
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 64,
        ..Default::default()
    };
    cfg.tiers.push(Tier {
        name: "1m".into(),
        interval: Duration::from_secs(60),
        retention: Duration::from_secs(600),
        rules: vec![],
        storage: Default::default(),
    });
    let shared = replica::Shared::new(
        1,
        object::Pool::new(&cfg.platform, "prop", dir.path()),
        Arc::new(replica::NoopWindows),
    );
    let mut rep = replica::Replica::open(cfg, &shared, dir.path(), true).unwrap();
    let mut b = Batch::default();
    for i in 0..25usize {
        let tag = format!("v{i}");
        let k = b.key(&mut [(NAME, "req_total"), ("host", &tag)]).unwrap();
        b.push(k, SampleRef::float(59_000, i as f64)).unwrap();
    }
    rep.commit(b, 59_000).unwrap();
    rep.maintenance(65_000, i64::MAX).unwrap();
    let snap = rep.snapshot(65_000);
    assert!(snap.has_rollups());
    assert!(
        snap.try_fast_label_names_json(0, 120_000, 0)
            .unwrap()
            .is_none()
    );
    assert!(
        snap.try_fast_label_values_json(NAME, 0, 120_000, 0)
            .unwrap()
            .is_none()
    );

    check(
        "bug15_inverted_range",
        64,
        |r| {
            let a = r.range_i64(1, 200_000);
            let b = r.range_i64(0, a - 1);
            (a, b)
        },
        |&(lo, hi)| vec![(lo.min(hi + 1), hi)],
        |&(lo, hi)| -> Result<()> {
            let empty: &[EmptySel<'_>] = &[];
            for body in [
                snap.label_values_json(NAME, None, lo, hi, 0, &[], || Ok(()))?,
                snap.label_values_matching_json(NAME, empty, lo, hi, 0, &[], || Ok(()))?,
                snap.label_names_matching_json(empty, lo, hi, 0, &[], || Ok(()))?,
            ] {
                let v: serde_json::Value = serde_json::from_slice(&body)?;
                ensure!(
                    v["data"].as_array().unwrap().is_empty(),
                    "inverted range [{lo},{hi}] leaked: {v}"
                );
            }
            Ok(())
        },
    );

    // BUG-14: try_series_matching_json returns typed SelectionLimit::Series.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir2 = tempfile::tempdir().unwrap();
        let db2 = Database::open(Config { data_dir: dir2.path().into(), ..Default::default() }).unwrap();
        let mut b2 = Batch::default();
        for i in 0..20usize {
            let tag = format!("h{i}");
            let k = b2.key(&mut [(NAME, "up"), ("host", &tag)]).unwrap();
            b2.push(k, SampleRef::float(1_000, 1.0)).unwrap();
        }
        db2.write_at(b2, 1_000).await.unwrap();
        let snap2 = db2.snapshot();
        let empty: &[EmptySel<'_>] = &[];
        check(
            "bug14_series_limit_typed",
            19,
            |r| 1 + r.next_usize(19),
            |&lim| shrink_u64(lim as u64).into_iter().filter(|&x| x >= 1).map(|x| x as usize).collect(),
            |&lim| -> Result<()> {
                let err = snap2
                    .try_series_matching_json(empty, 0, 5_000, 1, lim, || Ok(()))
                    .unwrap_err();
                ensure!(
                    matches!(err.downcast_ref::<SelectionLimit>(), Some(SelectionLimit::Series(n)) if *n == lim),
                    "expected SelectionLimit::Series({lim}), got {err:?}"
                );
                Ok(())
            },
        );
    });
}

/// I16 + BUG-04: Deeply nested OTLP attributes serialize in O(n) bounded memory
/// with no 2^depth escaping explosion or double-escaping, rejecting depth > 32
/// or size > MAX_SERIES_BYTES cleanly.
#[test]
fn prop_bug04_otlp_deep_nesting_linear_and_no_double_escape() {
    fn build_nested(r: &mut Rng, depth: usize) -> AnyValue {
        if depth == 0 {
            return AnyValue {
                value: Some(Value::StringValue("a\"b\\c".into())),
            };
        }
        let child = build_nested(r, depth - 1);
        if r.bool() {
            AnyValue {
                value: Some(Value::ArrayValue(ArrayValue {
                    values: vec![child],
                })),
            }
        } else {
            AnyValue {
                value: Some(Value::KvlistValue(KeyValueList {
                    values: vec![KeyValue {
                        key: "k\"1".into(),
                        value: Some(child),
                        ..Default::default()
                    }],
                })),
            }
        }
    }
    check(
        "bug04_otlp_deep_nesting",
        64,
        |r| {
            let depth = 1 + r.next_usize(40);
            (depth, build_nested(r, depth))
        },
        |(depth, val)| {
            if *depth <= 1 {
                return vec![];
            }
            let child = match val.value.as_ref() {
                Some(Value::ArrayValue(a)) => a.values.first().cloned(),
                Some(Value::KvlistValue(m)) => m.values.first().and_then(|kv| kv.value.clone()),
                _ => None,
            };
            child.into_iter().map(|c| (depth - 1, c)).collect()
        },
        |(depth, val)| -> Result<()> {
            let req = otlp::Request {
                resource_metrics: vec![ResourceMetrics {
                    resource: None,
                    scope_metrics: vec![ScopeMetrics {
                        scope: None,
                        metrics: vec![Metric {
                            name: "otlp_nested".into(),
                            data: Some(Data::Sum(Sum {
                                is_monotonic: true,
                                aggregation_temporality: 2,
                                data_points: vec![NumberDataPoint {
                                    attributes: vec![KeyValue {
                                        key: "nested".into(),
                                        value: Some(val.clone()),
                                        ..Default::default()
                                    }],
                                    time_unix_nano: 1_000_000_000,
                                    value: Some(number_data_point::Value::AsDouble(1.0)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            };
            let converted = otlp::convert(req)?;
            if *depth > 32 {
                ensure!(
                    converted.rejected == 1,
                    "depth {depth} > 32 must be rejected"
                );
            } else {
                ensure!(
                    converted.rejected == 0,
                    "depth {depth} <= 32 must succeed: {:?}",
                    converted.error
                );
                let p = &converted.batch.points[0];
                let key = converted.batch.key_bytes(p.key);
                let attr = crate::model::label(key, "nested");
                ensure!(attr.len() <= MAX_SERIES_BYTES, "attribute exceeded cap");
                let mut v: serde_json::Value = serde_json::from_str(attr)?;
                for _ in 0..*depth {
                    v = match v {
                        serde_json::Value::Array(mut a) => a.remove(0),
                        serde_json::Value::Object(mut m) => m.remove("k\"1").expect("key k\"1"),
                        other => anyhow::bail!("unexpected node {other:?}"),
                    };
                }
                ensure!(
                    v == serde_json::Value::String("a\"b\\c".into()),
                    "double-escaped leaf: {v:?}"
                );
            }
            Ok(())
        },
    );
}

/// I16 + BUG-16 + BUG-34 + BUG-35 + C10:
/// - Rejects `+Inf`/`-Inf`/`NaN` float histogram counts/zero_counts/buckets (BUG-16).
/// - Accepts valid bucketless OTLP custom-bucket (`schema == -53`) histograms (BUG-34).
/// - Caps zero-length spans (`> 16` rejected, `<= 16` valid gap-bridging accepted) (BUG-35).
/// - Remote Write v1 stream fast-path preserves prior series across per-TS `prost` fallback (C10).
#[test]
fn prop_bug16_bug34_bug35_histogram_validation_and_rw_parity() {
    check(
        "bug16_nonfinite_float_hist",
        64,
        |r| {
            (
                r.next_usize(3),
                *r.choose(&[f64::INFINITY, f64::NEG_INFINITY, f64::NAN]),
            )
        },
        |&(where_bad, bad)| {
            let mut out = Vec::new();
            if where_bad > 0 {
                out.push((where_bad - 1, bad));
            }
            if !bad.is_infinite() || bad.is_sign_negative() {
                out.push((where_bad, f64::INFINITY));
            }
            out
        },
        |&(where_bad, bad)| -> Result<()> {
            let mut h = Histogram {
                count: Some(Count::Float(10.0)),
                sum: 1.0,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(ZeroCount::Float(2.0)),
                positive_spans: vec![Span {
                    offset: 0,
                    length: 1,
                }],
                positive_counts: vec![8.0],
                ..Default::default()
            };
            match where_bad {
                0 => h.count = Some(Count::Float(bad)),
                1 => h.zero_count = Some(ZeroCount::Float(bad)),
                _ => h.positive_counts[0] = bad,
            }
            ensure!(
                histogram::validate(&h).is_err(),
                "non-finite float histogram must be rejected"
            );
            Ok(())
        },
    );

    check(
        "bug34_bucketless_custom_hist",
        64,
        |r| (r.range_u64(0, 100_000), r.range_i64(-1000, 1000) as f64),
        |&(n, s)| shrink_u64(n).into_iter().map(|nn| (nn, s)).collect(),
        |&(count, sum)| {
            histogram::validate(&Histogram {
                count: Some(Count::Int(count)),
                sum,
                schema: -53,
                ..Default::default()
            })
        },
    );

    check(
        "bug35_zero_length_span_cap",
        64,
        |r| r.range_u64(1, 32) as usize,
        |&n| {
            shrink_u64(n as u64)
                .into_iter()
                .filter(|&x| x >= 1)
                .map(|x| x as usize)
                .collect()
        },
        |&zero_spans| -> Result<()> {
            let mut spans: Vec<Span> = (0..zero_spans)
                .map(|_| Span {
                    offset: 1,
                    length: 0,
                })
                .collect();
            spans.push(Span {
                offset: 0,
                length: 1,
            });
            let h = Histogram {
                count: Some(Count::Int(1)),
                sum: 1.0,
                schema: 0,
                positive_spans: spans,
                positive_deltas: vec![1],
                ..Default::default()
            };
            ensure!(
                histogram::validate(&h).is_ok() == (zero_spans <= 16),
                "zero_spans={zero_spans}"
            );
            Ok(())
        },
    );

    let req = crate::wire::WriteRequest {
        timeseries: vec![
            crate::wire::TimeSeries {
                labels: vec![
                    crate::wire::Label {
                        name: NAME.into(),
                        value: "fast_one".into(),
                    },
                    crate::wire::Label {
                        name: "z".into(),
                        value: "1".into(),
                    },
                ],
                samples: vec![crate::wire::Sample {
                    value: 42.5,
                    timestamp: 1_000,
                    ..Default::default()
                }],
                ..Default::default()
            },
            crate::wire::TimeSeries {
                labels: vec![
                    crate::wire::Label {
                        name: "b".into(),
                        value: "2".into(),
                    },
                    crate::wire::Label {
                        name: NAME.into(),
                        value: "unsorted_two".into(),
                    },
                ],
                samples: vec![crate::wire::Sample {
                    value: -3.25,
                    timestamp: 2_000,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let mut encoded = Vec::new();
    req.encode(&mut encoded).unwrap();
    let batch = remote::decode_protobuf(&encoded, remote::Version::V1).unwrap();
    assert_eq!(batch.points.len(), 2);
    assert_eq!(batch.points[0].ts, 1_000);
    assert_eq!(batch.points[1].ts, 2_000);
}

/// BUG-05: Multi-tenant `Pool` (`N = 6 > writers = 4` tenants in `WalMode::Async`)
/// never deadlocks under concurrent writes, checkpoints, and maintenance.
#[test]
fn prop_bug05_async_pool_no_deadlock() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let root = tempfile::tempdir().unwrap();
        let base = Config {
            data_dir: root.path().into(),
            wal: WalMode::Async,
            flush_interval: Duration::from_millis(5),
            query_concurrency: 1,
            ..Default::default()
        };
        let pool = Pool::new(&base);
        let mut dbs = Vec::new();
        for t in 0..6usize {
            let mut cfg = base.clone();
            cfg.data_dir = root.path().join(format!("t{t}"));
            std::fs::create_dir_all(&cfg.data_dir).unwrap();
            dbs.push(Arc::new(pool.open(cfg, true).unwrap()));
        }
        let work = async {
            let mut tasks = Vec::new();
            for (ti, db) in dbs.iter().cloned().enumerate() {
                tasks.push(tokio::spawn(async move {
                    for step in 0..10usize {
                        let mut b = Batch::default();
                        let tag = format!("t{ti}-s{step}");
                        let k = b.key(&mut [(NAME, "pool_m"), ("k", &tag)]).unwrap();
                        b.push(k, SampleRef::float(1_000 + step as i64 * 100, step as f64))
                            .unwrap();
                        db.write_at(b, 1_000 + step as i64 * 100).await.unwrap();
                        if step % 5 == 4 {
                            db.checkpoint().await.unwrap();
                        }
                    }
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(15), work)
            .await
            .expect("BUG-05: WalMode::Async pool deadlocked!");
        // BUG-05 deterministic semaphore isolation proof:
        // Stall FlushActor on 4 tenants (equal to `writers` capacity = 4), trigger periodic
        // flushes on those 4 tenants so all 4 FlushActors acquire their semaphore permits,
        // then verify tenant #5's WriteActor still completes immediately (no shared-semaphore deadlock!).
        let _stalled: Vec<_> = dbs[..4]
            .iter()
            .map(|db| db.inner.pooled.as_ref().unwrap().lock_flusher().unwrap())
            .collect();
        for (ti, db) in dbs[..4].iter().enumerate() {
            let mut b = Batch::default();
            let k = b
                .key(&mut [(NAME, "pool_stall"), ("t", &ti.to_string())])
                .unwrap();
            b.push(k, SampleRef::float(50_000, 1.0)).unwrap();
            db.write_at(b, 50_000).await.unwrap();
        }
        // Let WriteActors tick past flush_interval (5ms) and wake all 4 FlushActors into permit-held stall.
        tokio::time::sleep(Duration::from_millis(40)).await;
        let mut b5 = Batch::default();
        let k5 = b5.key(&mut [(NAME, "pool_t5")]).unwrap();
        b5.push(k5, SampleRef::float(50_000, 5.0)).unwrap();
        tokio::time::timeout(Duration::from_secs(2), dbs[4].write_at(b5, 50_000))
            .await
            .expect("BUG-05: stalled FlushActors starved WriteActor semaphore!")
            .unwrap();
        drop(_stalled);
        for db in dbs {
            assert!(db.snapshot().series_count() >= 10);
        }
    });
}

/// BUG-41: `floats::Column` / `Changes::deltas` never panic or underflow on empty ranges.
#[test]
fn prop_bug41_floats_empty_range_safe() {
    check(
        "bug41_floats_empty_range",
        128,
        |r| {
            let n = 4 + r.next_usize(32);
            let vals: Vec<u64> = (0..n)
                .map(|i| (65_536.0 + 16.0 * (i % 16) as f64).to_bits())
                .collect();
            (vals, r.next_usize(n + 1))
        },
        |(vals, pos)| {
            let mut out = Vec::new();
            if vals.len() > 4 {
                let half = (vals.len() / 2).max(4);
                out.push((vals[..half].to_vec(), (*pos).min(half)));
                let shorter = vals.len() - 1;
                out.push((vals[..shorter].to_vec(), (*pos).min(shorter)));
            }
            for p in shrink_u64(*pos as u64) {
                out.push((vals.clone(), p as usize));
            }
            out
        },
        |(vals, pos)| -> Result<()> {
            let base = vals[0];
            let mut packed_bytes = Vec::new();
            crate::kernel::pack(&mut packed_bytes, &vals[1..], base, 5, 1);
            let packed = crate::kernel::Packed {
                first: 2_000,
                step: 1_000,
                base,
                offset: 5,
                width: 1,
                data: &packed_bytes,
            };
            let mut scratch = Vec::new();
            let col = Column::from_values(1_000, 1_000, &mut scratch, Some(packed))
                .expect("packed column");
            let cut = col.cut_at(1_000 + (*pos as i64) * 1_000);
            ensure!(col.packed_deltas_len(0..0) == 0, "0..0 must be empty");
            ensure!(
                col.packed_deltas_len(cut..cut) == 0,
                "cut..cut must be empty"
            );
            ensure!(
                col.slice_range(0..0, &mut scratch).is_empty(),
                "0..0 slice empty"
            );
            ensure!(
                col.slice_range(*pos..*pos, &mut scratch).is_empty(),
                "pos..pos slice empty"
            );
            Ok(())
        },
    );
}

/// Security fuzz/property test: untrusted `MINI` (v1) & `MIN2` (v2) buffers (random bytes,
/// OOM-crafted headers, truncations, bit-flips across >BLOCK_SIZE pages) NEVER panic or OOM,
/// and any buffer accepted by `MiniHeader::parse` decodes consistently across cursor & direct APIs.
#[test]
fn prop_sec_miniblock_v1_v2_untrusted_fuzz_zero_panics() {
    let base_ts = 1_700_000_000_000i64;
    let seed_series: Vec<(SeriesId, Vec<(i64, u64)>)> = (0..72u32)
        .map(|s| {
            let pts = match s % 4 {
                0 => vec![(base_ts + s as i64 * 10, (-0.0f64).to_bits())],
                1 => vec![
                    (base_ts, (s as f64).to_bits()),
                    (base_ts + 15_000, (s as f64).to_bits()),
                    (base_ts + 30_000, (s as f64).to_bits()),
                ],
                2 => vec![
                    (base_ts + 500, crate::kernel::STALE_BITS),
                    (base_ts + 10_500, f64::INFINITY.to_bits()),
                    (base_ts + 20_500, 0x7ff8_1234_5678_9abc),
                ],
                _ => vec![
                    (base_ts + 100, 1.0f64.to_bits()),
                    (base_ts + 1_300, 2.0f64.to_bits()),
                    (base_ts + 4_900, 3.0f64.to_bits()),
                ],
            };
            (s * 3 + 1, pts)
        })
        .collect();
    let (v1_base, _) = encode_v1_page(&seed_series).unwrap();
    let mut mb = MiniPageBuilder::new();
    for (id, pts) in &seed_series {
        let refs: Vec<_> = pts
            .iter()
            .map(|&(ts, bits)| SampleRef {
                ts,
                bits,
                detail: &[],
            })
            .collect();
        mb.push(*id, &refs);
    }
    let mut v2_base = Vec::new();
    mb.finish(&mut v2_base, &mut Vec::new()).unwrap();

    // Deterministic OOM-crafted header bombs (must reject immediately in O(1), 0 allocations).
    for magic in [MINI_MAGIC_V1, MINI_MAGIC] {
        for (ns, nts, nval, step, min_ts) in [
            (0u32, 0u32, 0u32, 0u32, 0i64),
            (u32::MAX, u32::MAX, u32::MAX, u32::MAX, i64::MAX),
            (
                (MINI_MAX_SERIES as u32) + 1,
                0,
                (MINI_MAX_SERIES as u32) + 1,
                1,
                0,
            ),
            (1, u32::MAX, 1, 1, 0),
            (1, 0, u32::MAX, 1, 0),
            (8192, 8192 * 63, 8192 * 64, u32::MAX, i64::MAX),
        ] {
            let mut bomb = Vec::with_capacity(28);
            bomb.extend_from_slice(&magic.to_le_bytes());
            bomb.extend_from_slice(&ns.to_le_bytes());
            bomb.extend_from_slice(&nts.to_le_bytes());
            bomb.extend_from_slice(&nval.to_le_bytes());
            bomb.extend_from_slice(&step.to_le_bytes());
            bomb.extend_from_slice(&min_ts.to_le_bytes());
            assert!(MiniHeader::parse(&bomb).is_err());
            assert!(MiniPageView::parse(&bomb).is_err());
        }
    }

    check(
        "sec_miniblock_untrusted_fuzz",
        256,
        |r| {
            let mode = r.next_usize(4);
            match mode {
                0 => {
                    // Pure random buffer with valid or random magic.
                    let len = r.next_usize(512);
                    let mut buf: Vec<u8> = (0..len).map(|_| (r.next_u32() & 0xff) as u8).collect();
                    if buf.len() >= 4 && r.bool() {
                        let m = if r.bool() { MINI_MAGIC } else { MINI_MAGIC_V1 };
                        buf[..4].copy_from_slice(&m.to_le_bytes());
                    }
                    buf
                }
                1 => {
                    // Truncated valid v1 or v2 page.
                    let src = if r.bool() { &v1_base } else { &v2_base };
                    let cut = r.next_usize(src.len());
                    src[..cut].to_vec()
                }
                2 => {
                    // Mutated/bit-flipped v1 or v2 page (1..=8 byte flips).
                    let mut buf = if r.bool() {
                        v1_base.clone()
                    } else {
                        v2_base.clone()
                    };
                    let flips = 1 + r.next_usize(8);
                    for _ in 0..flips {
                        let pos = r.next_usize(buf.len());
                        buf[pos] ^= (1u8 << r.next_usize(8)) | (r.next_u32() as u8);
                    }
                    buf
                }
                _ => {
                    // Header-forged buffer with valid length but random body.
                    let is_v2 = r.bool();
                    let n_series = 1 + r.next_usize(8);
                    let n_ts = r.next_usize(n_series * 4 + 1);
                    let n_val = n_series + r.next_usize(n_series * 4 + 1);
                    let n_blocks = n_series.div_ceil(64);
                    let overhead = if is_v2 { 10 } else { 9 };
                    let total = 28 + n_series * overhead + n_blocks * 8 + n_ts * 4 + n_val * 8;
                    let mut buf: Vec<u8> =
                        (0..total).map(|_| (r.next_u32() & 0xff) as u8).collect();
                    let magic = if is_v2 { MINI_MAGIC } else { MINI_MAGIC_V1 };
                    buf[0..4].copy_from_slice(&magic.to_le_bytes());
                    buf[4..8].copy_from_slice(&(n_series as u32).to_le_bytes());
                    buf[8..12].copy_from_slice(&(n_ts as u32).to_le_bytes());
                    buf[12..16].copy_from_slice(&(n_val as u32).to_le_bytes());
                    buf
                }
            }
        },
        |buf| {
            if buf.len() > 28 {
                vec![buf[..buf.len() / 2].to_vec()]
            } else {
                vec![]
            }
        },
        |buf| -> Result<()> {
            if let Ok(view) = MiniPageView::parse(buf) {
                let mut cur = MiniCursor::default();
                let mut pairs_cur = Vec::new();
                let mut pairs_direct = Vec::new();
                for i in 0..view.series_count() {
                    if i > 0 {
                        ensure!(view.id(i) > view.id(i - 1), "series ids must be ascending");
                    }
                    let _ = view.has_point_in(i, i64::MIN, i64::MAX)?;
                    view.decode_all_pairs_cursor(i, &mut cur, &mut pairs_cur)?;
                    view.decode_all_pairs(i, &mut pairs_direct)?;
                    ensure!(
                        pairs_cur == pairs_direct,
                        "cursor and direct decode diverged at idx={i}"
                    );
                    ensure!(
                        pairs_cur
                            .windows(2)
                            .all(|w| (w[0][0] as i64) < (w[1][0] as i64)),
                        "decoded timestamps not strictly ascending"
                    );
                }
                // Out-of-bounds index must return Err, never panic.
                ensure!(
                    view.has_point_in(view.series_count(), i64::MIN, i64::MAX)
                        .is_err()
                );
                ensure!(
                    view.decode_series(
                        view.series_count(),
                        i64::MIN,
                        i64::MAX,
                        &mut pairs_direct,
                        false
                    )
                    .is_err()
                );
            }
            Ok(())
        },
    );
}

/// Security property test: IEEE-754 edge values (-0.0, StaleNaN, custom NaN, ±Inf, f64::MIN/MAX,
/// subnormals) and extreme i64::MIN / i64::MAX timestamps preserve 0-ULP bit parity across v1 & v2.
#[test]
fn prop_sec_miniblock_v1_v2_edge_ieee754_and_extreme_timestamps() {
    const EDGE_BITS: [u64; 10] = [
        (-0.0f64).to_bits(),
        0.0f64.to_bits(),
        crate::kernel::STALE_BITS,
        0x7ff8_1234_5678_9abc,
        0xfff8_fedc_ba98_7654,
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        f64::MIN.to_bits(),
        f64::MAX.to_bits(),
        f64::MIN_POSITIVE.to_bits() >> 1, // subnormal
    ];
    check(
        "sec_miniblock_ieee754_extreme_ts",
        128,
        |r| {
            let anchor = match r.next_usize(4) {
                0 => i64::MIN,
                1 => i64::MAX - 1_000_000,
                2 => -500_000,
                _ => 1_700_000_000_000,
            };
            let n_series = 1 + r.next_usize(10);
            let mut series = Vec::with_capacity(n_series);
            for s in 0..n_series {
                let len = 1 + r.next_usize(16);
                let mut t = anchor + r.range_i64(0, 10_000);
                let mut pts = Vec::with_capacity(len);
                let regular = r.bool();
                let step = r.range_i64(1, 20_000);
                for k in 0..len {
                    if k > 0 {
                        let d = if regular {
                            step
                        } else {
                            r.range_i64(1, 20_000)
                        };
                        match t.checked_add(d) {
                            Some(nt) => t = nt,
                            None => break,
                        }
                    }
                    pts.push((t, *r.choose(&EDGE_BITS)));
                }
                series.push(((s as SeriesId) * 5 + 1, pts));
            }
            series
        },
        |s| {
            shrink_vec(s, |_| vec![])
                .into_iter()
                .filter(|v| !v.is_empty())
                .collect()
        },
        |series| -> Result<()> {
            // V1 encode + parse + cursor decode
            let (v1_raw, _) = encode_v1_page(series)?;
            let v1_view = MiniPageView::parse(&v1_raw)?;
            // V2 encode + parse + cursor decode
            let mut mb = MiniPageBuilder::new();
            for (id, pts) in series {
                let refs: Vec<_> = pts
                    .iter()
                    .map(|&(ts, bits)| SampleRef {
                        ts,
                        bits,
                        detail: &[],
                    })
                    .collect();
                ensure!(codec::miniblock::eligible(&refs) && mb.can_fit(*id, &refs, usize::MAX));
                mb.push(*id, &refs);
            }
            let mut v2_raw = Vec::new();
            mb.finish(&mut v2_raw, &mut Vec::new())?;
            let v2_view = MiniPageView::parse(&v2_raw)?;

            let (mut c1, mut c2) = (MiniCursor::default(), MiniCursor::default());
            let (mut out1, mut out2) = (Vec::new(), Vec::new());
            for (i, (id, pts)) in series.iter().enumerate() {
                let want: Vec<[u64; 2]> = pts.iter().map(|&(t, b)| [t as u64, b]).collect();
                ensure!(v1_view.id(i) == *id && v2_view.id(i) == *id);
                v1_view.decode_all_pairs_cursor(i, &mut c1, &mut out1)?;
                v2_view.decode_all_pairs_cursor(i, &mut c2, &mut out2)?;
                ensure!(out1 == want, "v1 0-ULP parity mismatch for id={id}");
                ensure!(out2 == want, "v2 0-ULP parity mismatch for id={id}");
            }
            Ok(())
        },
    );
}

/// Security fuzz/property test: untrusted `exemplars.bin` (`ZMEX0001`) files with valid CRCs,
/// forged huge length prefixes, invalid UTF-8, and random mutations NEVER panic or OOM on open.
#[test]
fn prop_sec_exemplar_snapshot_fuzz_zero_panics_and_no_oom() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::ExemplarConfig {
        mode: crate::config::ExemplarMode::Store,
        max_entries: 64,
        retention: Duration::from_secs(3600),
    };
    let now = 1_700_000_000_000i64;
    check(
        "sec_exemplar_snapshot_fuzz",
        192,
        |r| {
            let mode = r.next_usize(3);
            let mut payload = Vec::new();
            match mode {
                0 => {
                    // Valid-CRC OOM bomb with forged huge u64 counts.
                    let n_words = 1 + r.next_usize(8);
                    for _ in 0..n_words {
                        let w =
                            *r.choose(&[0u64, 1, 2, 65, 257, 1_000_000, 1_000_000_000, u64::MAX]);
                        payload.extend_from_slice(&w.to_le_bytes());
                    }
                }
                1 => {
                    let len = r.next_usize(256);
                    payload = (0..len).map(|_| (r.next_u32() & 0xff) as u8).collect();
                }
                _ => {
                    // Forged prefix followed by random trailing bytes.
                    payload.extend_from_slice(&1u64.to_le_bytes());
                    let len = r.next_usize(128);
                    payload.extend((0..len).map(|_| (r.next_u32() & 0xff) as u8));
                }
            }
            let mut file_bytes = Vec::with_capacity(8 + payload.len() + 4);
            file_bytes.extend_from_slice(b"ZMEX0001");
            file_bytes.extend_from_slice(&payload);
            file_bytes.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
            file_bytes
        },
        |b| {
            if b.len() > 16 {
                vec![b[..16].to_vec()]
            } else {
                vec![]
            }
        },
        |bytes| -> Result<()> {
            std::fs::write(dir.path().join(EXEMPLARS_FILE), bytes)?;
            let store = ExemplarStore::open(dir.path(), &cfg, now);
            ensure!(store.len() <= cfg.max_entries, "store exceeded max_entries");
            Ok(())
        },
    );
}

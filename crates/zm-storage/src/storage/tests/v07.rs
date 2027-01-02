//! Dedicated unit, recovery, and performance-invariant tests for v0.7 storage (P0.1 + P2).
use super::*;
use crate::{
    config::{SegmentCompression, VerifySegments, WalMode},
    model::{DELTA, NAME, SampleRef},
};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

#[tokio::test]
async fn select_rows_uses_unified_blocks_cache_and_on_demand_single_column_decode() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 16,
        expected_series: 600,
        ..Default::default()
    };
    let db = Database::open(cfg).unwrap();
    let base_ts = 1_700_000_000_000i64;
    let mut b = Batch::default();
    for s in 0..512u32 {
        let host = format!("h-{s:04}");
        let k = b
            .key(&mut [(NAME, "rpc_calls_total"), ("host", &host)])
            .unwrap();
        for p in 0..64i64 {
            let val = if s == 5 && p == 10 {
                f64::from_bits(crate::kernel::STALE_BITS)
            } else {
                (s as f64) * 100.0 + (p as f64)
            };
            b.push(k, SampleRef::float(base_ts + p * 15_000, val))
                .unwrap();
        }
    }
    db.write_at(b, base_ts + 2_000_000).await.unwrap();
    db.checkpoint().await.unwrap();

    let snap = db.snapshot();
    assert_eq!(db.stats().query_block_hits.load(Relaxed), 0);
    assert_eq!(db.stats().query_block_misses.load(Relaxed), 0);

    // 1. First query_rows (select_rows) misses cache once and caches the raw page (0 decoded Columns!).
    let r1 = snap
        .query_rows(&[17], base_ts, base_ts + 2_000_000, 1 << 20, || Ok(()))
        .unwrap();
    assert_eq!(r1.len(), 1);
    let misses_after_first = db.stats().query_block_misses.load(Relaxed);
    assert!(misses_after_first >= 1);
    assert!(db.query_block_bytes() > 0);
    assert_eq!(
        db.decoded_block_columns(),
        0,
        "select_rows must not eagerly decode Column objects"
    );

    // 2. Second query_rows for a different series on the same cached page is a warm cache HIT!
    let hits_before = db.stats().query_block_hits.load(Relaxed);
    let r2 = snap
        .query_rows(&[17], base_ts, base_ts + 2_000_000, 1 << 20, || Ok(()))
        .unwrap();
    assert_eq!(r2.len(), 1);
    assert!(
        db.stats().query_block_hits.load(Relaxed) > hits_before,
        "select_rows must hit unified Blocks page cache on warm reads"
    );
    assert_eq!(
        db.stats().query_block_misses.load(Relaxed),
        misses_after_first
    );

    // 3. float_spans on ONE series decodes ONLY that single column (no 512x decode amplification!),
    //    and sibling stale series 5 does not poison plain series 17!
    let mut budget = 1 << 20;
    let spans = snap
        .float_spans(&[17], base_ts, base_ts + 2_000_000, &mut budget, || Ok(()))
        .unwrap();
    assert_eq!(spans[0].as_ref().unwrap().len(), 64);
    assert_eq!(
        db.decoded_block_columns(),
        1,
        "on-demand decode must decode ONLY the requested series, not all 512 on the page"
    );

    // 4. Touching stale series 5 returns Unsupported for series 5 alone while series 17 stays valid.
    let mut budget2 = 1 << 20;
    assert!(
        snap.float_spans(&[5], base_ts, base_ts + 2_000_000, &mut budget2, || Ok(()))
            .is_err()
    );
    assert_eq!(db.decoded_block_columns(), 2);
    let mut budget3 = 1 << 20;
    let spans_again = snap
        .float_spans(&[17], base_ts, base_ts + 2_000_000, &mut budget3, || Ok(()))
        .unwrap();
    assert_eq!(spans_again[0].as_ref().unwrap().len(), 64);
}

#[tokio::test]
async fn clustered_split_series_interleaved_with_miniblock_and_mixed_warm_cold_coalesced_io() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 16,
        expected_series: 1024,
        backfill_window: Duration::from_secs(36_000),
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;

    // 1. Write 400 short ephemeral series (MiniBlock) interleaved with 40 medium series
    //    AND 1 giant series with 18,000 points (> 2 * COLUMN_POINTS = split across 3 pages!).
    {
        let mut b = Batch::default();
        for i in 0..400u32 {
            let job = format!("job-{i:04}");
            let pool = format!("p{}", i % 4);
            let k = b
                .key(&mut [(NAME, "ephemeral_total"), ("job", &job), ("pool", &pool)])
                .unwrap();
            let count = (i % 6) as i64 + 1;
            for t in 0..count {
                b.push(
                    k,
                    SampleRef::float(base_ts + t * 30_000, (i as f64) + (t as f64)),
                )
                .unwrap();
            }
        }
        for i in 0..40u32 {
            let host = format!("h-{i:03}");
            let k = b
                .key(&mut [(NAME, "steady_gauge"), ("host", &host)])
                .unwrap();
            for t in 0..400i64 {
                b.push(
                    k,
                    SampleRef::float(base_ts + t * 15_000, (i as f64) * 10.0 + (t as f64)),
                )
                .unwrap();
            }
        }
        let k_big = b
            .key(&mut [(NAME, "huge_stream"), ("id", "giant")])
            .unwrap();
        for t in 0..18_000i64 {
            b.push(k_big, SampleRef::float(base_ts + t * 1000, t as f64))
                .unwrap();
        }
        db.write_at(b, base_ts + 20_000_000).await.unwrap();
    }
    db.checkpoint().await.unwrap();
    drop(db);

    // Reopen fresh (cold page cache), warm ONLY a subset of series, then scan ALL series
    // to exercise mixed warm/cold coalesced pread + split-series consecutive page reads.
    let reopened = Database::open(cfg).unwrap();
    let snap = reopened.snapshot();
    let big_id = snap.matching(&[crate::catalog::Matcher {
        name: NAME.into(),
        op: 0,
        value: "huge_stream".into(),
    }
    .compile()
    .unwrap()])[0];
    let eph_ids = snap.matching(&[crate::catalog::Matcher {
        name: NAME.into(),
        op: 0,
        value: "ephemeral_total".into(),
    }
    .compile()
    .unwrap()]);
    assert_eq!(eph_ids.len(), 400);

    // Warm just the middle slice of the giant series and a few ephemeral series.
    let mut warm_ids = vec![eph_ids[0], eph_ids[200], big_id];
    warm_ids.sort_unstable();
    let warmed = snap
        .query_rows(
            &warm_ids,
            base_ts,
            base_ts + 20_000_000,
            32 << 20,
            || Ok(()),
        )
        .unwrap();
    let big_pos = warm_ids.binary_search(&big_id).unwrap();
    match &warmed[big_pos] {
        Selected::Plain(v) => {
            assert_eq!(v.len(), 18_000);
            assert_eq!(v[0][0] as i64, base_ts);
            assert_eq!(v[17_999][0] as i64, base_ts + 17_999 * 1000);
        }
        Selected::Detailed(_) => panic!("expected plain float rows"),
    }

    // Now scan ALL 441 series (mixed cache hits + cold coalesced misses + MiniBlock + Standard + split).
    let all_ids: Vec<u32> = (0..snap.series_count() as u32).collect();
    let rows = snap
        .query_rows(&all_ids, base_ts, base_ts + 20_000_000, 64 << 20, || Ok(()))
        .unwrap();
    assert_eq!(rows.len(), 441);
    match &rows[big_id as usize] {
        Selected::Plain(v) => assert_eq!(v.len(), 18_000),
        _ => panic!("expected plain"),
    }
    let mut budget = 64 << 20;
    let spans = snap
        .float_spans(&all_ids, base_ts, base_ts + 20_000_000, &mut budget, || {
            Ok(())
        })
        .unwrap();
    assert_eq!(spans[big_id as usize].as_ref().unwrap().len(), 18_000);
    // Verify present() agrees across MiniBlock and split Standard series.
    let present = snap
        .present(&all_ids, base_ts + 17_500 * 1000, base_ts + 18_000 * 1000)
        .unwrap();
    assert!(present[big_id as usize]);
    assert!(!present[eph_ids[0] as usize]);
}

#[tokio::test]
async fn active_zstd_compaction_triggers_on_explicit_checkpoint_without_waiting_for_fan_in_6() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        segment_compression: SegmentCompression::Auto,
        expected_series: 2048,
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;

    // Write 2 checkpoints (> 64 KiB combined, well below old FAN_IN=6!).
    for ckpt in 0..2i64 {
        let mut b = Batch::default();
        for s in 0..256u32 {
            let host = format!("node-{s:04}");
            let k = b
                .key(&mut [(NAME, "bytes_total"), ("host", &host)])
                .unwrap();
            for t in 0..128i64 {
                let ts = base_ts + (ckpt * 128 + t) * 15_000;
                let v =
                    ((s.wrapping_mul(2654435761) ^ (t as u32).wrapping_mul(40503)) & 0x7fff) as f64;
                b.push(k, SampleRef::float(ts, v)).unwrap();
            }
        }
        let out = db.write_at(b, base_ts + 4_000_000).await.unwrap();
        assert_eq!(out.rejected, 0);
        assert_eq!(out.inserted, 256 * 128);
        db.checkpoint().await.unwrap();
    }

    // Background zm-merge must compact the 2 L0 LZ4 segments into 1 clustered Zstd L1 segment!
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let o = db.overview();
            if o.merges > 0 && o.merge_pending_bytes == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("active Zstd compaction did not complete after explicit checkpoint");

    {
        let snap = db.snapshot();
        assert_eq!(snap.state.segments.len(), 1);
        assert_eq!(snap.state.segments[0].part.level, 1);
        assert!(snap.state.segments[0].is_zstd());
    }
    drop(db);

    let reopened = Database::open(cfg).unwrap();
    let ids: Vec<u32> = (0..256).collect();
    let rows = reopened
        .snapshot()
        .raw(&ids, base_ts, base_ts + 10_000_000)
        .unwrap();
    assert!(rows.iter().all(|r| r.len() == 256));
}

#[tokio::test]
async fn sparse_paged_last_and_zmlast03_bound_memory_and_preserve_dedup_and_delta_after_restart() {
    // 1. Direct unit test of PagedLast cold eviction above MAX_HOT_LAST_PAGES (256 pages).
    let mut paged = head::PagedLast::default();
    let total_series = 300 * head::LAST_PAGE; // > 1.2M series
    for _ in 0..total_series {
        paged.push();
    }
    assert_eq!(paged.allocated_pages(), 0);
    for page in 0..300u32 {
        let id = page * head::LAST_PAGE as u32;
        paged.set(
            id,
            Last {
                ts: 1000 + page as i64,
                sub_ns: 0,
                flags: if page == 7 { u32::from(DELTA) } else { 0 },
            },
        );
    }
    assert_eq!(paged.allocated_pages(), 300);
    paged.evict_cold_pages();
    assert!(
        paged.allocated_pages() <= 128,
        "allocated_pages={} should drop to <= 128",
        paged.allocated_pages()
    );
    // Evicted delta series on page 7 is still preserved verbatim without needing disk lookup!
    let d7 = paged
        .resolve(7 * head::LAST_PAGE as u32, 500, true, |_| -> Result<Last> {
            panic!("delta must resolve from special map without disk fallback")
        })
        .unwrap();
    assert_eq!(d7.ts, 1007);
    assert!(d7.is_delta());
    // Evicted plain series on page 0: incoming ts > page_max_ts (1000) resolves fresh with 0 disk I/O!
    let fresh = paged
        .resolve(0, 2000, false, |_| -> Result<Last> {
            panic!("fresh ts > page_max_ts must not trigger disk fallback")
        })
        .unwrap();
    assert_eq!(fresh.ts, i64::MIN);
    // Incoming ts <= page_max_ts (1000) invokes disk resolver cleanly!
    let mut called = false;
    let resolved = paged
        .resolve(0, 1000, false, |sid| {
            called = true;
            assert_eq!(sid, 0);
            Ok::<_, anyhow::Error>(Last {
                ts: 1000,
                sub_ns: 0,
                flags: 0,
            })
        })
        .unwrap();
    assert!(called);
    assert_eq!(resolved.ts, 1000);

    // 2. End-to-end DB test: 20,000 series checkpoint produces tiny ZMLAST03 (< 2 KiB),
    //    cold restart preserves exact duplicate/conflict/late/delta semantics.
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 20_000,
        ..Default::default()
    };
    {
        let db = Database::open(cfg.clone()).unwrap();
        let mut b = Batch::default();
        for i in 0..20_000u32 {
            let id_s = i.to_string();
            let k = b.key(&mut [(NAME, "sparse_m"), ("id", &id_s)]).unwrap();
            b.push(k, SampleRef::float(10_000, i as f64)).unwrap();
        }
        db.write_at(b, 20_000).await.unwrap();
        db.write_at(delta(100, 200, 5.0), 20_000).await.unwrap();
        db.checkpoint().await.unwrap();
    }
    let m = Manifest::open(dir.path()).unwrap();
    let idx_size = fs::metadata(dir.path().join(checkpoint::last_name(m.through)))
        .unwrap()
        .len();
    assert!(
        idx_size < 1024,
        "sparse ZMLAST03 for 20k series should be < 1 KiB, got {idx_size} B"
    );

    let reopened = Database::open(cfg).unwrap();
    // Exact duplicate on series 0 -> duplicate = 1
    {
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "sparse_m"), ("id", "0")]).unwrap();
        b.push(k, SampleRef::float(10_000, 0.0)).unwrap();
        let out = reopened.write_at(b, 20_000).await.unwrap();
        assert_eq!((out.inserted, out.duplicate, out.rejected), (0, 1, 0));
    }
    // Conflicting value on series 0 at same ts -> rejected = 1
    {
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "sparse_m"), ("id", "0")]).unwrap();
        b.push(k, SampleRef::float(10_000, 99.0)).unwrap();
        let out = reopened.write_at(b, 20_000).await.unwrap();
        assert_eq!((out.inserted, out.duplicate, out.rejected), (0, 0, 1));
    }
    // Late backfill on series 5000 -> accepted as late = 1
    {
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "sparse_m"), ("id", "5000")]).unwrap();
        b.push(k, SampleRef::float(9_000, 5000.5)).unwrap();
        let out = reopened.write_at(b, 20_000).await.unwrap();
        assert_eq!((out.inserted, out.late, out.rejected), (1, 1, 0));
    }
    // Fresh sample on series 19999 -> accepted as fresh (late = 0)
    {
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "sparse_m"), ("id", "19999")]).unwrap();
        b.push(k, SampleRef::float(15_000, 42.0)).unwrap();
        let out = reopened.write_at(b, 20_000).await.unwrap();
        assert_eq!((out.inserted, out.late, out.rejected), (1, 0, 0));
    }
    // Delta overlap & temporality change still rejected after restart!
    assert_eq!(
        reopened
            .write_at(delta(150, 250, 1.0), 20_000)
            .await
            .unwrap()
            .rejected,
        1
    );
}

#[tokio::test]
async fn wal_async_group_commits_series_log_before_wal_flush_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        wal: WalMode::Async,
        flush_interval: Duration::from_millis(25),
        expected_series: 2048,
        ..Default::default()
    };
    {
        let db = Database::open(cfg.clone()).unwrap();
        for batch_idx in 0..20u32 {
            let mut b = Batch::default();
            for j in 0..100u32 {
                let id = batch_idx * 100 + j;
                let id_s = id.to_string();
                let k = b.key(&mut [(NAME, "async_churn"), ("id", &id_s)]).unwrap();
                b.push(
                    k,
                    SampleRef::float(1000 + batch_idx as i64 * 100, id as f64),
                )
                .unwrap();
            }
            let out = db.write_at(b, 10_000).await.unwrap();
            assert_eq!(out.inserted, 100);
        }
        // Wait for periodic async group-commit flush to sync both series.log and wal.
        tokio::time::timeout(Duration::from_secs(5), async {
            while db.stats().durable.load(Relaxed) < 2000 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("periodic async WAL flush timed out");
        assert!(
            db.stats().defs_durable.load(Relaxed) > 0,
            "defs_durable must advance strictly before WAL flush completes"
        );
    }

    // Reopen without ever checkpointing and verify all 2,000 series and points recovered.
    let reopened = Database::open(cfg).unwrap();
    assert_eq!(reopened.snapshot().series_count(), 2000);
    assert_eq!(reopened.overview().recovered, 2000);
    let ids: Vec<u32> = (0..2000).collect();
    let rows = reopened.snapshot().raw(&ids, 0, 10_000).unwrap();
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row.len(), 1);
        assert_eq!(row[0].value(), id as f64);
    }
}

#[test]
fn verify_segments_defaults_to_footer_and_index_and_accepts_aliases() {
    assert_eq!(VerifySegments::default(), VerifySegments::FooterAndIndex);
    for (yaml, want) in [
        (
            "verify_segments: footerandindex",
            VerifySegments::FooterAndIndex,
        ),
        (
            "verify_segments: footer-and-index",
            VerifySegments::FooterAndIndex,
        ),
        (
            "verify_segments: footer_and_index",
            VerifySegments::FooterAndIndex,
        ),
        ("verify_segments: index", VerifySegments::FooterAndIndex),
        ("verify_segments: full", VerifySegments::Full),
    ] {
        let cfg: Config = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(cfg.verify_segments, want, "yaml={yaml}");
    }
}

#[tokio::test]
async fn sub_ns_to_plain_transition_clears_special_across_checkpoint_wal_and_eviction() {
    // 1. Direct PagedLast & LatestSummary test covering set -> evict_cold_pages,
    //    LatestSummary::record, and apply_recovered (both !late superseding and late special).
    let mut summary = head::LatestSummary::new(head::LAST_PAGE * 300);
    summary.record(
        0,
        Last {
            ts: 1_000,
            sub_ns: 5,
            flags: 0,
        },
    );
    assert!(summary.special.contains_key(&0));
    summary.record(
        0,
        Last {
            ts: 2_000,
            sub_ns: 0,
            flags: 0,
        },
    );
    assert!(
        !summary.special.contains_key(&0),
        "newer plain sample must clear superseded sub_ns entry in LatestSummary"
    );

    let mut paged = head::PagedLast::default();
    for _ in 0..(300 * head::LAST_PAGE) {
        paged.push();
    }
    // Page 0 gets sub_ns=5 at ts=1000, then plain at ts=2000; remaining 299 pages force eviction of page 0.
    paged.set(
        0,
        Last {
            ts: 1_000,
            sub_ns: 5,
            flags: 0,
        },
    );
    paged.set(
        0,
        Last {
            ts: 2_000,
            sub_ns: 0,
            flags: 0,
        },
    );
    for page in 1..300u32 {
        paged.set(
            page * head::LAST_PAGE as u32,
            Last {
                ts: 1_000 + page as i64,
                sub_ns: 0,
                flags: 0,
            },
        );
    }
    paged.evict_cold_pages();
    let mut invoked = false;
    let resolved = paged
        .resolve(0, 1_500, false, |sid| {
            invoked = true;
            assert_eq!(sid, 0);
            Ok::<_, anyhow::Error>(Last {
                ts: 2_000,
                sub_ns: 0,
                flags: 0,
            })
        })
        .unwrap();
    assert!(
        invoked,
        "evicted plain series must resolve from storage, not return stale sub_ns special"
    );
    assert_eq!(resolved.ts, 2_000);
    assert_eq!(resolved.sub_ns, 0);

    // Late special sample during WAL recovery must never mask a newer plain sample.
    let mut summary2 = head::LatestSummary::new(16);
    summary2.record(
        1,
        Last {
            ts: 2_000,
            sub_ns: 0,
            flags: 0,
        },
    );
    let mut paged2 = head::PagedLast::from_summary(&summary2, 16);
    let mut late_batch = Batch::default();
    let lk = late_batch.key(&mut [(NAME, "late_subns")]).unwrap();
    late_batch.push_timed(lk, 500, 1.0, 0, 9, 0, &[]).unwrap();
    let late_sample = late_batch.sample(&late_batch.points[0]);
    assert!(paged2.apply_recovered(1, late_sample, true));
    let mut called_late = false;
    let r2 = paged2
        .resolve(1, 1_500, false, |_| {
            called_late = true;
            Ok::<_, anyhow::Error>(Last {
                ts: 2_000,
                sub_ns: 0,
                flags: 0,
            })
        })
        .unwrap();
    assert!(called_late);
    assert_eq!(r2.ts, 2_000);

    // 2. End-to-end DB test:
    //    (a) sub_ns > 0 -> checkpoint -> newer plain -> checkpoint -> reopen -> intermediate/dup/conflict.
    //    (b) sub_ns > 0 -> checkpoint -> newer plain in WAL (no checkpoint) -> reopen -> intermediate/dup/conflict.
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 64,
        ..Default::default()
    };
    {
        let db = Database::open(cfg.clone()).unwrap();
        let mut b1 = Batch::default();
        let k1 = b1.key(&mut [(NAME, "subns_transition")]).unwrap();
        b1.push_timed(k1, 10_000, 1.0, 0, 7, 0, &[]).unwrap();
        db.write_at(b1, 50_000).await.unwrap();
        db.checkpoint().await.unwrap();

        let mut b2 = Batch::default();
        let k2 = b2.key(&mut [(NAME, "subns_transition")]).unwrap();
        b2.push(k2, SampleRef::float(20_000, 2.0)).unwrap();
        db.write_at(b2, 50_000).await.unwrap();
        db.checkpoint().await.unwrap();
    }
    {
        let db = Database::open(cfg.clone()).unwrap();
        // Intermediate ts=15_000 must be classified late=1 (ts < 20_000, NOT fresh > 10_000!).
        let mut b_mid = Batch::default();
        let km = b_mid.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_mid.push(km, SampleRef::float(15_000, 1.5)).unwrap();
        let out_mid = db.write_at(b_mid, 50_000).await.unwrap();
        assert_eq!(
            (out_mid.inserted, out_mid.late, out_mid.rejected),
            (1, 1, 0)
        );

        // Exact duplicate at ts=20_000 -> duplicate=1.
        let mut b_dup = Batch::default();
        let kd = b_dup.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_dup.push(kd, SampleRef::float(20_000, 2.0)).unwrap();
        let out_dup = db.write_at(b_dup, 50_000).await.unwrap();
        assert_eq!(
            (out_dup.inserted, out_dup.duplicate, out_dup.rejected),
            (0, 1, 0)
        );

        // Conflicting value at ts=20_000 -> rejected=1.
        let mut b_bad = Batch::default();
        let kb = b_bad.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_bad.push(kb, SampleRef::float(20_000, 99.0)).unwrap();
        let out_bad = db.write_at(b_bad, 50_000).await.unwrap();
        assert_eq!((out_bad.inserted, out_bad.rejected), (0, 1));

        // Part (b): sub_ns > 0 checkpointed, then newer plain sample left in WAL only (no checkpoint).
        let mut b3 = Batch::default();
        let k3 = b3.key(&mut [(NAME, "subns_transition")]).unwrap();
        b3.push_timed(k3, 30_000, 3.0, 0, 9, 0, &[]).unwrap();
        db.write_at(b3, 50_000).await.unwrap();
        db.checkpoint().await.unwrap();

        let mut b4 = Batch::default();
        let k4 = b4.key(&mut [(NAME, "subns_transition")]).unwrap();
        b4.push(k4, SampleRef::float(40_000, 4.0)).unwrap();
        db.write_at(b4, 50_000).await.unwrap();
    }
    {
        let db = Database::open(cfg).unwrap();
        // After WAL recovery, ts=35_000 must be late=1, ts=40_000 val=4.0 duplicate=1, val=99.0 rejected=1.
        let mut b_mid = Batch::default();
        let km = b_mid.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_mid.push(km, SampleRef::float(35_000, 3.5)).unwrap();
        let out_mid = db.write_at(b_mid, 50_000).await.unwrap();
        assert_eq!(
            (out_mid.inserted, out_mid.late, out_mid.rejected),
            (1, 1, 0)
        );

        let mut b_dup = Batch::default();
        let kd = b_dup.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_dup.push(kd, SampleRef::float(40_000, 4.0)).unwrap();
        let out_dup = db.write_at(b_dup, 50_000).await.unwrap();
        assert_eq!(
            (out_dup.inserted, out_dup.duplicate, out_dup.rejected),
            (0, 1, 0)
        );

        let mut b_bad = Batch::default();
        let kb = b_bad.key(&mut [(NAME, "subns_transition")]).unwrap();
        b_bad.push(kb, SampleRef::float(40_000, 99.0)).unwrap();
        let out_bad = db.write_at(b_bad, 50_000).await.unwrap();
        assert_eq!((out_bad.inserted, out_bad.rejected), (0, 1));

        // Verify all valid points are strictly ordered and intact on readback.
        let rows = db.snapshot().raw(&[0], 0, 50_000).unwrap();
        let got: Vec<(i64, u32)> = rows[0]
            .iter()
            .map(|p| (p.ts, Last::from_sample(p.as_ref()).sub_ns))
            .collect();
        assert_eq!(
            got,
            vec![
                (10_000, 7),
                (15_000, 0),
                (20_000, 0),
                (30_000, 9),
                (35_000, 0),
                (40_000, 0),
            ]
        );
    }
}

#[tokio::test]
async fn parallel_cold_zstd_decompress_and_series_log_compaction_on_explicit_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        wal: WalMode::Async,
        segment_compression: SegmentCompression::Auto,
        query_block_cache_mib: 64,
        expected_series: 12_000,
        ..Default::default()
    };
    let base_ts = 1_700_000_000_000i64;
    let total_series = 6_000u32;

    // 0. Direct test of dictionary::append chunking > 4 MiB raw payload into compressed Zstd frames.
    {
        let dict_dir = tempfile::tempdir().unwrap();
        let mut raw = Vec::with_capacity(5 << 20);
        let mut kbuf = Vec::new();
        for i in 0..45_000u32 {
            let host = format!("host-prod-us-east-1-compute-node-{i:06}");
            let svc = format!("svc-{:02}", i % 20);
            kbuf.clear();
            crate::model::encode_key(
                &mut [
                    (NAME, "uhc_client_requests_total"),
                    ("cluster", "prod-us-east-1"),
                    ("env", "prod"),
                    ("service", &svc),
                    ("instance", &host),
                ],
                &mut kbuf,
            )
            .unwrap();
            dictionary::define(&mut raw, &kbuf);
        }
        assert!(raw.len() > (4 << 20), "raw payload must exceed 4 MiB");
        let mut log =
            journal::Journal::new(dict_dir.path(), "series.log", journal::SERIES).unwrap();
        dictionary::append(&mut log, &raw, true).unwrap();
        log.sync().unwrap();
        assert!(
            log.length < (raw.len() as u64) / 4,
            "large >4 MiB dictionary batch must stay Zstd-compressed: raw={}, on_disk={}",
            raw.len(),
            log.length
        );
        assert!(log.frames >= 2, "must chunk >4 MiB batch across frames");
        drop(log);
        let (cat, _) = dictionary::open(dict_dir.path(), 45_000, false, false, None).unwrap();
        assert_eq!(cat.len(), 45_000);
    }

    // 1. Write 6,000 series across many tiny 2-series batches (creating many small frames
    //    and > 128 KiB series.log) across 2 checkpoints (2 L0 segments merging into 1 L1 Zstd
    //    segment with >= 4 Zstd pages) with varied decimal-scaled values.
    {
        let db = Database::open(cfg.clone()).unwrap();
        let mut s = 0u32;
        while s < total_series {
            let mut b = Batch::default();
            for _ in 0..2 {
                if s >= total_series {
                    break;
                }
                let svc = format!("svc-{:02}", s % 15);
                let host = format!(
                    "host-prod-us-east-1-compute-node-{s:06}-w{:04x}",
                    s.wrapping_mul(2654435761) & 0xffff
                );
                let k = b
                    .key(&mut [
                        (NAME, "http_request_duration_seconds_bucket"),
                        ("env", "prod"),
                        ("cluster", "prod-us-east-1"),
                        ("region", "us-east-1"),
                        ("service", &svc),
                        ("instance", &host),
                        ("le", if s.is_multiple_of(2) { "0.1" } else { "0.5" }),
                    ])
                    .unwrap();
                for t in 0..120i64 {
                    let h = ((s as u64).wrapping_mul(6364136223846793005)
                        ^ (t as u64).wrapping_mul(1442695040888963407))
                        % 100_000;
                    let v = (h as f64) / 100.0;
                    b.push(k, SampleRef::float(base_ts + t * 15_000, v))
                        .unwrap();
                }
                s += 1;
            }
            db.write_at(b, base_ts + 3_000_000).await.unwrap();
        }
        let defs_before = fs::metadata(dir.path().join("series.log")).unwrap().len();
        assert!(
            defs_before >= 128 * 1024,
            "expected >= 128 KiB pre-compaction series.log, got {defs_before}"
        );
        db.checkpoint().await.unwrap();
        // Wait for single L1 Zstd compaction to complete.
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let o = db.overview();
                if o.merges > 0 && o.merge_pending_bytes == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("L1 Zstd compaction timed out");
        let defs_after = fs::metadata(dir.path().join("series.log")).unwrap().len();
        assert!(
            defs_after < defs_before,
            "explicit checkpoint must compact series.log: before={defs_before}, after={defs_after}"
        );
        let snap = db.snapshot();
        assert_eq!(snap.state.segments.len(), 1);
        assert!(snap.state.segments[0].is_zstd());
        assert!(
            snap.state.segments[0].pages.len() >= 4,
            "need >= 4 Zstd pages to exercise parallel cold decompression"
        );
    }

    // 2. Reopen cold (empty Blocks cache) and query ALL 6,000 series to exercise
    //    parallel Rayon Zstd page decompression inside Blocks::visit_pages.
    let reopened = Database::open(cfg.clone()).unwrap();
    assert_eq!(reopened.snapshot().series_count(), total_series as usize);
    let all_ids: Vec<u32> = (0..total_series).collect();
    let mut budget = 256 << 20;
    let spans = reopened
        .snapshot()
        .float_spans(&all_ids, base_ts, base_ts + 3_000_000, &mut budget, || {
            Ok(())
        })
        .unwrap();
    assert_eq!(spans.len(), total_series as usize);
    assert!(reopened.stats().query_block_misses.load(Relaxed) >= 4);
    for (s, slot) in spans.iter().enumerate() {
        let sp = slot.as_ref().unwrap();
        assert_eq!(sp.len(), 120);
        let h0 = ((s as u64).wrapping_mul(6364136223846793005)) % 100_000;
        let h_last = ((s as u64).wrapping_mul(6364136223846793005)
            ^ 119u64.wrapping_mul(1442695040888963407))
            % 100_000;
        assert_eq!(sp.word(0), ((h0 as f64) / 100.0).to_bits());
        assert_eq!(sp.word(119), ((h_last as f64) / 100.0).to_bits());
    }

    // 3. Append a brand-new series after series.log compaction, reopen, and verify durability.
    let mut b_new = Batch::default();
    let k_new = b_new
        .key(&mut [(NAME, "post_compact_metric"), ("id", "new-1")])
        .unwrap();
    b_new
        .push(k_new, SampleRef::float(base_ts + 2_000_000, 42.5))
        .unwrap();
    reopened.write_at(b_new, base_ts + 3_000_000).await.unwrap();
    drop(reopened);

    let reopened2 = Database::open(cfg).unwrap();
    assert_eq!(
        reopened2.snapshot().series_count(),
        total_series as usize + 1
    );
    let last_id = total_series;
    let rows = reopened2
        .snapshot()
        .raw(&[last_id], base_ts, base_ts + 3_000_000)
        .unwrap();
    assert_eq!(rows[0].len(), 1);
    assert_eq!(rows[0][0].value(), 42.5);
}

#[tokio::test]
async fn zmps0003_catalog_snapshot_fast_open_compaction_tail_and_corruption_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        wal: WalMode::Async,
        expected_series: 10_000,
        ..Default::default()
    };
    let base_ts = 1_700_000_000_000i64;
    let indexed_series = 5_000u32;
    let tail_series = 250u32;
    let meta = crate::model::Metadata {
        kind: crate::model::MetricKind::Counter,
        help: "high-card requests".into(),
        unit: "1".into(),
    };

    // 1. Write 5,000 series across small batches + metadata, then explicit checkpoint
    //    (which compacts series.log first and then writes ZMPS0003 with CatalogSnapshot!).
    {
        let db = Database::open(cfg.clone()).unwrap();
        let mut s = 0u32;
        while s < indexed_series {
            let mut b = Batch::default();
            if s == 0 {
                b.metadata
                    .insert("snap_requests_total".into(), meta.clone());
            }
            for _ in 0..2 {
                if s >= indexed_series {
                    break;
                }
                let svc = format!("svc-{:02}", s % 16);
                let host = format!(
                    "node-prod-us-east-1-{s:06}-x{:04x}",
                    s.wrapping_mul(40503) & 0xffff
                );
                let k = b
                    .key(&mut [
                        (NAME, "snap_requests_total"),
                        ("service", &svc),
                        ("instance", &host),
                    ])
                    .unwrap();
                b.push(k, SampleRef::float(base_ts, s as f64)).unwrap();
                s += 1;
            }
            db.write_at(b, base_ts + 60_000).await.unwrap();
        }
        db.checkpoint().await.unwrap();

        // Append 250 trailing unindexed series + updated metadata (NO checkpoint!)
        // to test fast CatalogSnapshot restore + tail replay in dictionary::open.
        let mut b_tail = Batch::default();
        for t in 0..tail_series {
            let id = indexed_series + t;
            let host = format!("tail-node-{id:06}");
            let k = b_tail
                .key(&mut [
                    (NAME, "snap_requests_total"),
                    ("service", "svc-tail"),
                    ("instance", &host),
                ])
                .unwrap();
            b_tail
                .push(k, SampleRef::float(base_ts + 15_000, id as f64))
                .unwrap();
        }
        db.write_at(b_tail, base_ts + 60_000).await.unwrap();
    }

    // Confirm postings.idx exists and carries ZMPS0003 CatalogSnapshot.
    let idx_path = dir.path().join("postings.idx");
    let idx_bytes = fs::read(&idx_path).unwrap();
    let img = crate::catalog::IndexImage::open(&idx_path).expect("postings.idx must open");
    assert!(img.has_catalog_snapshot());
    assert_eq!(img.through, indexed_series as usize);
    drop(img);

    // 2. Fast cold open using CatalogSnapshot + tail replay!
    let expected_crc = {
        let reopened = Database::open(cfg.clone()).unwrap();
        assert_eq!(
            reopened.catalog(|c| c.indexed_on_open()),
            indexed_series as usize,
            "fast open must restore CatalogSnapshot through indexed_series"
        );
        assert_eq!(
            reopened.snapshot().series_count(),
            (indexed_series + tail_series) as usize
        );
        assert_eq!(
            reopened.snapshot().metadata().get("snap_requests_total"),
            Some(&meta)
        );
        // Verify trigram/exact/regex queries over both snapshot (lazy mmap) and tail series!
        let tail_hits = reopened.snapshot().matching(&[crate::catalog::Matcher {
            name: "service".into(),
            op: 0,
            value: "svc-tail".into(),
        }
        .compile()
        .unwrap()]);
        assert_eq!(tail_hits.len(), tail_series as usize);
        let regex_hits = reopened.snapshot().matching(&[crate::catalog::Matcher {
            name: "instance".into(),
            op: 2,
            value: ".*004999.*".into(),
        }
        .compile()
        .unwrap()]);
        assert_eq!(regex_hits, vec![4999]);
        // Duplicate check on a snapshot series must still recognize the existing ID!
        let mut dup = Batch::default();
        let host0 = format!("node-prod-us-east-1-{:06}-x{:04x}", 0u32, 0u32);
        let k0 = dup
            .key(&mut [
                (NAME, "snap_requests_total"),
                ("service", "svc-00"),
                ("instance", &host0),
            ])
            .unwrap();
        dup.push(k0, SampleRef::float(base_ts + 30_000, 99.0))
            .unwrap();
        reopened.write_at(dup, base_ts + 60_000).await.unwrap();
        assert_eq!(
            reopened.snapshot().series_count(),
            (indexed_series + tail_series) as usize,
            "existing snapshot series must deduplicate instead of allocating a new SeriesId"
        );
        reopened.catalog(|c| c.key_crc_digest())
    };

    // 3. Corrupt postings.idx -> clean deterministic fallback to full series.log replay with identical key_crc!
    let mut corrupt = idx_bytes.clone();
    let mid = corrupt.len() / 2;
    corrupt[mid] ^= 0xff;
    fs::write(&idx_path, &corrupt).unwrap();
    {
        let fallback = Database::open(cfg.clone()).unwrap();
        assert_eq!(fallback.catalog(|c| c.indexed_on_open()), 0);
        assert_eq!(
            fallback.snapshot().series_count(),
            (indexed_series + tail_series) as usize
        );
        assert_eq!(fallback.catalog(|c| c.key_crc_digest()), expected_crc);
        assert_eq!(
            fallback.snapshot().metadata().get("snap_requests_total"),
            Some(&meta)
        );
    }

    // 4. Valid postings.idx with mismatched prefix_crc (foreign DB) -> clean fallback!
    let other_dir = tempfile::tempdir().unwrap();
    let other_cfg = Config {
        data_dir: other_dir.path().into(),
        ..Default::default()
    };
    {
        let other = Database::open(other_cfg).unwrap();
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "foreign_metric"), ("a", "b")]).unwrap();
        b.push(k, SampleRef::float(base_ts, 1.0)).unwrap();
        other.write_at(b, base_ts + 60_000).await.unwrap();
        other.checkpoint().await.unwrap();
    }
    fs::copy(other_dir.path().join("postings.idx"), &idx_path).unwrap();
    {
        let fallback2 = Database::open(cfg).unwrap();
        assert_eq!(fallback2.catalog(|c| c.indexed_on_open()), 0);
        assert_eq!(
            fallback2.snapshot().series_count(),
            (indexed_series + tail_series) as usize
        );
        assert_eq!(fallback2.catalog(|c| c.key_crc_digest()), expected_crc);
    }
}

#[test]
#[ignore = "cold-open timing probe for high-cardinality ZMPS0003 CatalogSnapshot startup"]
fn bench_zmps0003_highcard_cold_open_timing() {
    let dir = tempfile::tempdir().unwrap();
    let n = 1_140_000usize;
    let mut cat = crate::catalog::Catalog::with_capacity(n);
    let mut log = journal::Journal::new(dir.path(), "series.log", journal::SERIES).unwrap();
    let mut slab = Vec::with_capacity(4 << 20);
    let mut kbuf = Vec::with_capacity(256);
    for i in 0..n {
        let metric = if i < 300_000 {
            "uhc_client_requests_total"
        } else {
            "ephemeral_job_duration_seconds"
        };
        let svc = format!("svc-{:02}", i % 20);
        let id_val = format!("id-{i:08x}");
        kbuf.clear();
        crate::model::encode_key(
            &mut [
                (NAME, metric),
                ("cluster", "prod-us-east-1"),
                ("env", "prod"),
                ("service", &svc),
                ("client_id", &id_val),
            ],
            &mut kbuf,
        )
        .unwrap();
        cat.insert(crate::model::fingerprint(&kbuf), &kbuf).unwrap();
        dictionary::define(&mut slab, &kbuf);
        if slab.len() >= (4 << 20) - 512 {
            dictionary::append(&mut log, &slab, true).unwrap();
            slab.clear();
        }
    }
    if !slab.is_empty() {
        dictionary::append(&mut log, &slab, true).unwrap();
    }
    log.sync().unwrap();
    let series_log_bytes = log.length;
    drop(log);
    let img = cat.index_image().unwrap().unwrap();
    let idx_bytes = img.bytes.len();
    fs::write(dir.path().join("postings.idx"), &img.bytes).unwrap();
    let expected_crc = cat.key_crc_digest();
    drop(cat);

    let start = std::time::Instant::now();
    let (reopened, _) = dictionary::open(dir.path(), n, false, false, None).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(reopened.len(), n);
    assert_eq!(reopened.indexed_on_open(), n);
    assert_eq!(reopened.key_crc_digest(), expected_crc);
    eprintln!(
        "highcard-1.14m dictionary::open (ZMPS0003 CatalogSnapshot): {:.2} ms (series.log={:.1} MiB, postings.idx={:.1} MiB)",
        elapsed.as_secs_f64() * 1000.0,
        series_log_bytes as f64 / 1048576.0,
        idx_bytes as f64 / 1048576.0,
    );
}

static IO_URING_TEST_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

struct RestoreIoEngine;
impl Drop for RestoreIoEngine {
    fn drop(&mut self) {
        let _ = crate::io_uring::configure(crate::io_uring::IoEngine::Auto);
    }
}

#[tokio::test]
async fn io_uring_double_buffered_read_pipeline_verify_and_journal_recovery_parity() {
    let _lock = IO_URING_TEST_LOCK.lock().await;
    let _restore = RestoreIoEngine;
    let uring_supported = crate::io_uring::configure(crate::io_uring::IoEngine::Uring).is_ok();
    #[cfg(target_os = "linux")]
    if uring_supported {
        assert!(crate::io_uring::is_active());
    }

    // 1. Build a multi-wave > 4.5 MiB local segment (high-entropy values so pages stay ~128 KiB
    //    even after LZ4 compression, yielding >= 36 pages spanning > 4.5 MiB on disk).
    let dir = tempfile::tempdir().unwrap();
    let base_ts = 1_700_000_000_000i64;
    let total_series = 512u32;
    let pts_per_series = 1400i64;
    let part = segment::generate(dir.path(), "uring-multiwave.zms".into(), 0, |out| {
        for sid in 0..total_series {
            let pts: Vec<_> = (0..pts_per_series)
                .map(|k| {
                    let mut x = (sid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                        ^ (k as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    x ^= x >> 30;
                    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    x ^= x >> 27;
                    let val = f64::from_bits(0x3ff0_0000_0000_0000 | (x & 0x000f_ffff_ffff_ffff));
                    SampleRef::float(base_ts + k * 15_000, val)
                })
                .collect();
            out.add(sid, &pts)?;
        }
        Ok(())
    })
    .unwrap();
    let seg = segment::Segment::open(dir.path(), part).unwrap();
    assert!(
        seg.part.size > 4 * 1024 * 1024,
        "segment must exceed 4 MiB to exercise multi-wave double buffering, got {}",
        seg.part.size
    );
    assert!(
        seg.pages.len() >= 24,
        "expected >= 24 pages, got {}",
        seg.pages.len()
    );

    let all_ids: Vec<u32> = (0..total_series).collect();
    // Pick scattered series spanning >= 6 non-adjacent pages (gaps > 64 KiB) to test multi-span waves.
    let scattered_ids: Vec<u32> = seg
        .pages
        .iter()
        .step_by(3)
        .map(|p| p.first)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    assert!(scattered_ids.len() >= 6);

    // Helper that exercises Blocks::visit_pages (cold full scan, mixed warm/cold scattered scan,
    // visit_pages_seq), Segment::walk_coalesced, and Segment::verify, returning digests & buffers.
    let run_segment_suite = |seg: &segment::Segment| -> (
        Vec<u64>,
        Vec<u64>,
        Vec<Vec<crate::model::Point>>,
        usize,
        usize,
    ) {
        let stats = Stats::default();
        let blocks = segment::cache::Blocks::new(64);
        let mut buf = segment::Buffers::default();

        // A. Cold full scan via Blocks::visit_pages (> 4.5 MiB -> Wave 0 + Wave 1 + Wave 2+).
        let mut full_order = Vec::new();
        blocks
            .visit_pages(
                seg,
                &all_ids,
                (i64::MIN, i64::MAX),
                &mut buf,
                &stats,
                &|| Ok(()),
                true,
                |page, idx, _ks, ks_len| {
                    full_order.push(idx.offset ^ ((page.raw.len() as u64) << 16) ^ (ks_len as u64));
                    Ok(())
                },
            )
            .unwrap();
        let cap_a = buf.io_buf.capacity();
        let cap_b = buf.io_buf_next.capacity();

        // B. Mixed warm/cold scattered scan on a fresh cache where every 2nd scattered page is pre-warmed.
        let mixed_blocks = segment::cache::Blocks::new(64);
        let warm_ids: Vec<u32> = scattered_ids.iter().step_by(2).copied().collect();
        mixed_blocks
            .visit_pages(
                seg,
                &warm_ids,
                (i64::MIN, i64::MAX),
                &mut buf,
                &stats,
                &|| Ok(()),
                true,
                |_page, _idx, _ks, _ks_len| Ok(()),
            )
            .unwrap();
        let mut mixed_order = Vec::new();
        mixed_blocks
            .visit_pages(
                seg,
                &scattered_ids,
                (i64::MIN, i64::MAX),
                &mut buf,
                &stats,
                &|| Ok(()),
                true,
                |page, idx, _ks, ks_len| {
                    mixed_order
                        .push(idx.offset ^ ((page.raw.len() as u64) << 16) ^ (ks_len as u64));
                    Ok(())
                },
            )
            .unwrap();

        // C. Strictly sequential visit_pages parity on a cold cache.
        let seq_blocks = segment::cache::Blocks::new(64);
        let mut seq_order = Vec::new();
        seq_blocks
            .visit_pages(
                seg,
                &all_ids,
                (i64::MIN, i64::MAX),
                &mut buf,
                &stats,
                &|| Ok(()),
                false,
                |page, idx, _ks, ks_len| {
                    seq_order.push(idx.offset ^ ((page.raw.len() as u64) << 16) ^ (ks_len as u64));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(seq_order, full_order);

        // D. Uncached double-buffered walk_coalesced (via collect) over full + scattered scans.
        let mut rows = vec![Vec::new(); scattered_ids.len()];
        seg.collect(&scattered_ids, i64::MIN, i64::MAX, &mut rows, &mut buf)
            .unwrap();
        let mut full_rows = vec![Vec::new(); all_ids.len()];
        seg.collect(&all_ids, i64::MIN, i64::MAX, &mut full_rows, &mut buf)
            .unwrap();
        for (k, &sid) in scattered_ids.iter().enumerate() {
            assert_eq!(rows[k], full_rows[sid as usize]);
            assert_eq!(rows[k].len(), pts_per_series as usize);
        }

        // E. Segment::verify (pipelined io_uring + Rayon CRC32).
        let mut vbuf = Vec::new();
        seg.verify(&mut vbuf).unwrap();

        (full_order, mixed_order, rows, cap_a, cap_b)
    };

    // 2. Run under Uring and verify live io_uring telemetry + cancellation safety + generate_windows.
    let m_before = crate::io_uring::metrics();
    let (uring_full, uring_mixed, uring_rows, cap_a, cap_b) = run_segment_suite(&seg);
    let m_after_seg = crate::io_uring::metrics();
    if uring_supported {
        assert!(
            cap_a > 0 && cap_b > 0,
            "double-buffered slabs must be retained"
        );
        let reads = m_after_seg.read_ops - m_before.read_ops;
        let read_bytes = m_after_seg.read_bytes - m_before.read_bytes;
        let subs = m_after_seg.submissions - m_before.submissions;
        let enters = m_after_seg.enters - m_before.enters;
        assert!(reads > 0, "expected io_uring read_ops > 0, got {reads}");
        assert!(
            read_bytes >= seg.part.size,
            "expected io_uring read_bytes >= {}, got {read_bytes}",
            seg.part.size
        );
        assert!(
            subs > enters,
            "expected batched io_uring submissions ({subs}) > enters ({enters})"
        );
    }

    // Verify early cancellation mid-wave safely drains in-flight PipelinedRead without leaking/panicking.
    {
        let cancel_blocks = segment::cache::Blocks::new(64);
        let cancel_stats = Stats::default();
        let mut cancel_buf = segment::Buffers::default();
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let err = cancel_blocks.visit_pages(
            &seg,
            &all_ids,
            (i64::MIN, i64::MAX),
            &mut cancel_buf,
            &cancel_stats,
            &|| {
                if checks.fetch_add(1, Relaxed) >= 1 {
                    anyhow::bail!("cancelled mid-wave");
                }
                Ok(())
            },
            true,
            |_page, _idx, _ks, _ks_len| Ok(()),
        );
        assert!(err.is_err());
        // Subsequent full scan on the same thread & Buffers must still succeed cleanly.
        let mut check_rows = vec![Vec::new(); scattered_ids.len()];
        seg.collect(
            &scattered_ids,
            i64::MIN,
            i64::MAX,
            &mut check_rows,
            &mut cancel_buf,
        )
        .unwrap();
        assert_eq!(check_rows, uring_rows);
    }

    // 3. Test generate_windows concurrent fsync_batch across 4 non-empty window files.
    {
        let m0 = crate::io_uring::metrics();
        let names: Vec<String> = (0..4).map(|i| format!("win-{i}.zms")).collect();
        let pts = [
            SampleRef::float(base_ts, 1.0),
            SampleRef::float(base_ts + 1000, 2.0),
        ];
        let parts = segment::generate_windows(dir.path(), &names, 0, |builders| {
            for (idx, b) in builders.iter_mut().enumerate() {
                b.add(idx as u32, &pts)?;
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(parts.len(), 4);
        let m1 = crate::io_uring::metrics();
        if uring_supported {
            let fsyncs = m1.fsync_ops - m0.fsync_ops;
            let subs = m1.submissions - m0.submissions;
            let enters = m1.enters - m0.enters;
            assert!(fsyncs >= 4, "expected >= 4 batched fsync ops, got {fsyncs}");
            assert!(
                subs > enters,
                "expected 4 window fsyncs batched into fewer enters: subs={subs}, enters={enters}"
            );
        }
    }

    // 4. Test Journal::recover_bound_batched & recover_bound (> 5 MiB file -> 4 MiB pipelined chunks)
    //    with active-tail truncation parity between Uring and Posix.
    let jpath = dir.path().join("pipelined.log");
    let frame_count = 80usize;
    let payload_len = 72 * 1024usize;
    let expected_frames: Vec<Vec<u8>> = (0..frame_count)
        .map(|i| {
            let mut v = vec![0u8; payload_len];
            for (pos, byte) in v.iter_mut().enumerate() {
                *byte = ((i * 31 + pos * 17) & 0xff) as u8;
            }
            v
        })
        .collect();
    {
        let mut j = journal::Journal::new(dir.path(), "pipelined.log", journal::SERIES).unwrap();
        for f in &expected_frames {
            j.append(f).unwrap();
        }
        j.sync().unwrap();
        assert!(
            j.length > 5 * 1024 * 1024,
            "journal must exceed 4 MiB chunk to test pipelined multi-chunk recovery"
        );
    }

    let m_j0 = crate::io_uring::metrics();
    let mut uring_batched = Vec::new();
    let j_u = journal::Journal::recover_bound_batched(
        &jpath,
        journal::SERIES,
        None,
        false,
        512 * 1024,
        |batch| {
            for frame in batch {
                assert_eq!(crc32fast::hash(&frame.data), frame.crc);
                uring_batched.push(frame.data);
            }
            Ok(())
        },
    )
    .unwrap();
    let m_j1 = crate::io_uring::metrics();
    assert_eq!(j_u.frames as usize, frame_count);
    assert_eq!(uring_batched, expected_frames);
    if uring_supported {
        assert!(
            m_j1.read_ops > m_j0.read_ops,
            "expected io_uring pipelined reads during recover_bound_batched"
        );
    }
    let mut uring_seq = Vec::new();
    journal::Journal::recover_bound(&jpath, journal::SERIES, None, false, |d| {
        uring_seq.push(d.to_vec());
        Ok(())
    })
    .unwrap();
    assert_eq!(uring_seq, expected_frames);

    // Verify active-tail truncation under io_uring pipelined recovery (> 4 MiB file + torn tail).
    let safe_len = j_u.length;
    drop(j_u);
    {
        let f = std::fs::OpenOptions::new()
            .append(true)
            .open(&jpath)
            .unwrap();
        // Write a partial valid-looking frame header/body tail that must be discarded when active=true.
        let mut tail_j =
            journal::Journal::recover_bound(&jpath, journal::SERIES, None, true, |_| Ok(()))
                .unwrap();
        tail_j.append(b"torn-active-tail-payload").unwrap();
        let full_with_tail = tail_j.length;
        drop(tail_j);
        f.set_len(full_with_tail - 5).unwrap();
    }
    assert!(
        journal::Journal::recover_bound_batched(
            &jpath,
            journal::SERIES,
            None,
            false,
            512 * 1024,
            |_| Ok(())
        )
        .is_err(),
        "sealed recovery must reject torn tail"
    );
    let mut active_uring = Vec::new();
    let j_trimmed = journal::Journal::recover_bound_batched(
        &jpath,
        journal::SERIES,
        None,
        true,
        512 * 1024,
        |batch| {
            for frame in batch {
                assert_eq!(crc32fast::hash(&frame.data), frame.crc);
                active_uring.push(frame.data);
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(j_trimmed.length, safe_len);
    assert_eq!(active_uring, expected_frames);
    drop(j_trimmed);

    // 5. Switch to Posix and verify bit-exact parity across all read & recovery paths.
    crate::io_uring::configure(crate::io_uring::IoEngine::Posix).unwrap();
    assert!(!crate::io_uring::is_active());
    let (posix_full, posix_mixed, posix_rows, _, _) = run_segment_suite(&seg);
    let mut posix_batched = Vec::new();
    journal::Journal::recover_bound_batched(
        &jpath,
        journal::SERIES,
        None,
        false,
        512 * 1024,
        |batch| {
            for frame in batch {
                assert_eq!(crc32fast::hash(&frame.data), frame.crc);
                posix_batched.push(frame.data);
            }
            Ok(())
        },
    )
    .unwrap();
    assert!(!crate::io_uring::is_active());
    assert_eq!(uring_full, posix_full);
    assert_eq!(uring_mixed, posix_mixed);
    assert_eq!(uring_rows, posix_rows);
    assert_eq!(uring_batched, posix_batched);
}

#[tokio::test]
async fn io_uring_linked_sync_wal_defs_commits_and_async_flush_one() {
    let _lock = IO_URING_TEST_LOCK.lock().await;
    let _restore = RestoreIoEngine;
    let uring_supported = crate::io_uring::configure(crate::io_uring::IoEngine::Uring).is_ok();
    let base_ts = 1_700_000_000_000i64;

    // 1. WalMode::Sync: linked 4-op (defs -> fdatasync -> wal -> fdatasync), steady-state 2-op
    //    (wal -> fdatasync), and definitions-only (defs -> fdatasync) commits + exact reopen.
    let sync_dir = tempfile::tempdir().unwrap();
    let sync_cfg = Config {
        data_dir: sync_dir.path().into(),
        wal: WalMode::Sync,
        expected_series: 128,
        ..Default::default()
    };
    let series_count = 50u32;
    let meta = crate::model::Metadata {
        kind: crate::model::MetricKind::Counter,
        help: "linked uring sync test".into(),
        unit: "1".into(),
    };
    {
        let db = Database::open(sync_cfg.clone()).unwrap();

        // A. New series + points -> 4-op IOSQE_IO_LINK chain in ONE io_uring_enter.
        let m0 = crate::io_uring::metrics();
        let mut b0 = Batch::default();
        for s in 0..series_count {
            let host = format!("sync-host-{s:03}");
            let k = b0
                .key(&mut [(NAME, "uring_sync_total"), ("host", &host)])
                .unwrap();
            b0.push(k, SampleRef::float(base_ts, s as f64)).unwrap();
        }
        let out0 = db.write_at(b0, base_ts + 60_000).await.unwrap();
        assert_eq!(out0.inserted, series_count as usize);
        let m1 = crate::io_uring::metrics();
        if uring_supported {
            let writes = m1.write_ops - m0.write_ops;
            let fsyncs = m1.fsync_ops - m0.fsync_ops;
            let subs = m1.submissions - m0.submissions;
            let enters = m1.enters - m0.enters;
            assert!(
                writes >= 2,
                "expected >= 2 write ops (defs+wal), got {writes}"
            );
            assert!(
                fsyncs >= 2,
                "expected >= 2 fsync ops (defs+wal), got {fsyncs}"
            );
            assert!(
                subs > enters,
                "expected 4-op linked defs+wal chain in fewer enters: subs={subs}, enters={enters}"
            );
        }

        // B. Steady-state WAL-only commits -> 2-op IOSQE_IO_LINK chain per commit.
        let m2 = crate::io_uring::metrics();
        for step in 1..=5i64 {
            let mut b = Batch::default();
            for s in 0..series_count {
                let host = format!("sync-host-{s:03}");
                let k = b
                    .key(&mut [(NAME, "uring_sync_total"), ("host", &host)])
                    .unwrap();
                b.push(
                    k,
                    SampleRef::float(base_ts + step * 15_000, (s as f64) + (step as f64)),
                )
                .unwrap();
            }
            let out = db.write_at(b, base_ts + 120_000).await.unwrap();
            assert_eq!(out.inserted, series_count as usize);
        }
        let m3 = crate::io_uring::metrics();
        if uring_supported {
            let writes = m3.write_ops - m2.write_ops;
            let fsyncs = m3.fsync_ops - m2.fsync_ops;
            let subs = m3.submissions - m2.submissions;
            let enters = m3.enters - m2.enters;
            assert!(writes >= 5, "expected >= 5 WAL write ops, got {writes}");
            assert!(fsyncs >= 5, "expected >= 5 WAL fsync ops, got {fsyncs}");
            assert!(
                subs > enters,
                "expected 2-op linked WAL write+fdatasync: subs={subs}, enters={enters}"
            );
        }

        // C. Metadata-only commit (definitions present, zero points) -> defs.append_and_sync.
        let mut bm = Batch::default();
        bm.metadata.insert("uring_sync_total".into(), meta.clone());
        let outm = db.write_at(bm, base_ts + 120_000).await.unwrap();
        assert_eq!(outm.inserted, 0);
    }

    // Reopen under Posix AND Uring and verify exact recovery of all 50 series x 6 points + metadata.
    for engine in [
        crate::io_uring::IoEngine::Posix,
        crate::io_uring::IoEngine::Auto,
    ] {
        crate::io_uring::configure(engine).unwrap();
        let reopened = Database::open(sync_cfg.clone()).unwrap();
        assert_eq!(reopened.snapshot().series_count(), series_count as usize);
        assert_eq!(
            reopened.snapshot().metadata().get("uring_sync_total"),
            Some(&meta)
        );
        let ids: Vec<u32> = (0..series_count).collect();
        let rows = reopened
            .snapshot()
            .raw(&ids, base_ts, base_ts + 120_000)
            .unwrap();
        for (s, row) in rows.iter().enumerate() {
            assert_eq!(row.len(), 6);
            for (step, p) in row.iter().enumerate() {
                assert_eq!(p.ts, base_ts + (step as i64) * 15_000);
                assert_eq!(p.value(), (s as f64) + (step as f64));
            }
        }
    }

    // 2. WalMode::Async periodic `flush_one`: ordered defs -> wal fdatasync pair in ONE enter.
    if uring_supported {
        crate::io_uring::configure(crate::io_uring::IoEngine::Uring).unwrap();
    }
    let async_dir = tempfile::tempdir().unwrap();
    let async_cfg = Config {
        data_dir: async_dir.path().into(),
        wal: WalMode::Async,
        flush_interval: Duration::from_millis(20),
        expected_series: 64,
        ..Default::default()
    };
    {
        let db = Database::open(async_cfg.clone()).unwrap();
        let m0 = crate::io_uring::metrics();
        let mut b = Batch::default();
        for s in 0..16u32 {
            let host = format!("async-host-{s:02}");
            let k = b
                .key(&mut [(NAME, "uring_async_total"), ("host", &host)])
                .unwrap();
            b.push(k, SampleRef::float(base_ts, (s as f64) * 2.0))
                .unwrap();
        }
        db.write_at(b, base_ts + 60_000).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if db.stats().durable.load(Relaxed) >= 16
                    && db.stats().defs_durable.load(Relaxed) > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("periodic async flush timed out");
        let m1 = crate::io_uring::metrics();
        if uring_supported {
            let fsyncs = m1.fsync_ops - m0.fsync_ops;
            let subs = m1.submissions - m0.submissions;
            let enters = m1.enters - m0.enters;
            assert!(
                fsyncs >= 2,
                "expected periodic ordered pair fdatasync >= 2 ops, got {fsyncs}"
            );
            assert!(
                subs > enters,
                "expected ordered pair fdatasync in 1 enter: subs={subs}, enters={enters}"
            );
        }
    }
    let reopened_async = Database::open(async_cfg).unwrap();
    assert_eq!(reopened_async.snapshot().series_count(), 16);
    let rows = reopened_async
        .snapshot()
        .raw(&(0..16).collect::<Vec<_>>(), base_ts, base_ts + 60_000)
        .unwrap();
    for (s, row) in rows.iter().enumerate() {
        assert_eq!(row.len(), 1);
        assert_eq!(row[0].value(), (s as f64) * 2.0);
    }
}

#[tokio::test]
async fn min2_byte_budgeted_pages_and_standard_overflow_preserve_exact_parity() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 256,
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;
    let mut expected: Vec<Vec<(i64, u64)>> = Vec::new();
    {
        let mut b = Batch::default();
        // 1. 64-point constant regular series (18 B <= 512 B => MIN2 page).
        for s in 0..16u32 {
            let lbl = format!("const-{s:02}");
            let k = b.key(&mut [(NAME, "min2_parity"), ("kind", &lbl)]).unwrap();
            let mut pts = Vec::new();
            for p in 0..64i64 {
                let ts = base_ts + p * 15_000;
                let v = (s as f64) * 10.0 + 1.0;
                b.push(k, SampleRef::float(ts, v)).unwrap();
                pts.push((ts, v.to_bits()));
            }
            expected.push(pts);
        }
        // 2. 62-point varying regular series (506 B <= 512 B => MIN2 page).
        for s in 0..16u32 {
            let lbl = format!("vary62-{s:02}");
            let k = b.key(&mut [(NAME, "min2_parity"), ("kind", &lbl)]).unwrap();
            let mut pts = Vec::new();
            for p in 0..62i64 {
                let ts = base_ts + p * 15_000;
                let v = (s as f64) + (p as f64) * 0.125;
                b.push(k, SampleRef::float(ts, v)).unwrap();
                pts.push((ts, v.to_bits()));
            }
            expected.push(pts);
        }
        // 3. 64-point varying regular series (522 B > 512 B => Standard page even though n <= 64).
        for s in 0..16u32 {
            let lbl = format!("over512-{s:02}");
            let k = b.key(&mut [(NAME, "min2_parity"), ("kind", &lbl)]).unwrap();
            let mut pts = Vec::new();
            for p in 0..64i64 {
                let ts = base_ts + p * 15_000;
                let v = (s as f64) * 3.0 + (p as f64) * 0.75;
                b.push(k, SampleRef::float(ts, v)).unwrap();
                pts.push((ts, v.to_bits()));
            }
            expected.push(pts);
        }
        db.write_at(b, base_ts + 2_000_000).await.unwrap();
    }
    db.checkpoint().await.unwrap();
    drop(db);

    let reopened = Database::open(cfg).unwrap();
    let snap = reopened.snapshot();
    assert_eq!(snap.series_count(), 48);
    let ids: Vec<u32> = (0..48).collect();
    let rows = snap
        .query_rows(&ids, base_ts, base_ts + 2_000_000, 16 << 20, || Ok(()))
        .unwrap();
    let mut budget = 16 << 20;
    let spans = snap
        .float_spans(&ids, base_ts, base_ts + 2_000_000, &mut budget, || Ok(()))
        .unwrap();
    for (idx, want) in expected.iter().enumerate() {
        match &rows[idx] {
            Selected::Plain(got) => {
                let pairs: Vec<(i64, u64)> = got.iter().map(|&[t, b]| (t as i64, b)).collect();
                assert_eq!(&pairs, want, "query_rows parity mismatch on series {idx}");
            }
            Selected::Detailed(_) => panic!("expected plain float rows"),
        }
        let sp = spans[idx].as_ref().expect("span present");
        assert_eq!(sp.len(), want.len());
    }
}

#[tokio::test]
async fn exemplars_end_to_end_remote_write_otlp_hot_reload_and_restart_persistence() {
    use crate::{
        catalog::Matcher,
        config::{ExemplarConfig, ExemplarMode},
        ingest::{otlp, remote},
        wire,
    };
    use opentelemetry_proto::tonic::{
        common::v1::{AnyValue, KeyValue, any_value},
        metrics::v1::{
            Exemplar as OtlpExemplar, Gauge, Metric, NumberDataPoint, ResourceMetrics,
            ScopeMetrics, exemplar as otlp_exemplar, metric::Data, number_data_point,
        },
    };
    use prost::Message;

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 64,
        ..Default::default()
    };
    assert_eq!(cfg.exemplars.mode, ExemplarMode::Store);
    let now = super::super::now_ms();
    let base_ts = now - 60_000;

    {
        let db = Database::open(cfg.clone()).unwrap();

        // 1. Remote Write v1 with exemplars (Store mode by default — never 400!).
        let rw1 = wire::WriteRequest {
            timeseries: vec![wire::TimeSeries {
                labels: vec![
                    wire::Label {
                        name: NAME.into(),
                        value: "http_duration_seconds".into(),
                    },
                    wire::Label {
                        name: "service".into(),
                        value: "checkout".into(),
                    },
                ],
                samples: vec![wire::Sample {
                    value: 0.42,
                    timestamp: base_ts,
                    ..Default::default()
                }],
                exemplars: vec![wire::Exemplar {
                    labels: vec![
                        wire::Label {
                            name: "trace_id".into(),
                            value: "tr-v1-001".into(),
                        },
                        wire::Label {
                            name: "span_id".into(),
                            value: "sp-v1-001".into(),
                        },
                    ],
                    value: 0.42,
                    timestamp: base_ts + 50,
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let out1 = remote::write_protobuf(&db, &rw1, remote::Version::V1, now)
            .await
            .unwrap();
        assert_eq!(out1.inserted, 1);
        assert_eq!(out1.exemplars_written, 1);

        // 2. Remote Write v2 with symbol-referenced exemplars.
        let rw2 = wire::WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "http_duration_seconds".into(),
                "service".into(),
                "payments".into(),
                "trace_id".into(),
                "tr-v2-002".into(),
            ],
            timeseries: vec![wire::TimeSeriesV2 {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![wire::Sample {
                    value: 0.88,
                    timestamp: base_ts + 1_000,
                    ..Default::default()
                }],
                exemplars: vec![wire::ExemplarV2 {
                    labels_refs: vec![5, 6],
                    value: 0.88,
                    timestamp: base_ts + 1_050,
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        let compressed = snap::raw::Encoder::new().compress_vec(&rw2).unwrap();
        let out2 = remote::write_remote(&db, &compressed, remote::Version::V2, 1 << 20, now)
            .await
            .unwrap();
        assert_eq!(out2.inserted, 1);
        assert_eq!(out2.exemplars_written, 1);

        // 3. OTLP submit with exemplar (trace_id, span_id, filtered_attributes).
        let otlp_req = otlp::Request {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "otlp_latency".into(),
                        data: Some(Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                attributes: vec![KeyValue {
                                    key: "service".into(),
                                    value: Some(AnyValue {
                                        value: Some(any_value::Value::StringValue("search".into())),
                                    }),
                                    ..Default::default()
                                }],
                                time_unix_nano: ((base_ts + 2_000) as u64) * 1_000_000,
                                value: Some(number_data_point::Value::AsDouble(1.25)),
                                exemplars: vec![OtlpExemplar {
                                    filtered_attributes: vec![KeyValue {
                                        key: "region".into(),
                                        value: Some(AnyValue {
                                            value: Some(any_value::Value::StringValue(
                                                "us-east".into(),
                                            )),
                                        }),
                                        ..Default::default()
                                    }],
                                    time_unix_nano: ((base_ts + 2_100) as u64) * 1_000_000,
                                    trace_id: vec![0x0a, 0x0b, 0x0c, 0x0d],
                                    span_id: vec![0x11, 0x22],
                                    value: Some(otlp_exemplar::Value::AsDouble(1.25)),
                                }],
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
        let otlp_resp = otlp::submit(&db, otlp_req.clone(), 256, now).await.unwrap();
        assert!(otlp_resp.partial_success.is_none());

        // Query exemplars by selector, regex, and limit.
        let snap = db.snapshot();
        let m_all = [Matcher {
            name: "service".into(),
            op: 2,
            value: "checkout|search".into(),
        }];
        let res = snap
            .query_exemplars(
                &[(&m_all[..], |_, v| matches!(v, "checkout" | "search"))],
                base_ts,
                base_ts + 10_000,
                0,
            )
            .unwrap();
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].series_labels["service"], "checkout");
        assert_eq!(res[0].exemplars[0].labels["trace_id"], "tr-v1-001");
        assert_eq!(res[1].series_labels["service"], "search");
        assert_eq!(res[1].exemplars[0].labels["trace_id"], "0a0b0c0d");
        assert_eq!(res[1].exemplars[0].labels["span_id"], "1122");
        assert_eq!(res[1].exemplars[0].labels["region"], "us-east");

        assert_eq!(db.stats().exemplars_ingested.load(Relaxed), 3);
        assert_eq!(db.stats().exemplars_stored.load(Relaxed), 3);
        assert_eq!(db.overview().exemplars_stored, 3);

        // 4. Hot-reload to Drop mode, then Reject mode!
        db.update_exemplar_config(ExemplarConfig {
            mode: ExemplarMode::Drop,
            max_entries: 100,
            retention: Duration::from_secs(3600),
        })
        .unwrap();
        let drop_out = remote::write_protobuf(&db, &rw1, remote::Version::V1, now)
            .await
            .unwrap();
        assert_eq!(drop_out.exemplars_written, 0);
        assert_eq!(db.stats().exemplars_dropped.load(Relaxed), 1);

        db.update_exemplar_config(ExemplarConfig {
            mode: ExemplarMode::Reject,
            max_entries: 100,
            retention: Duration::from_secs(3600),
        })
        .unwrap();
        assert!(
            remote::write_protobuf(&db, &rw1, remote::Version::V1, now)
                .await
                .is_err()
        );
        assert_eq!(db.stats().exemplars_rejected.load(Relaxed), 1);
        // OTLP never rejects valid metric samples even in Reject mode!
        let mut otlp_req2 = otlp_req;
        if let Some(Data::Gauge(ref mut g)) =
            otlp_req2.resource_metrics[0].scope_metrics[0].metrics[0].data
        {
            g.data_points[0].time_unix_nano = ((base_ts + 5_000) as u64) * 1_000_000;
        }
        let otlp_rej_resp = otlp::submit(&db, otlp_req2, 256, now).await.unwrap();
        assert!(otlp_rej_resp.partial_success.is_none());
        assert_eq!(db.stats().exemplars_rejected.load(Relaxed), 2);

        // Switch back to Store and checkpoint to persist exemplars.bin.
        db.update_exemplar_config(ExemplarConfig::default())
            .unwrap();
        db.checkpoint().await.unwrap();
        assert!(dir.path().join("exemplars.bin").exists());
    }

    // 5. Reopen and verify all 3 persisted exemplars survive restart!
    {
        let reopened = Database::open(cfg.clone()).unwrap();
        assert_eq!(reopened.stats().exemplars_stored.load(Relaxed), 3);
        let all = reopened
            .snapshot()
            .query_exemplars::<fn(usize, &str) -> bool>(&[], base_ts, base_ts + 10_000, 0)
            .unwrap();
        assert_eq!(all.len(), 3);
    }

    // 6. Corrupt exemplars.bin must NEVER prevent database startup!
    std::fs::write(dir.path().join("exemplars.bin"), b"ZMEX0001corruptdata").unwrap();
    let recovered = Database::open(cfg).unwrap();
    assert_eq!(recovered.stats().exemplars_stored.load(Relaxed), 0);
}

#[tokio::test]
async fn cardinality_limiter_isolates_runaway_metrics_supports_hot_reload_and_tsdb_status() {
    use crate::config::CardinalityConfig;

    let dir = tempfile::tempdir().unwrap();
    let base_ts = 1_700_000_000_000i64;
    let mut card = CardinalityConfig {
        max_series_per_metric: Some(3),
        max_values_per_label: Some(2),
        max_label_names_per_series: Some(4),
        max_label_value_len: Some(16),
        ..Default::default()
    };
    card.metric_limits.insert("vip_metric".into(), 5);
    card.label_limits.insert("env".into(), 10);

    let cfg = Config {
        data_dir: dir.path().into(),
        expected_series: 64,
        cardinality: card,
        ..Default::default()
    };
    let db = Database::open(cfg).unwrap();

    // 1. CRITICAL ISOLATION: One mixed batch contains:
    //    - 5 new series for `bad_metric` (limit=3 => 3 accepted, 2 rejected on metric limit!)
    //    - 3 new series for `good_metric` (limit=3 => ALL 3 accepted untouched!)
    //    - 4 new series for `vip_metric` (explicit metric_limits override=5 => ALL 4 accepted!)
    //    - 1 series with 5 labels (> max_label_names_per_series=4 => rejected on shape!)
    //    - 1 series with 20-char label value (> max_label_value_len=16 => rejected on shape!)
    //    - 3 new series for `label_burst` with distinct `user_id` values u0, u1, u2
    //      (max_values_per_label=2 => u0, u1 accepted; u2 rejected on label limit!)
    let mut b = Batch::default();
    for i in 0..5 {
        let e = format!("e{i}");
        let k = b.key(&mut [(NAME, "bad_metric"), ("env", &e)]).unwrap();
        b.push(k, SampleRef::float(base_ts, i as f64)).unwrap();
    }
    for i in 0..3 {
        let e = format!("e{i}");
        let k = b.key(&mut [(NAME, "good_metric"), ("env", &e)]).unwrap();
        b.push(k, SampleRef::float(base_ts, 100.0 + i as f64))
            .unwrap();
    }
    for i in 0..4 {
        let e = format!("e{i}");
        let k = b.key(&mut [(NAME, "vip_metric"), ("env", &e)]).unwrap();
        b.push(k, SampleRef::float(base_ts, 200.0 + i as f64))
            .unwrap();
    }
    {
        let k_many = b
            .key(&mut [
                (NAME, "shape_metric"),
                ("a", "1"),
                ("b", "2"),
                ("c", "3"),
                ("d", "4"),
            ])
            .unwrap();
        b.push(k_many, SampleRef::float(base_ts, 1.0)).unwrap();

        let k_long = b
            .key(&mut [(NAME, "shape_metric"), ("env", "01234567890123456789")])
            .unwrap();
        b.push(k_long, SampleRef::float(base_ts, 2.0)).unwrap();
    }
    for i in 0..3 {
        let u = format!("u{i}");
        let k = b
            .key(&mut [(NAME, "label_burst"), ("user_id", &u)])
            .unwrap();
        b.push(k, SampleRef::float(base_ts, i as f64)).unwrap();
    }

    let out = db.write_at(b, base_ts + 60_000).await.unwrap();
    // Accepted: 3 bad_metric + 3 good_metric + 4 vip_metric + 2 label_burst = 12
    // Rejected: 2 bad_metric (metric) + 2 shape_metric (shape) + 1 label_burst (label) = 5
    assert_eq!(out.inserted, 12);
    assert_eq!(out.rejected, 5);
    assert_eq!(db.snapshot().series_count(), 12);
    assert_eq!(db.catalog(|c| c.metric_series_count("bad_metric")), 3);
    assert_eq!(db.catalog(|c| c.metric_series_count("good_metric")), 3);
    assert_eq!(db.catalog(|c| c.metric_series_count("vip_metric")), 4);
    assert_eq!(db.catalog(|c| c.metric_series_count("label_burst")), 2);
    assert_eq!(db.catalog(|c| c.label_value_count("user_id")), 2);

    // 2. Existing already-registered series of `bad_metric` AND `label_burst` MUST continue
    //    accepting new samples even though both limits are saturated!
    let mut b2 = Batch::default();
    let k_existing_bad = b2.key(&mut [(NAME, "bad_metric"), ("env", "e0")]).unwrap();
    b2.push(k_existing_bad, SampleRef::float(base_ts + 15_000, 99.0))
        .unwrap();
    let k_existing_lbl = b2
        .key(&mut [(NAME, "label_burst"), ("user_id", "u0")])
        .unwrap();
    b2.push(k_existing_lbl, SampleRef::float(base_ts + 15_000, 88.0))
        .unwrap();
    // A new series reusing an EXISTING label value `user_id="u0"` (not a new distinct value!)
    // on a metric under its series limit MUST also succeed!
    let k_reuse_val = b2
        .key(&mut [(NAME, "reuse_metric"), ("user_id", "u0")])
        .unwrap();
    b2.push(k_reuse_val, SampleRef::float(base_ts + 15_000, 77.0))
        .unwrap();
    let out2 = db.write_at(b2, base_ts + 60_000).await.unwrap();
    assert_eq!(out2.inserted, 3);
    assert_eq!(out2.rejected, 0);

    // 3. Verify cardinality_status() reports exact counters & top offenders.
    let cstat = db.cardinality_status();
    assert_eq!(cstat.rejected_metric, 2);
    assert_eq!(cstat.rejected_label, 1);
    assert_eq!(cstat.rejected_shape, 2);
    assert_eq!(cstat.rejected_total, 5);
    assert!(
        cstat
            .top_offending_metrics
            .iter()
            .any(|e| e.name == "bad_metric" && e.value == 2)
    );
    assert!(
        cstat
            .top_offending_labels
            .iter()
            .any(|e| e.name == "user_id" && e.value == 1)
    );

    // 4. Hot-reload via update_runtime_config raises limits atomically in-place without restart!
    let mut controls = db.runtime_controls();
    controls.cardinality.max_series_per_metric = Some(10);
    controls.cardinality.max_values_per_label = Some(5);
    controls.query_timeout_ms = 45_000;
    db.update_runtime_config(controls).unwrap();
    assert_eq!(db.runtime_controls().query_timeout_ms, 45_000);

    let mut b3 = Batch::default();
    let k_unblocked_metric = b3.key(&mut [(NAME, "bad_metric"), ("env", "e9")]).unwrap();
    b3.push(k_unblocked_metric, SampleRef::float(base_ts + 30_000, 5.0))
        .unwrap();
    let k_unblocked_label = b3
        .key(&mut [(NAME, "label_burst"), ("user_id", "u2")])
        .unwrap();
    b3.push(k_unblocked_label, SampleRef::float(base_ts + 30_000, 6.0))
        .unwrap();
    let out3 = db.write_at(b3, base_ts + 60_000).await.unwrap();
    assert_eq!(out3.inserted, 2);
    assert_eq!(out3.rejected, 0);
    assert_eq!(db.catalog(|c| c.metric_series_count("bad_metric")), 4);
    assert_eq!(db.catalog(|c| c.label_value_count("user_id")), 3);

    // 5. Verify Prometheus-spec TSDB status (`Catalog::tsdb_status` + `Snapshot::tsdb_status`).
    let tsdb = db.tsdb_status(10);
    assert_eq!(tsdb.head_stats.num_series, 15);
    assert!(tsdb.head_stats.num_label_pairs > 0);
    assert_eq!(tsdb.head_stats.min_time, base_ts);
    assert_eq!(tsdb.head_stats.max_time, base_ts + 30_000);
    assert!(tsdb.head_stats.chunk_count >= 1);
    assert_eq!(tsdb.series_count_by_metric_name[0].value, 4);
    assert!(
        tsdb.label_value_count_by_label_name
            .iter()
            .any(|e| e.name == "__name__" && e.value == 5)
    );
    assert!(
        tsdb.memory_in_bytes_by_label_name
            .iter()
            .all(|e| e.value > 0)
    );
    assert!(
        tsdb.series_count_by_label_value_pair
            .iter()
            .any(|e| e.name.contains('='))
    );
    // Verify Prometheus JSON field names (camelCase).
    let j = serde_json::to_value(&tsdb).unwrap();
    assert_eq!(j["headStats"]["numSeries"], 15);
    assert!(j["seriesCountByMetricName"].is_array());
    assert!(j["labelValueCountByLabelName"].is_array());
    assert!(j["memoryInBytesByLabelName"].is_array());
    assert!(j["seriesCountByLabelValuePair"].is_array());
}

#[tokio::test]
async fn late_write_cached_batched_parity() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 32,
        expected_series: 512,
        backfill_window: Duration::from_secs(7200),
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;
    // Write 300 series: half short (MiniBlock) and half long (Standard), 2 checkpoints.
    for ck in 0..2i64 {
        let mut b = Batch::default();
        for s in 0..300u32 {
            let pod = format!("pod-{s:04}");
            let k = b
                .key(&mut [(NAME, "late_test_total"), ("pod", &pod)])
                .unwrap();
            let pts = if s < 150 { 10 } else { 80 };
            for p in 0..pts {
                let ts = base_ts + ck * 2_000_000 + p * 15_000;
                b.push(k, SampleRef::float(ts, (s as f64) + (p as f64) * 0.25))
                    .unwrap();
            }
        }
        db.write_at(b, base_ts + ck * 2_000_000 + 1_500_000)
            .await
            .unwrap();
        db.checkpoint().await.unwrap();
    }

    // Wait for explicit-checkpoint L0->L1 compaction to settle so segments stay fixed across Batch 1 & 2.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let s = db.snapshot();
        if !s.state.segments.is_empty() && s.state.segments.iter().all(|seg| seg.part.level >= 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "L0->L1 compaction did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let seg_pages: u64 = db
        .snapshot()
        .state
        .segments
        .iter()
        .map(|s| s.pages.len() as u64)
        .sum();
    assert!(seg_pages >= 2);
    assert_eq!(db.stats().query_block_misses.load(Relaxed), 0);

    // Batch 1 of out-of-order late writes: 100 fresh late timestamps, 100 exact duplicates, 100 conflicting timestamps!
    let mut late1 = Batch::default();
    for s in 0..300u32 {
        let pod = format!("pod-{s:04}");
        let k = late1
            .key(&mut [(NAME, "late_test_total"), ("pod", &pod)])
            .unwrap();
        if s % 3 == 0 {
            // Fresh late timestamp between ticks (accepted, late=1)
            late1
                .push(k, SampleRef::float(base_ts + 7_500, 123.5))
                .unwrap();
        } else if s % 3 == 1 {
            // Exact duplicate of existing sample at p=3 (duplicate=1)
            late1
                .push(k, SampleRef::float(base_ts + 3 * 15_000, (s as f64) + 0.75))
                .unwrap();
        } else {
            // Conflicting value at existing sample p=3 (rejected=1)
            late1
                .push(k, SampleRef::float(base_ts + 3 * 15_000, 9999.0))
                .unwrap();
        }
    }
    let out1 = db.write_at(late1, base_ts + 3_500_000).await.unwrap();
    assert_eq!(
        (out1.inserted, out1.late, out1.duplicate, out1.rejected),
        (100, 100, 100, 100)
    );
    let misses_after_1 = db.stats().query_block_misses.load(Relaxed);
    assert!(
        misses_after_1 <= seg_pages,
        "batched late probe must read at most seg_pages={seg_pages}, got misses={misses_after_1}"
    );
    assert!(
        db.query_block_bytes() > 0,
        "late probe must populate Blocks cache"
    );

    // Batch 2 of out-of-order late writes against the SAME segments -> 0 additional cache misses, hits > 0!
    let hits_before_2 = db.stats().query_block_hits.load(Relaxed);
    let mut late2 = Batch::default();
    for s in 0..300u32 {
        let pod = format!("pod-{s:04}");
        let k = late2
            .key(&mut [(NAME, "late_test_total"), ("pod", &pod)])
            .unwrap();
        if s % 3 == 0 {
            // Duplicate of the fresh late sample written into head in Batch 1
            late2
                .push(k, SampleRef::float(base_ts + 7_500, 123.5))
                .unwrap();
        } else {
            // Fresh late sample at another intermediate timestamp
            late2
                .push(k, SampleRef::float(base_ts + 22_500, 456.25))
                .unwrap();
        }
    }
    let out2 = db.write_at(late2, base_ts + 3_500_000).await.unwrap();
    assert_eq!(
        (out2.inserted, out2.late, out2.duplicate, out2.rejected),
        (200, 200, 100, 0)
    );
    assert_eq!(
        db.stats().query_block_misses.load(Relaxed),
        misses_after_1,
        "warm late batch must incur ZERO additional page misses"
    );
    assert!(
        db.stats().query_block_hits.load(Relaxed) > hits_before_2,
        "warm late batch must hit Blocks page cache"
    );
}

#[tokio::test]
async fn blocks_singleflight_cold_miss_dedup() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 64,
        expected_series: 2_048,
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;
    let mut b = Batch::default();
    for s in 0..1_500u32 {
        let pod = format!("pod-{s:05}");
        let k = b.key(&mut [(NAME, "sf_metric"), ("pod", &pod)]).unwrap();
        for p in 0..40i64 {
            b.push(
                k,
                SampleRef::float(base_ts + p * 15_000, (s as f64) + (p as f64)),
            )
            .unwrap();
        }
    }
    db.write_at(b, base_ts + 1_000_000).await.unwrap();
    db.checkpoint().await.unwrap();
    drop(db);

    // Reopen fresh with completely cold Blocks cache.
    let db = Database::open(cfg).unwrap();
    let snap = db.snapshot();
    let total_pages: u64 = snap
        .state
        .segments
        .iter()
        .map(|s| s.pages.len() as u64)
        .sum();
    assert!(total_pages >= 2);
    let ids: Vec<u32> = (0..1_500u32).collect();

    let n_threads = 16usize;
    let barrier = Arc::new(std::sync::Barrier::new(n_threads));
    let mut handles = Vec::with_capacity(n_threads);
    for _ in 0..n_threads {
        let sn = snap.clone();
        let ids_c = ids.clone();
        let bar = barrier.clone();
        handles.push(std::thread::spawn(move || {
            bar.wait();
            let mut rem = 64 << 20;
            let spans = sn
                .float_spans(&ids_c, base_ts, base_ts + 1_000_000, &mut rem, || Ok(()))
                .unwrap();
            assert_eq!(spans.len(), 1_500);
            let mut checksum = 0u64;
            for sp in spans.iter().flatten() {
                assert_eq!(sp.len(), 40);
                checksum = checksum.wrapping_add(sp.word(0)).wrapping_add(sp.word(39));
            }
            checksum
        }));
    }
    let sums: Vec<u64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(sums.iter().all(|&s| s == sums[0]));
    let misses = db.stats().query_block_misses.load(Relaxed);
    let hits = db.stats().query_block_hits.load(Relaxed);
    assert_eq!(
        misses, total_pages,
        "singleflight must coalesce 16 concurrent cold readers into exactly {total_pages} misses, got {misses}"
    );
    assert_eq!(
        hits,
        total_pages * (n_threads as u64 - 1),
        "remaining 15 peers per page must resolve as coalesced hits"
    );
}

#[tokio::test]
async fn blocks_evict_segment_frees_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 32,
        expected_series: 512,
        ..Default::default()
    };
    let db = Database::open(cfg).unwrap();
    let base_ts = 1_700_000_000_000i64;
    // Create 4 L0 checkpoints so compaction merges them into L1.
    for ck in 0..4i64 {
        let mut b = Batch::default();
        for s in 0..200u32 {
            let pod = format!("p-{s:04}");
            let k = b.key(&mut [(NAME, "evict_metric"), ("pod", &pod)]).unwrap();
            for p in 0..20i64 {
                b.push(
                    k,
                    SampleRef::float(base_ts + ck * 500_000 + p * 15_000, (ck * 100 + p) as f64),
                )
                .unwrap();
            }
        }
        db.write_at(b, base_ts + ck * 500_000 + 400_000)
            .await
            .unwrap();
        db.checkpoint().await.unwrap();
    }
    // Wait for background L0->L1 compaction of all 4 L0 checkpoints to finish so zm-merge is idle.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let s = db.snapshot();
        if !s.state.segments.is_empty() && s.state.segments.iter().all(|seg| seg.part.level >= 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "L0->L1 compaction did not settle"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let ids: Vec<u32> = (0..200u32).collect();
    let snap = db.snapshot();
    let mut rem = 32 << 20;
    let _ = snap
        .float_spans(&ids, base_ts, base_ts + 3_000_000, &mut rem, || Ok(()))
        .unwrap();
    let warmed_bytes = db.query_block_bytes();
    assert!(warmed_bytes > 0);

    // Explicitly evict all current segments via Blocks::evict_segment and verify exact zeroing.
    let seg_ids: Vec<u64> = snap.state.segments.iter().map(|s| s.cache_id).collect();
    for cid in seg_ids {
        db.inner.core.blocks.evict_segment(cid);
    }
    assert_eq!(
        db.query_block_bytes(),
        0,
        "evicting all segments must free 100% of accounted cache bytes"
    );

    // Also verify maintenance::compact automatically evicts retired segments from Blocks cache.
    let snap_before = db.snapshot();
    let old_cids: std::collections::HashSet<u64> = snap_before
        .state
        .segments
        .iter()
        .map(|s| s.cache_id)
        .collect();
    let mut rem2 = 32 << 20;
    let _ = snap_before
        .float_spans(&ids, base_ts, base_ts + 3_000_000, &mut rem2, || Ok(()))
        .unwrap();
    assert!(db.query_block_bytes() > 0);

    let group: Vec<_> = snap_before.state.segments.clone();
    assert!(!group.is_empty());
    maintenance::compact(&db.inner.core, &group, 0).unwrap();
    assert_eq!(
        db.query_block_bytes(),
        0,
        "maintenance::compact must evict all retired segments from Blocks cache"
    );
    let snap_after = db.snapshot();
    assert!(
        snap_after
            .state
            .segments
            .iter()
            .all(|s| !old_cids.contains(&s.cache_id))
    );
    let mut rem3 = 32 << 20;
    let spans = snap_after
        .float_spans(&ids, base_ts, base_ts + 3_000_000, &mut rem3, || Ok(()))
        .unwrap();
    assert_eq!(spans[0].as_ref().unwrap().len(), 80);
}

#[tokio::test]
async fn detailed_column_cache_native_histogram_parity() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 32,
        expected_series: 128,
        ..Default::default()
    };
    let db = Database::open(cfg).unwrap();
    let base_ts = 1_700_000_000_000i64;
    let mut b = Batch::default();
    for s in 0..32u32 {
        let pod = format!("nh-{s:03}");
        let k = b
            .key(&mut [(NAME, "req_duration_hist"), ("pod", &pod)])
            .unwrap();
        for p in 0..30i64 {
            let mut payload = vec![0x08u8, (p as u8) + 1, 0x10, (s as u8) + 1];
            if p % 2 == 0 {
                payload.extend_from_slice(&[0x18, 0x2a, 0x20, 0x07]);
            }
            b.push_timed(
                k,
                base_ts + p * 15_000,
                0.0,
                0,
                0,
                crate::model::HISTOGRAM,
                &payload,
            )
            .unwrap();
        }
    }
    db.write_at(b, base_ts + 1_000_000).await.unwrap();
    db.checkpoint().await.unwrap();

    let snap = db.snapshot();
    let ids: Vec<u32> = (0..32u32).collect();
    // 1. float_spans must fail with Unsupported without poisoning the Detailed column cache slot!
    let mut rem = 8 << 20;
    assert!(
        snap.float_spans(&ids, base_ts, base_ts + 1_000_000, &mut rem, || Ok(()))
            .is_err()
    );
    assert_eq!(db.decoded_block_columns(), 0);

    // 2. First query_rows decodes & caches DetailedColumn in CachedPage.
    let bytes_before = db.query_block_bytes();
    let rows1 = snap
        .query_rows(&ids, base_ts, base_ts + 1_000_000, 8 << 20, || Ok(()))
        .unwrap();
    assert_eq!(rows1.len(), 32);
    assert_eq!(db.decoded_block_columns(), 32);
    assert!(db.query_block_bytes() > bytes_before);

    // 3. Warm query_rows (both full range and narrow sub-range) hits cached DetailedColumn with 0 misses.
    let misses_before = db.stats().query_block_misses.load(Relaxed);
    let rows2 = snap
        .query_rows(&ids, base_ts, base_ts + 1_000_000, 8 << 20, || Ok(()))
        .unwrap();
    assert_eq!(db.stats().query_block_misses.load(Relaxed), misses_before);
    for (r1, r2) in rows1.iter().zip(&rows2) {
        match (r1, r2) {
            (Selected::Detailed(a), Selected::Detailed(b)) => assert_eq!(a, b),
            _ => panic!("expected Selected::Detailed"),
        }
    }
    let sub = snap
        .query_rows(
            &ids,
            base_ts + 5 * 15_000,
            base_ts + 10 * 15_000,
            8 << 20,
            || Ok(()),
        )
        .unwrap();
    for (full, narrow) in rows1.iter().zip(&sub) {
        let Selected::Detailed(f) = full else {
            panic!()
        };
        let Selected::Detailed(n) = narrow else {
            panic!()
        };
        assert_eq!(n.as_slice(), &f[5..=10]);
    }
    // 4. Memory budget enforcement still works on cached DetailedColumn path.
    assert!(
        snap.query_rows(&ids, base_ts, base_ts + 1_000_000, 64, || Ok(()))
            .is_err()
    );
}

#[tokio::test]
async fn late_merges_into_normal_on_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 32,
        expected_series: 256,
        backfill_window: Duration::from_secs(7200),
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;

    // Create 2 normal checkpoints -> normal L1.
    for ck in 0..2i64 {
        let mut b = Batch::default();
        for s in 0..64u32 {
            let pod = format!("p-{s:03}");
            let k = b.key(&mut [(NAME, "merge_late_m"), ("pod", &pod)]).unwrap();
            for p in 0..10i64 {
                let ts = base_ts + (ck * 10 + p) * 20_000;
                b.push(k, SampleRef::float(ts, (s as f64) + (ck * 10 + p) as f64))
                    .unwrap();
            }
        }
        db.write_at(b, base_ts + 1_000_000).await.unwrap();
        db.checkpoint().await.unwrap();
    }

    // Inject overlapping out-of-order late writes across 2 checkpoints -> late L1.
    for ck in 0..2i64 {
        let mut b = Batch::default();
        for s in 0..64u32 {
            let pod = format!("p-{s:03}");
            let k = b.key(&mut [(NAME, "merge_late_m"), ("pod", &pod)]).unwrap();
            for p in 0..5i64 {
                let ts = base_ts + (ck * 10 + p) * 20_000 + 7_000;
                b.push(k, SampleRef::float(ts, 500.0 + (ck * 5 + p) as f64))
                    .unwrap();
            }
        }
        let out = db.write_at(b, base_ts + 1_000_000).await.unwrap();
        assert_eq!((out.inserted, out.late), (320, 320));
        db.checkpoint().await.unwrap();
    }

    // Wait for background compaction to drain all overlapping late=true segments into late=false.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let snap = db.snapshot();
        if !snap.state.segments.is_empty() && snap.state.segments.iter().all(|s| !s.part.late) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "overlapping late=true segments failed to merge into late=false: {:?}",
            snap.state
                .segments
                .iter()
                .map(|s| (
                    &s.part.file,
                    s.part.level,
                    s.part.late,
                    s.part.min,
                    s.part.max
                ))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Verify 100% bit-exact parity of all 30 points (20 normal + 10 late) per series, across reopen!
    drop(db);
    let db = Database::open(cfg).unwrap();
    let snap = db.snapshot();
    assert!(snap.state.segments.iter().all(|s| !s.part.late));
    let ids: Vec<u32> = (0..64u32).collect();
    let mut rem = 8 << 20;
    let spans = snap
        .float_spans(&ids, base_ts, base_ts + 1_000_000, &mut rem, || Ok(()))
        .unwrap();
    for (s, sp) in spans.iter().enumerate() {
        let sp = sp.as_ref().unwrap();
        assert_eq!(
            sp.len(),
            30,
            "series {s} must have 20 normal + 10 late points"
        );
        let mut pts = Vec::new();
        sp.append_to(&mut pts);
        assert!(pts.windows(2).all(|w| (w[0][0] as i64) < (w[1][0] as i64)));
    }
}

#[tokio::test]
async fn label_values_limit_early_exit() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: dir.path().into(),
        query_block_cache_mib: 32,
        expected_series: 8_192,
        ..Default::default()
    };
    let db = Database::open(cfg.clone()).unwrap();
    let base_ts = 1_700_000_000_000i64;
    // Write 4,000 series across 20 services × 200 pods with 40 points each so the single segment
    // spans many pages clustered by `service` (mirroring W2 Kubernetes `<service>-<pod>` layout).
    // Only 1-in-4 pods are live in the tail window [base_ts + 900_000, base_ts + 1_100_000],
    // forcing multi-batch streaming resumption via `try_for_each_label_value_sorted_from`.
    let mut b = Batch::default();
    for svc in 0..20u32 {
        let svc_name = format!("svc-{svc:02}");
        for i in 0..200u32 {
            let pod = format!("{svc_name}-pod-{i:04}");
            let k = b
                .key(&mut [(NAME, "churn_total"), ("pod", &pod), ("service", &svc_name)])
                .unwrap();
            for p in 0..40i64 {
                b.push(
                    k,
                    SampleRef::float(base_ts + p * 10_000, ((svc * 200 + i) as f64) + p as f64),
                )
                .unwrap();
            }
            if i % 4 == 3 {
                b.push(k, SampleRef::float(base_ts + 1_000_000, 99.0))
                    .unwrap();
            }
        }
    }
    db.write_at(b, base_ts + 1_100_000).await.unwrap();
    db.checkpoint().await.unwrap();
    drop(db);

    // Reopen cold and run limit=50 on the partial tail window [base_ts + 900_000, base_ts + 1_100_000].
    let db = Database::open(cfg).unwrap();
    let snap = db.snapshot();
    let total_pages: u64 = snap
        .state
        .segments
        .iter()
        .map(|s| s.pages.len() as u64)
        .sum();
    assert!(
        total_pages >= 8,
        "need multi-page segment, got {total_pages}"
    );
    let parse_list = |bytes: Vec<u8>| -> Vec<String> {
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        v["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_str().unwrap().to_owned())
            .collect()
    };

    let limited = parse_list(
        snap.label_values_json(
            "pod",
            None,
            base_ts + 900_000,
            base_ts + 1_100_000,
            50,
            &[],
            || Ok(()),
        )
        .unwrap(),
    );
    let misses_limited = db.stats().query_block_misses.load(Relaxed);
    let all = parse_list(
        snap.label_values_json(
            "pod",
            None,
            base_ts + 900_000,
            base_ts + 1_100_000,
            0,
            &[],
            || Ok(()),
        )
        .unwrap(),
    );
    assert_eq!(all.len(), 1_000);
    assert_eq!(limited.len(), 50);
    assert_eq!(
        limited.as_slice(),
        &all[..50],
        "streaming limit=50 must return exact lexicographically smallest 50 live values"
    );
    assert!(
        misses_limited * 2 < total_pages,
        "limit=50 must exit early without reading half of {total_pages} pages (got {misses_limited} misses)"
    );
}

#[tokio::test]
async fn blocks_singleflight_rayon_multiwave_stress() {
    use parking_lot::{Condvar, Mutex};
    use rayon::prelude::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    let _lock = IO_URING_TEST_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let base_ts = 1_700_000_000_000i64;

    fn sample_bits(sid: u32, k: i64) -> u64 {
        let mut x = (sid as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ (k as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x ^= x >> 27;
        if (sid.wrapping_add(k as u32)).is_multiple_of(257) {
            (-0.0f64).to_bits()
        } else {
            0x3ff0_0000_0000_0000 | (x & 0x000f_ffff_ffff_ffff)
        }
    }
    fn hash_pts(pts: &[(i64, u64)]) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64 ^ (pts.len() as u64);
        for &(ts, bits) in pts {
            h ^= (ts as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            h = h.rotate_left(13).wrapping_mul(0x100_0000_01b3);
            h ^= bits;
            h = h.rotate_left(7).wrapping_mul(0x100_0000_01b3);
        }
        h
    }

    // 1. Build a clustered segment containing BOTH clustered MIN2 and Standard pages (> 4.5 MiB ->
    //    multiple io_uring double-buffered waves).
    let clustered_mini_series = 5_600u32;
    let clustered_std_series = 800u32;
    let clustered_total = clustered_mini_series + clustered_std_series;
    let mut cat = Catalog::with_capacity(clustered_total as usize);
    let mut head = Head::for_series(clustered_total as usize);
    let mut key_buf = Vec::new();
    for s in 0..clustered_total {
        let is_mini = s < clustered_mini_series;
        let metric = if is_mini {
            format!("sf_mini_{}", s % 4)
        } else {
            format!("sf_std_{}", s % 4)
        };
        let svc = format!("svc-{:02}", s % 16);
        let pod = format!("pod-{s:05}");
        key_buf.clear();
        crate::model::encode_key(
            &mut [(NAME, &metric), ("pod", &pod), ("service", &svc)],
            &mut key_buf,
        )
        .unwrap();
        let id = cat
            .insert(crate::model::fingerprint(&key_buf), &key_buf)
            .unwrap();
        let n_pts = if is_mini { 56i64 } else { 520i64 };
        for k in 0..n_pts {
            let bits = sample_bits(id, k);
            head.append(
                id,
                SampleRef::float(base_ts + k * 15_000, f64::from_bits(bits)),
                false,
            );
        }
    }
    let cat_lock = parking_lot::RwLock::new(cat);
    let mut latest = LatestSummary::new(clustered_total as usize);
    let seg_clustered = Arc::new(
        segment::seal(
            dir.path(),
            "stress-clustered.zms".into(),
            &head,
            false,
            &mut latest,
            Some(&cat_lock),
            0,
            false,
        )
        .unwrap(),
    );
    assert!(seg_clustered.is_clustered());
    let c_mini = seg_clustered
        .pages
        .iter()
        .filter(|p| p.kind == segment::PAGE_KIND_MINIBLOCK)
        .count();
    let c_std = seg_clustered
        .pages
        .iter()
        .filter(|p| p.kind == segment::PAGE_KIND_STANDARD)
        .count();
    assert!(
        c_mini >= 16 && c_std >= 16,
        "clustered segment must contain both MIN2 ({c_mini}) and Standard ({c_std}) pages"
    );
    assert!(
        seg_clustered.part.size > 4 * 1024 * 1024,
        "clustered segment must exceed 4 MiB for multi-wave io_uring, got {}",
        seg_clustered.part.size
    );

    // 2. Build an interleaved MIN2 + Standard segment with 280 pages (> 4.5 MiB -> multi-wave).
    let mix_chunks = 140u32;
    let std_per_chunk = 8u32;
    let mixed_total = mix_chunks * (1 + std_per_chunk);
    let part_mixed = segment::generate(dir.path(), "stress-mixed.zms".into(), 0, |out| {
        let mut sid = 0u32;
        for _ in 0..mix_chunks {
            let mini_pts: Vec<_> = (0..50i64)
                .map(|k| {
                    SampleRef::float(base_ts + k * 15_000, f64::from_bits(sample_bits(sid, k)))
                })
                .collect();
            out.add(sid, &mini_pts)?;
            sid += 1;
            for _ in 0..std_per_chunk {
                let std_pts: Vec<_> = (0..560i64)
                    .map(|k| {
                        SampleRef::float(base_ts + k * 15_000, f64::from_bits(sample_bits(sid, k)))
                    })
                    .collect();
                out.add(sid, &std_pts)?;
                sid += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    let seg_mixed = Arc::new(segment::Segment::open(dir.path(), part_mixed).unwrap());
    let m_mini = seg_mixed
        .pages
        .iter()
        .filter(|p| p.kind == segment::PAGE_KIND_MINIBLOCK)
        .count();
    let m_std = seg_mixed
        .pages
        .iter()
        .filter(|p| p.kind == segment::PAGE_KIND_STANDARD)
        .count();
    assert!(m_mini >= 140 && m_std >= 140);
    assert!(
        seg_mixed.part.size > 4 * 1024 * 1024,
        "mixed segment must exceed 4 MiB for multi-wave io_uring, got {}",
        seg_mixed.part.size
    );
    let total_pages = (seg_clustered.pages.len() + seg_mixed.pages.len()) as u64;
    assert!(
        total_pages >= 300,
        "must exercise >= 300 combined MIN2 + Standard pages, got {total_pages}"
    );

    // 3. Compute exact uncached bit-for-bit reference digests per series for both segments.
    let all_clustered: Arc<Vec<u32>> = Arc::new((0..clustered_total).collect());
    let all_mixed: Arc<Vec<u32>> = Arc::new((0..mixed_total).collect());
    let build_ref = |seg: &segment::Segment, ids: &[u32]| -> Arc<Vec<u64>> {
        let mut rows = vec![Vec::new(); ids.len()];
        seg.collect(
            ids,
            i64::MIN,
            i64::MAX,
            &mut rows,
            &mut segment::Buffers::default(),
        )
        .unwrap();
        let hashes: Vec<u64> = rows
            .iter()
            .map(|r| {
                let pairs: Vec<(i64, u64)> = r.iter().map(|p| (p.ts, p.bits)).collect();
                hash_pts(&pairs)
            })
            .collect();
        Arc::new(hashes)
    };
    let ref_clustered = build_ref(&seg_clustered, &all_clustered);
    let ref_mixed = build_ref(&seg_mixed, &all_mixed);

    // Helper: scan `ids` via `Blocks::visit` and verify bit-exact parity against `ref_hashes`.
    fn verify_visit(
        blocks: &segment::cache::Blocks,
        seg: &segment::Segment,
        ids: &[u32],
        ref_hashes: &[u64],
        stats: &Stats,
        buf: &mut segment::Buffers,
    ) {
        let mut cols: Vec<Vec<(i64, u64)>> = vec![Vec::new(); ids.len()];
        let mut scratch = Vec::new();
        blocks
            .visit(
                seg,
                ids,
                i64::MIN..=i64::MAX,
                buf,
                stats,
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
        for (k, &sid) in ids.iter().enumerate() {
            assert_eq!(
                hash_pts(&cols[k]),
                ref_hashes[sid as usize],
                "bit-for-bit parity mismatch on series {sid}"
            );
        }
    }

    // 4. Arm hard watchdog (terminates process if any deadlock stalls progress past 60s).
    let watchdog_state = Arc::new((Mutex::new(false), Condvar::new()));
    let wd_handle = {
        let ws = watchdog_state.clone();
        std::thread::spawn(move || {
            let (lock, cv) = &*ws;
            let mut done = lock.lock();
            let timeout = Duration::from_secs(60);
            let deadline = std::time::Instant::now() + timeout;
            while !*done {
                if cv.wait_until(&mut done, deadline).timed_out() && !*done {
                    eprintln!(
                        "DEADLOCK WATCHDOG TRIGGERED after {timeout:?} in blocks_singleflight_rayon_multiwave_stress"
                    );
                    std::process::abort();
                }
            }
        })
    };

    // 5. Run 10 cold rounds with a dedicated 16-thread Rayon pool + global Rayon pool + external threads.
    let m_before = crate::io_uring::metrics();
    let t0 = std::time::Instant::now();
    let pool16 = rayon::ThreadPoolBuilder::new()
        .num_threads(16)
        .thread_name(|i| format!("sf-stress-{i}"))
        .build()
        .unwrap();

    // Round 0: Pure 16-thread Rayon barrier-synchronized full overlap -> exact 16x -> 1x dedup proof!
    {
        let blocks = Arc::new(segment::cache::Blocks::new(128));
        let stats = Arc::new(Stats::default());
        let barrier = Arc::new(std::sync::Barrier::new(16));
        pool16.broadcast(|_| {
            let mut buf = segment::Buffers::default();
            barrier.wait();
            verify_visit(
                &blocks,
                &seg_clustered,
                &all_clustered,
                &ref_clustered,
                &stats,
                &mut buf,
            );
            verify_visit(
                &blocks, &seg_mixed, &all_mixed, &ref_mixed, &stats, &mut buf,
            );
        });
        let misses = stats.query_block_misses.load(Relaxed);
        let hits = stats.query_block_hits.load(Relaxed);
        assert_eq!(
            misses, total_pages,
            "16-thread Rayon singleflight must coalesce {total_pages} cold pages to 1x misses, got {misses}"
        );
        assert_eq!(
            hits,
            total_pages * 15,
            "remaining 15 Rayon workers must resolve as coalesced hits (expected {}, got {hits})",
            total_pages * 15
        );
    }

    // Rounds 1..10: Staggered overlapping multi-wave scans across 16 Rayon threads + 2 external
    // non-Rayon threads (and mid-wave cancellation on rounds 4 & 8), clearing cache every round.
    let blocks = Arc::new(segment::cache::Blocks::new(128));
    for round in 1..10usize {
        blocks.evict_segment(seg_clustered.cache_id);
        blocks.evict_segment(seg_mixed.cache_id);
        assert_eq!(blocks.bytes(), 0, "round {round}: cache must start cold");
        let stats = Arc::new(Stats::default());
        let with_cancel = round == 4 || round == 8;
        let start_flag = Arc::new(AtomicBool::new(false));

        // Spawn 2 external non-Rayon threads to stress external-vs-Rayon pool interaction.
        let mut ext_handles = Vec::new();
        for ext_idx in 0..2usize {
            let (b, sc, sm, ac, am, rc, rm, st, sf) = (
                blocks.clone(),
                seg_clustered.clone(),
                seg_mixed.clone(),
                all_clustered.clone(),
                all_mixed.clone(),
                ref_clustered.clone(),
                ref_mixed.clone(),
                stats.clone(),
                start_flag.clone(),
            );
            ext_handles.push(std::thread::spawn(move || {
                while !sf.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::yield_now();
                }
                let mut buf = segment::Buffers::default();
                if ext_idx == 0 {
                    verify_visit(&b, &sc, &ac, &rc, &st, &mut buf);
                    verify_visit(&b, &sm, &am, &rm, &st, &mut buf);
                } else {
                    // Exercise direct visit_pages path concurrently with Blocks::visit.
                    let mut pages_seen = 0usize;
                    b.visit_pages(
                        &sm,
                        &am,
                        (i64::MIN, i64::MAX),
                        &mut buf,
                        &st,
                        &|| Ok(()),
                        true,
                        |_p, _idx, _ks, _n| {
                            pages_seen += 1;
                            Ok(())
                        },
                    )
                    .unwrap();
                    assert_eq!(pages_seen, sm.pages.len());
                    verify_visit(&b, &sc, &ac, &rc, &st, &mut buf);
                }
            }));
        }

        let run_worker = |worker_idx: usize| {
            let mut buf = segment::Buffers::default();
            // Staggered overlapping subsets force Wave K of worker A to overlap Wave K+1 of worker B.
            let c_start = ((worker_idx + round) % 8) * (clustered_total as usize / 10);
            let m_start = ((worker_idx * 3 + round) % 10) * (mixed_total as usize / 12);
            let c_ids: Vec<u32> = if worker_idx.is_multiple_of(4) {
                all_clustered.as_ref().clone()
            } else if worker_idx % 4 == 1 {
                all_clustered[c_start..].to_vec()
            } else {
                all_clustered[c_start / 2..]
                    .iter()
                    .step_by(2)
                    .copied()
                    .collect()
            };
            let m_ids: Vec<u32> = if worker_idx.is_multiple_of(3) {
                all_mixed.as_ref().clone()
            } else if worker_idx % 3 == 1 {
                all_mixed[m_start..].to_vec()
            } else {
                all_mixed[m_start / 2..]
                    .iter()
                    .step_by(2)
                    .copied()
                    .collect()
            };

            if with_cancel && worker_idx == 3 {
                let ticks = AtomicUsize::new(0);
                let _ = blocks.visit_pages(
                    &seg_mixed,
                    &all_mixed,
                    (i64::MIN, i64::MAX),
                    &mut buf,
                    &stats,
                    &|| {
                        if ticks.fetch_add(1, Relaxed) >= 2 {
                            anyhow::bail!("simulated mid-wave cancellation");
                        }
                        Ok(())
                    },
                    true,
                    |_p, _idx, _ks, _n| Ok(()),
                );
            }

            if (worker_idx + round).is_multiple_of(2) {
                verify_visit(
                    &blocks,
                    &seg_clustered,
                    &c_ids,
                    &ref_clustered,
                    &stats,
                    &mut buf,
                );
                verify_visit(&blocks, &seg_mixed, &m_ids, &ref_mixed, &stats, &mut buf);
            } else {
                verify_visit(&blocks, &seg_mixed, &m_ids, &ref_mixed, &stats, &mut buf);
                verify_visit(
                    &blocks,
                    &seg_clustered,
                    &c_ids,
                    &ref_clustered,
                    &stats,
                    &mut buf,
                );
            }
        };

        start_flag.store(true, std::sync::atomic::Ordering::Release);
        if round.is_multiple_of(2) {
            // Hammer the GLOBAL Rayon thread pool concurrently with the 2 external threads.
            (0..16usize).into_par_iter().for_each(run_worker);
        } else {
            // Hammer the dedicated 16-thread Rayon pool concurrently with the 2 external threads.
            let barrier = std::sync::Barrier::new(16);
            pool16.broadcast(|ctx| {
                barrier.wait();
                run_worker(ctx.index());
            });
        }
        for h in ext_handles {
            h.join().unwrap();
        }

        let misses = stats.query_block_misses.load(Relaxed);
        let hits = stats.query_block_hits.load(Relaxed);
        if !with_cancel {
            assert_eq!(
                misses, total_pages,
                "round {round}: expected exact 1x singleflight dedup ({total_pages} misses), got {misses}"
            );
        } else {
            // Even with a mid-wave aborted leader, misses stay near 1x (never 16x!).
            assert!(
                misses <= total_pages * 2,
                "round {round} (with cancel): expected near-1x misses (<= {}), got {misses}",
                total_pages * 2
            );
        }
        assert!(
            hits >= total_pages * 6,
            "round {round}: expected heavy coalesced hits, got {hits}"
        );
    }

    let m_after = crate::io_uring::metrics();
    if crate::io_uring::is_active() {
        assert!(
            m_after.read_ops > m_before.read_ops,
            "expected live io_uring read_ops during multi-wave stress (before={}, after={})",
            m_before.read_ops,
            m_after.read_ops
        );
    }
    eprintln!(
        "blocks_singleflight_rayon_multiwave_stress: pages={total_pages} (clustered={c_mini}m+{c_std}s, mixed={m_mini}m+{m_std}s), uring_active={}, uring_reads={}, elapsed={:.2}s",
        crate::io_uring::is_active(),
        m_after.read_ops - m_before.read_ops,
        t0.elapsed().as_secs_f64(),
    );

    // Disarm and join watchdog cleanly.
    {
        let (lock, cv) = &*watchdog_state;
        *lock.lock() = true;
        cv.notify_all();
    }
    wd_handle.join().unwrap();
}

//! Targeted stability, crash-recovery, concurrency, and multi-tenancy hardening tests.
use super::*;
use crate::{
    config::WalMode,
    model::{HISTOGRAM, NAME, SampleRef},
    tenant::{
        Platform, Quotas, State, Tenant, TenantId,
        auth::{Action, Grant},
        local::Local,
        quota::{Charge, Usage},
    },
    wire::{Count, Histogram, Span},
};
use prost::Message;
use std::time::Duration;

#[tokio::test]
async fn pooled_database_lifecycle_and_checkpoint_do_not_leak_or_hang() {
    let base = tempfile::tempdir().unwrap();
    let base_cfg = Config {
        data_dir: base.path().into(),
        query_block_cache_mib: 2,
        ..Default::default()
    };
    let pool = pool::Pool::new(&base_cfg);
    for mode in [WalMode::Sync, WalMode::Async] {
        for iter in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config {
                data_dir: dir.path().into(),
                wal: mode,
                flush_interval: Duration::from_millis(5),
                expected_series: 16,
                ..Default::default()
            };
            let db = pool.open(cfg.clone(), true).unwrap();
            db.write_at(batch(&[100 + iter, 200 + iter]), 1000)
                .await
                .unwrap();
            let ckpt = tokio::time::timeout(Duration::from_secs(5), db.checkpoint())
                .await
                .expect("pooled checkpoint timed out")
                .unwrap();
            assert!(ckpt >= 1);
            db.write_at(batch(&[300 + iter]), 1000).await.unwrap();
            drop(db);
            // Reopen and verify every written point survived pooled shutdown.
            let reopened = pool.open(cfg, false).unwrap();
            assert_eq!(
                times(&reopened.snapshot()),
                [100 + iter, 200 + iter, 300 + iter]
            );
            drop(reopened);
        }
    }
}

#[tokio::test]
async fn pooled_writer_failure_closes_actors_and_unblocks_waiters() {
    let base = tempfile::tempdir().unwrap();
    let base_cfg = Config {
        data_dir: base.path().into(),
        query_block_cache_mib: 2,
        ..Default::default()
    };
    let pool = pool::Pool::new(&base_cfg);
    for mode in [WalMode::Sync, WalMode::Async] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().into(),
            wal: mode,
            flush_interval: Duration::from_millis(5),
            expected_series: 16,
            ..Default::default()
        };
        let db = pool.open(cfg.clone(), true).unwrap();
        db.write_at(batch(&[100]), 1000).await.unwrap();

        // Block WAL rotation by occupying the next WAL filename with a directory.
        let blocked_wal = dir.path().join(checkpoint::wal_name(2));
        std::fs::create_dir(&blocked_wal).unwrap();

        // Trigger rotation failure in WriteActor (handled inside Writer::dispatch).
        let err = tokio::time::timeout(Duration::from_secs(5), db.checkpoint())
            .await
            .expect("failing checkpoint should not hang");
        assert!(err.is_err());
        assert!(!db.ready());

        // Subsequent writes must fail promptly without hanging.
        let write_err =
            tokio::time::timeout(Duration::from_secs(5), db.write_at(batch(&[200]), 1000))
                .await
                .expect("write after failure should not hang");
        assert!(matches!(write_err, Err(WriteError::Unavailable(_))));

        // WriteActor must close immediately (dropping writer/incoming/pending), and
        // NotifySender::drop must wake CheckpointActor and FlushActor to close cleanly.
        let pooled = db.inner.pooled.as_ref().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let states = pooled.actor_closed_states();
            if states == (true, true, true) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "pooled actors did not close after writer failure: {states:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(db);

        // Removing the rogue wal-2 directory allows immediate reopen with no lock leak
        // and full recovery of the previously committed point.
        std::fs::remove_dir(&blocked_wal).unwrap();
        let reopened = pool.open(cfg, false).unwrap();
        assert_eq!(times(&reopened.snapshot()), [100]);
        drop(reopened);
    }
}

#[tokio::test]
async fn summary_group_atomicity_handles_exact_budget_and_intra_summary_conflicts() {
    // 1. Exact budget with duplicate new key inside a summary must not double-count `needed`.
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.max_series = 2;
    let db = Database::open(cfg).unwrap();
    let mut b = Batch::default();
    let k_count = b.key(&mut [(NAME, "rpc_count")]).unwrap();
    let k_sum = b.key(&mut [(NAME, "rpc_sum")]).unwrap();
    b.push(k_count, SampleRef::float(100, 1.0)).unwrap();
    b.push(k_sum, SampleRef::float(100, 5.0)).unwrap();
    // Exact duplicate of k_sum at same ts/value inside same summary group:
    // total unique new series = 2 == max_series!
    b.push(k_sum, SampleRef::float(100, 5.0)).unwrap();
    b.summaries.push(0..3);
    let outcome = db.write_at(b, 100).await.unwrap();
    assert_eq!(outcome.rejected, 0);
    assert_eq!(outcome.inserted, 2);
    assert_eq!(outcome.duplicate, 1);

    // 2. Intra-summary conflicting timestamp on a new series must reject atomically with zero partial inserts.
    let dir2 = tempfile::tempdir().unwrap();
    let db2 = Database::open(config(&dir2)).unwrap();
    let mut conflict = Batch::default();
    let kc = conflict.key(&mut [(NAME, "lat_count")]).unwrap();
    let ks = conflict.key(&mut [(NAME, "lat_sum")]).unwrap();
    conflict.push(kc, SampleRef::float(200, 1.0)).unwrap();
    conflict.push(ks, SampleRef::float(200, 10.0)).unwrap();
    conflict.push(ks, SampleRef::float(200, 20.0)).unwrap();
    conflict.summaries.push(0..3);
    let res = db2.write_at(conflict, 200).await.unwrap();
    assert_eq!(res.inserted, 0);
    assert_eq!(res.rejected, 1);
    assert_eq!(db2.snapshot().series_count(), 0);

    // 3. Multi-timestamp intra-summary conflict on a NEW series (conflict on 2nd timestamp, not 1st).
    let mut multi_new = Batch::default();
    let k_new = multi_new.key(&mut [(NAME, "multi_new_sum")]).unwrap();
    multi_new.push(k_new, SampleRef::float(100, 1.0)).unwrap();
    multi_new.push(k_new, SampleRef::float(200, 2.0)).unwrap();
    multi_new.push(k_new, SampleRef::float(200, 3.0)).unwrap();
    multi_new.summaries.push(0..3);
    let res = db2.write_at(multi_new, 200).await.unwrap();
    assert_eq!(res.inserted, 0);
    assert_eq!(res.rejected, 1);
    assert_eq!(db2.snapshot().series_count(), 0);

    // 4. Multi-timestamp intra-summary conflict on an EXISTING series (conflict on 2nd timestamp, not 1st).
    let mut seed = Batch::default();
    let k_seed = seed.key(&mut [(NAME, "existing_sum")]).unwrap();
    seed.push(k_seed, SampleRef::float(50, 0.5)).unwrap();
    assert_eq!(db2.write_at(seed, 200).await.unwrap().inserted, 1);

    let mut multi_existing = Batch::default();
    let k_ex = multi_existing.key(&mut [(NAME, "existing_sum")]).unwrap();
    multi_existing
        .push(k_ex, SampleRef::float(100, 1.0))
        .unwrap();
    multi_existing
        .push(k_ex, SampleRef::float(200, 2.0))
        .unwrap();
    multi_existing
        .push(k_ex, SampleRef::float(200, 3.0))
        .unwrap();
    multi_existing.summaries.push(0..3);
    let res = db2.write_at(multi_existing, 200).await.unwrap();
    assert_eq!(res.inserted, 0);
    assert_eq!(res.rejected, 1);
    assert_eq!(times(&db2.snapshot()), [50]);
}

#[tokio::test]
async fn histogram_previous_respects_retained_from_boundary() -> Result<()> {
    use replica::{NoopWindows, Replica, Shared};
    let dir = tempfile::tempdir()?;
    let mut cfg = config(&dir);
    cfg.backfill_window = Duration::from_secs(10);
    cfg.raw_retention = Duration::from_secs(20);
    let shared = Shared::new(
        1,
        object::Pool::new(&cfg.platform, "test", dir.path()),
        Arc::new(NoopWindows),
    );
    let mut db = Replica::open(cfg, &shared, dir.path(), true)?;
    let hist = Histogram {
        schema: 0,
        count: Some(Count::Int(1)),
        sum: 2.0,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        positive_deltas: vec![1],
        ..Default::default()
    }
    .encode_to_vec();
    let mut b = Batch::default();
    let k = b.key(&mut [(NAME, "latency_seconds")])?;
    b.push_timed(k, 10_000, 2.0, 0, 0, HISTOGRAM, &hist)?;
    b.push_timed(k, 100_000, 2.0, 0, 0, HISTOGRAM, &hist)?;
    db.commit(b, 100_000)?;
    db.freeze().seal(0)?;
    // Advance raw retention so `retained_from` moves to 80_000 while boundary preserves t=10_000.
    db.maintenance(100_000, i64::MAX)?;
    // Even if snapshot clock skews backward (`now = 15_000`), `retained_from = 80_000` must hide t=10_000!
    let snap = db.snapshot(15_000);
    assert!(snap.histogram_previous(&[0], 50_000)?[0].is_none());
    Ok(())
}

#[tokio::test]
async fn present_and_histogram_previous_reject_unsorted_or_duplicate_ids() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(config(&dir)).unwrap();
    let mut b = Batch::default();
    let k0 = b.key(&mut [(NAME, "m"), ("i", "0")]).unwrap();
    let k1 = b.key(&mut [(NAME, "m"), ("i", "1")]).unwrap();
    b.push(k0, SampleRef::float(10, 1.0)).unwrap();
    b.push(k1, SampleRef::float(10, 2.0)).unwrap();
    db.write_at(b, 10).await.unwrap();
    let snap = db.snapshot();
    assert!(snap.present(&[1, 0], 0, 100).is_err());
    assert!(snap.present(&[0, 0], 0, 100).is_err());
    assert!(snap.histogram_previous(&[1, 0], 100).is_err());
    assert!(snap.histogram_previous(&[0, 0], 100).is_err());
    assert_eq!(snap.present(&[0, 1], 0, 100).unwrap(), [true, true]);
}

#[tokio::test]
async fn multi_wal_crash_recovery_with_torn_active_tail_and_subsequent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&dir);
    // Seed series 0 cleanly, then drop db so wal-1 exists with committed samples.
    {
        let db = Database::open(cfg.clone()).unwrap();
        db.write_at(batch(&[10, 20]), 100).await.unwrap();
    }
    // Simulate a crash after WAL rotation (wal-1 sealed, wal-2 active with 1 valid + 1 torn frame).
    {
        let mut wal2 = Journal::new_bound(dir.path(), &checkpoint::wal_name(2), WAL, None).unwrap();
        let mut enc = wal::Encoder::default();
        enc.push(0, SampleRef::float(30, 30.0), false);
        wal2.append(enc.frame()).unwrap();
        wal2.sync().unwrap();
        enc.clear();
        enc.push(0, SampleRef::float(40, 40.0), false);
        wal2.append(enc.frame()).unwrap();
        let torn = wal2.length - 5;
        wal2.sync_handle().unwrap().set_len(torn).unwrap();
    }
    // Reopen must checkpoint wal-1, recover valid frame from wal-2, truncate torn tail,
    // and accept further writes cleanly.
    {
        let db = Database::open(cfg.clone()).unwrap();
        assert_eq!(times(&db.snapshot()), [10, 20, 30]);
        db.write_at(batch(&[40, 50]), 100).await.unwrap();
        assert_eq!(times(&db.snapshot()), [10, 20, 30, 40, 50]);
    }
    let reopened = Database::open(cfg).unwrap();
    assert_eq!(times(&reopened.snapshot()), [10, 20, 30, 40, 50]);
}

#[tokio::test]
async fn concurrent_ingest_checkpoint_compaction_and_queries_stress() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.query_block_cache_mib = 2;
    cfg.checkpoint_points = 512;
    let db = Database::open(cfg.clone()).unwrap();

    let mut writers = Vec::new();
    for worker in 0..4u32 {
        let db = db.clone();
        writers.push(tokio::spawn(async move {
            for step in 0..25i64 {
                let mut b = Batch::default();
                for s in 0..16u32 {
                    let key = b
                        .key(&mut [
                            (NAME, "stress_metric"),
                            ("worker", &worker.to_string()),
                            ("series", &s.to_string()),
                        ])
                        .unwrap();
                    let ts = 10_000 + step * 100 + i64::from(worker);
                    let val = if step % 7 == 0 {
                        f64::from_bits(crate::kernel::STALE_BITS)
                    } else {
                        (step as f64) * 10.0 + (s as f64)
                    };
                    b.push(key, SampleRef::float(ts, val)).unwrap();
                    // Inject an out-of-order late sample on alternating steps.
                    if step > 1 && step % 2 == 0 {
                        b.push(key, SampleRef::float(ts - 150, val + 0.5)).unwrap();
                    }
                }
                let out = db.write_at(b, 20_000).await.unwrap();
                assert_eq!(out.rejected, 0);
            }
        }));
    }

    let ckpt_db = db.clone();
    let checkpointer = tokio::spawn(async move {
        for _ in 0..6 {
            let _ = ckpt_db.checkpoint().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let read_db = db.clone();
    let reader = tokio::spawn(async move {
        for _ in 0..40 {
            let snap = read_db.snapshot();
            let n = snap.series_count();
            if n > 0 {
                let ids: Vec<u32> = (0..n.min(64) as u32).collect();
                let _ = snap
                    .query_rows(&ids, 9_000, 20_000, 4 << 20, || Ok(()))
                    .unwrap();
                let mut budget = 4 << 20;
                let _ = snap.float_spans(&ids, 9_000, 20_000, &mut budget, || Ok(()));
                let _ = snap.present(&ids, 10_000, 12_000).unwrap();
                let _ = snap
                    .label_values_json("worker", None, 9_000, 20_000, 0, &[], || Ok(()))
                    .unwrap();
                let _ = snap
                    .try_fast_label_values_json("worker", 9_000, 20_000, 0)
                    .unwrap();
                let _ = snap.try_fast_label_names_json(9_000, 20_000, 0).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    for w in writers {
        w.await.unwrap();
    }
    checkpointer.await.unwrap();
    reader.await.unwrap();

    let expected_points = db.overview().written;
    assert_eq!(db.snapshot().series_count(), 64);
    assert!(expected_points >= 4 * 25 * 16);
    drop(db);

    let reopened = Database::open(cfg).unwrap();
    assert_eq!(reopened.snapshot().series_count(), 64);
    assert_eq!(reopened.overview().recovered, expected_points);
}

#[tokio::test]
async fn local_metered_read_charges_persist_across_restart_under_concurrency() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let t1: TenantId = "101".parse().unwrap();
    let t2: TenantId = "202".parse().unwrap();
    let make_tenant = |id: TenantId, name: &str| Tenant {
        ha: None,
        id,
        name: name.into(),
        state: State::Active,
        placement_id: String::new(),
        storage_binding: None,
        storage_binding_version: None,
        retention_hold: false,
        quotas: Quotas {
            cold_read_bytes: Some(1_000_000),
            samples_per_second: Some(100_000),
            ..Default::default()
        },
        policy: Default::default(),
    };
    let mut cfg = Config {
        cluster_id: "local-test".into(),
        data_dir: dir.path().into(),
        platform: Platform {
            tenants: vec![make_tenant(t1, "t1"), make_tenant(t2, "t2")],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.platform.auth.issuer = "iss".into();
    cfg.platform.auth.audience = "aud".into();
    cfg.platform.auth.key_ref = dir.path().join("jwt.key");
    std::fs::write(&cfg.platform.auth.key_ref, [7u8; 32])?;

    {
        let node = Local::open(cfg.clone())?;
        let now = now_ms();
        let make_ctx = |id: TenantId, action: Action, req: u8| {
            let record = node.record(id).unwrap();
            let grant = Grant {
                ingress: 0,
                actor: [1; 32],
                delegate: None,
                tenant: id,
                auth_epoch: record.auth_epoch,
                policy_version: record.policy_version,
                dictionary: record.dictionary,
                request: [req; 16],
                until: now + 60_000,
                action,
            };
            crate::tenant::auth::TenantContext {
                cluster: "local-test".into(),
                principal: crate::tenant::auth::Principal {
                    id,
                    subject: "u".into(),
                    delegated: false,
                    epoch: record.auth_epoch,
                    action,
                    until: now + 60_000,
                    request: [req; 16],
                    label_filters: Vec::new(),
                },
                record: Arc::new(record),
                grant,
                label_filters: Vec::new(),
            }
        };

        let mut tasks = Vec::new();
        for (idx, tenant) in [(1u8, t1), (2u8, t2)] {
            let node = node.clone();
            let ctx = make_ctx(tenant, Action::Read, idx);
            tasks.push(tokio::spawn(async move {
                node.charge(
                    &ctx,
                    Charge::Query {
                        id: ctx.grant.request,
                        expires: ctx.grant.until,
                    },
                )
                .await
                .unwrap();
                node.charge(
                    &ctx,
                    Charge::Read {
                        id: ctx.grant.request,
                        lease: [idx + 10; 16],
                        used: Usage {
                            requests: 3,
                            bytes: 4096,
                            decoded: 8192,
                            samples: 10,
                        },
                    },
                )
                .await
                .unwrap();
                node.charge(
                    &ctx,
                    Charge::Release {
                        id: ctx.grant.request,
                    },
                )
                .await
                .unwrap();
            }));
        }
        for task in tasks {
            task.await?;
        }
        drop(node);
    }

    // Reopen Local and verify both tenants' cold-read usage survived restart and queries were released.
    let reopened = Local::open(cfg)?;
    for tenant in [t1, t2] {
        let usage = serde_json::to_value(reopened.usage(tenant))?;
        assert_eq!(usage["chargedColdBytesTotal"], 4096);
        assert_eq!(usage["chargedRequestsTotal"], 3);
        assert_eq!(usage["concurrentQueries"], 0);
    }
    Ok(())
}

#[tokio::test]
async fn cardinality_zero_limits_and_max_series_preregister_isolation() {
    use crate::config::CardinalityConfig;

    let base_ts = 1_700_000_000_000i64;

    // 1. Seed one existing series, then test every Some(0) limit individually:
    //    existing series MUST keep accepting writes while all brand-new series are cleanly rejected.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(config(&dir)).unwrap();
    {
        let mut seed = Batch::default();
        let k = seed
            .key(&mut [(NAME, "existing_m"), ("env", "prod")])
            .unwrap();
        seed.push(k, SampleRef::float(base_ts, 1.0)).unwrap();
        assert_eq!(
            db.write_at(seed, base_ts + 1_000).await.unwrap().inserted,
            1
        );
    }

    let zero_cases = [
        (
            "max_series_per_metric=0",
            CardinalityConfig {
                max_series_per_metric: Some(0),
                ..Default::default()
            },
        ),
        (
            "max_values_per_label=0",
            CardinalityConfig {
                max_values_per_label: Some(0),
                ..Default::default()
            },
        ),
        (
            "max_label_names_per_series=0",
            CardinalityConfig {
                max_label_names_per_series: Some(0),
                ..Default::default()
            },
        ),
        (
            "max_label_value_len=0",
            CardinalityConfig {
                max_label_value_len: Some(0),
                ..Default::default()
            },
        ),
    ];

    for (idx, (label, card)) in zero_cases.into_iter().enumerate() {
        db.update_cardinality_config(card).unwrap();
        let t = base_ts + (idx as i64 + 1) * 10_000;
        let mut b = Batch::default();
        let k_ex = b.key(&mut [(NAME, "existing_m"), ("env", "prod")]).unwrap();
        b.push(k_ex, SampleRef::float(t, 2.0)).unwrap();
        let tag = format!("new_{idx}");
        let k_new = b.key(&mut [(NAME, "brand_new_m"), ("k", &tag)]).unwrap();
        b.push(k_new, SampleRef::float(t, 3.0)).unwrap();
        let out = db.write_at(b, t + 1_000).await.unwrap();
        assert_eq!(
            out.inserted, 1,
            "{label}: existing series must still insert"
        );
        assert_eq!(out.rejected, 1, "{label}: new series must be rejected");
    }
    assert_eq!(db.snapshot().series_count(), 1);

    // 2. Regression test: preregister_batch must NOT poison pending cardinality counts when
    //    `max_series` (`avail`) is exhausted before cardinality limits are reached!
    let dir2 = tempfile::tempdir().unwrap();
    let mut cfg2 = config(&dir2);
    cfg2.max_series = 2;
    cfg2.cardinality = CardinalityConfig {
        max_series_per_metric: Some(3),
        max_values_per_label: Some(3),
        ..Default::default()
    };
    let db2 = Database::open(cfg2).unwrap();
    let mut b = Batch::default();
    for i in 0..4usize {
        let env = format!("e{i}");
        let k = b.key(&mut [(NAME, "capped_m"), ("env", &env)]).unwrap();
        b.push(k, SampleRef::float(base_ts, i as f64)).unwrap();
    }
    let out = db2.write_at(b, base_ts + 1_000).await.unwrap();
    assert_eq!(out.inserted, 2);
    assert_eq!(out.rejected, 2);
    assert_eq!(
        out.first_error.as_deref(),
        Some("active series limit reached")
    );
    let cstat = db2.cardinality_status();
    assert_eq!(
        cstat.rejected_total, 0,
        "max_series exhaustion must not falsely count as cardinality rejection: {cstat:?}"
    );
}

#[tokio::test]
async fn cardinality_offender_flood_stays_strictly_bounded() {
    use crate::config::CardinalityConfig;

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.cardinality = CardinalityConfig {
        max_series_per_metric: Some(0),
        max_values_per_label: Some(0),
        max_label_value_len: Some(128),
        ..Default::default()
    };
    let db = Database::open(cfg).unwrap();
    let base_ts = 1_700_000_000_000i64;

    // Flood 10,000 unique rejected metric names + huge 8 KiB metric/label names across batches.
    let pad = "x".repeat(8_000);
    for chunk in 0..50usize {
        let mut b = Batch::default();
        for j in 0..200usize {
            let id = chunk * 200 + j;
            let metric = if id % 100 == 0 {
                format!("huge_metric_{id}_{pad}")
            } else {
                format!("flood_metric_{id}")
            };
            let k = b.key(&mut [(NAME, &metric), ("env", "e")]).unwrap();
            b.push(k, SampleRef::float(base_ts + chunk as i64, id as f64))
                .unwrap();
        }
        let out = db.write_at(b, base_ts + 10_000).await.unwrap();
        assert_eq!(out.inserted, 0);
        assert_eq!(out.rejected, 200);
    }

    // Flood unique rejected label names as well.
    db.update_cardinality_config(CardinalityConfig {
        max_values_per_label: Some(0),
        ..Default::default()
    })
    .unwrap();
    for chunk in 0..10usize {
        let mut b = Batch::default();
        for j in 0..200usize {
            let id = chunk * 200 + j;
            let lbl = if id % 50 == 0 {
                format!("huge_lbl_{id}_{pad}")
            } else {
                format!("flood_lbl_{id}")
            };
            let k = b.key(&mut [(NAME, "lbl_flood_m"), (&lbl, "v")]).unwrap();
            b.push(k, SampleRef::float(base_ts + 20_000, id as f64))
                .unwrap();
        }
        let out = db.write_at(b, base_ts + 30_000).await.unwrap();
        assert_eq!(out.rejected, 200);
    }

    let status = db.cardinality_status();
    assert_eq!(status.rejected_total, 12_000);
    assert!(
        status.top_offending_metrics.len() <= 256,
        "offending metrics must stay capped at <= 256, got {}",
        status.top_offending_metrics.len()
    );
    assert!(
        status.top_offending_labels.len() <= 256,
        "offending labels must stay capped at <= 256, got {}",
        status.top_offending_labels.len()
    );
    assert!(status.recent_rejections.len() <= 64);
    for entry in status
        .top_offending_metrics
        .iter()
        .chain(&status.top_offending_labels)
    {
        assert!(
            entry.name.len() <= 256,
            "offender name must be truncated <= 256B, got {}B",
            entry.name.len()
        );
    }
    for ev in &status.recent_rejections {
        assert!(
            ev.target.len() <= 256,
            "event target must be truncated <= 256B, got {}B",
            ev.target.len()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_8_thread_cardinality_exemplars_and_hot_reload_stress() {
    use crate::{
        config::{CardinalityConfig, ExemplarConfig, ExemplarMode},
        ingest::remote,
        wire,
    };
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let dir = tempfile::tempdir().unwrap();
    let now = super::super::now_ms();
    let base_ts = now - 60_000;
    let mut initial_card = CardinalityConfig {
        max_series_per_metric: Some(8),
        max_values_per_label: Some(64),
        max_label_names_per_series: Some(8),
        max_label_value_len: Some(64),
        ..Default::default()
    };
    initial_card.metric_limits.insert("healthy_a".into(), 100);
    initial_card.metric_limits.insert("healthy_b".into(), 100);

    let mut cfg = config(&dir);
    cfg.expected_series = 256;
    cfg.cardinality = initial_card;
    cfg.exemplars = ExemplarConfig {
        mode: ExemplarMode::Store,
        max_entries: 64,
        retention: Duration::from_secs(3600),
    };
    let db = Database::open(cfg).unwrap();

    // Seed pre-registered existing series (including one on the runaway metric!) that MUST keep
    // accepting samples continuously regardless of cardinality saturation or hot reloads.
    {
        let mut seed = Batch::default();
        for i in 0..8usize {
            let tag = format!("seed_{i}");
            let k = seed
                .key(&mut [(NAME, "runaway_burst"), ("uid", &tag)])
                .unwrap();
            seed.push(k, SampleRef::float(base_ts, i as f64)).unwrap();
        }
        let kh0 = seed.key(&mut [(NAME, "healthy_a"), ("slot", "0")]).unwrap();
        let kh1 = seed.key(&mut [(NAME, "healthy_b"), ("slot", "0")]).unwrap();
        seed.push(kh0, SampleRef::float(base_ts, 1.0)).unwrap();
        seed.push(kh1, SampleRef::float(base_ts, 2.0)).unwrap();
        assert_eq!(db.write_at(seed, now).await.unwrap().inserted, 10);
    }

    let healthy_inserted = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();

    // Threads 1-2: Runaway high-cardinality attackers (new uids + shape violations + unique metrics).
    for attacker in 0..2usize {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..40usize {
                let mut b = Batch::default();
                let ts = base_ts + 5_000 + (round as i64) * 50;
                for j in 0..20usize {
                    let uid = format!("atk_{attacker}_{round}_{j}");
                    let k = b
                        .key(&mut [(NAME, "runaway_burst"), ("uid", &uid)])
                        .unwrap();
                    b.push(k, SampleRef::float(ts, j as f64)).unwrap();
                }
                let long_val = "z".repeat(96);
                let ks = b
                    .key(&mut [(NAME, "shape_attacker"), ("bad", &long_val)])
                    .unwrap();
                b.push(ks, SampleRef::float(ts, 1.0)).unwrap();
                // Trigger per-label value cardinality saturation on an isolated attacker label.
                for j in 0..4usize {
                    let lbl_m = format!("atk_lbl_metric_{attacker}_{round}_{j}");
                    let lbl_v = format!("lv_{attacker}_{round}_{j}");
                    let kl = b
                        .key(&mut [(NAME, &lbl_m), ("attacker_lbl", &lbl_v)])
                        .unwrap();
                    b.push(kl, SampleRef::float(ts, 2.0 + j as f64)).unwrap();
                }
                let _ = db.write_at(b, now).await.unwrap();
            }
        }));
    }

    // Threads 3-4: Healthy sibling writers + existing-series updates (MUST achieve 100% delivery!).
    for w in 0..2usize {
        let db = db.clone();
        let ok_cnt = healthy_inserted.clone();
        tasks.push(tokio::spawn(async move {
            let metric = if w == 0 { "healthy_a" } else { "healthy_b" };
            let seed_uid = format!("seed_{w}");
            for round in 0..40usize {
                let mut b = Batch::default();
                let ts = base_ts + 10_000 + (round as i64) * 100 + w as i64;
                let slot = format!("s_{}", round % 4);
                let kh = b.key(&mut [(NAME, metric), ("slot", &slot)]).unwrap();
                b.push(kh, SampleRef::float(ts, round as f64)).unwrap();
                // Existing series of saturated runaway metric MUST still accept updates!
                let ke = b
                    .key(&mut [(NAME, "runaway_burst"), ("uid", &seed_uid)])
                    .unwrap();
                b.push(ke, SampleRef::float(ts, 100.0 + round as f64))
                    .unwrap();
                let out = db.write_at(b, now).await.unwrap();
                assert_eq!(
                    out.rejected, 0,
                    "healthy sibling or existing series was rejected under attack: {out:?}"
                );
                ok_cnt.fetch_add(out.inserted, Relaxed);
            }
        }));
    }

    // Threads 5-6: Remote Write v1 exemplar ingestors + exemplar queries.
    for ex_w in 0..2usize {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..30usize {
                let ts = base_ts + 20_000 + (round as i64) * 100 + ex_w as i64;
                let body = wire::WriteRequest {
                    timeseries: vec![wire::TimeSeries {
                        labels: vec![
                            wire::Label {
                                name: NAME.into(),
                                value: if ex_w == 0 {
                                    "healthy_a".into()
                                } else {
                                    "healthy_b".into()
                                },
                            },
                            wire::Label {
                                name: "slot".into(),
                                value: "0".into(),
                            },
                        ],
                        samples: vec![wire::Sample {
                            value: round as f64,
                            timestamp: ts,
                            ..Default::default()
                        }],
                        exemplars: vec![wire::Exemplar {
                            labels: vec![wire::Label {
                                name: "trace_id".into(),
                                value: format!("tr-{ex_w}-{round}"),
                            }],
                            value: if round % 10 == 0 {
                                f64::NAN
                            } else {
                                round as f64
                            },
                            timestamp: ts,
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let raw = prost::Message::encode_to_vec(&body);
                let _ = remote::write_protobuf(&db, &raw, remote::Version::V1, now).await;
                let _ = db.snapshot().query_exemplars::<fn(usize, &str) -> bool>(
                    &[],
                    base_ts,
                    now + 60_000,
                    16,
                );
            }
        }));
    }

    // Thread 7: Live update_runtime_config hot-reloader (tightens/loosens limits + shrinks exemplars).
    {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..30usize {
                let mut next = db.runtime_controls();
                next.cardinality.max_series_per_metric = Some(if step % 2 == 0 { 8 } else { 12 });
                next.cardinality.max_values_per_label = Some(if step % 2 == 0 { 64 } else { 80 });
                next.cardinality
                    .metric_limits
                    .insert("healthy_a".into(), 100);
                next.cardinality
                    .metric_limits
                    .insert("healthy_b".into(), 100);
                next.exemplars.max_entries = if step % 3 == 0 { 16 } else { 64 };
                next.exemplars.retention =
                    Duration::from_secs(if step % 4 == 0 { 300 } else { 3600 });
                db.update_runtime_config(next).unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }));
    }

    // Thread 8: Periodic checkpoint + cardinality/TSDB status observer.
    {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..10usize {
                let cs = db.cardinality_status();
                assert!(cs.top_offending_metrics.len() <= 256);
                assert!(cs.top_offending_labels.len() <= 256);
                assert!(cs.recent_rejections.len() <= 64);
                let _ = db.tsdb_status(10);
                if step % 3 == 0 {
                    let _ = db.checkpoint().await;
                }
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        for t in tasks {
            t.await.unwrap();
        }
    })
    .await
    .expect("8-thread concurrent cardinality/exemplar/reload stress timed out or deadlocked");

    assert_eq!(
        healthy_inserted.load(Relaxed),
        2 * 40 * 2,
        "100% of healthy sibling and existing-series writes must succeed"
    );
    let final_status = db.cardinality_status();
    assert!(final_status.rejected_metric > 0);
    assert!(final_status.rejected_label > 0);
    assert!(final_status.rejected_shape > 0);
    assert!(final_status.rejected_total > 0);
    assert!(final_status.top_offending_metrics.len() <= 256);
    assert!(final_status.top_offending_labels.len() <= 256);
    assert!(db.overview().exemplars_stored <= db.exemplar_config().max_entries);
}

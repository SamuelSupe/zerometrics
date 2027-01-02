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

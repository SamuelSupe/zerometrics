use super::*;
use crate::model::{DELTA, NAME, SampleRef};
use std::time::Duration;

mod hardening;
mod prop;
mod runs;
mod upgrade_compat;
mod v07;

fn config(dir: &tempfile::TempDir) -> Config {
    Config {
        data_dir: dir.path().into(),
        expected_series: 16,
        ..Default::default()
    }
}
fn batch(times: &[i64]) -> Batch {
    let mut b = Batch::default();
    let k = b.key(&mut [(NAME, "temperature"), ("unit", "C")]).unwrap();
    for &t in times {
        b.push(k, SampleRef::float(t, t as f64)).unwrap();
    }
    b
}
fn delta(start: u64, end: i64, amount: f64) -> Batch {
    let mut b = Batch::default();
    let k = b.key(&mut [(NAME, "events_total")]).unwrap();
    b.push_timed(k, end, amount, start * 1_000_000, 0, DELTA, &[])
        .unwrap();
    b
}
fn times(s: &Snapshot) -> Vec<i64> {
    s.raw(&[0], i64::MIN, i64::MAX).unwrap()[0]
        .iter()
        .map(|p| p.ts)
        .collect()
}

#[test]
fn replica_image_keeps_its_window_and_series_budget_across_later_commands() -> Result<()> {
    use replica::{Replica, Shared};
    let work = tempfile::tempdir()?;
    let image = tempfile::tempdir()?;
    let mut cfg = config(&work);
    cfg.quotas.new_series_per_second = Some(1);
    cfg.tiers.push(crate::config::Tier {
        name: "minute".into(),
        interval: Duration::from_secs(60),
        retention: Duration::from_secs(180),
        rules: vec![],
        storage: Default::default(),
    });
    let shared = Shared::new(
        1,
        object::Pool::new(&cfg.platform, "test", work.path()),
        Arc::new(replica::NoopWindows),
    );
    let mut db = Replica::open(cfg.clone(), &shared, work.path(), true)?;
    db.commit(batch(&[59_000]), 59_000)?;
    db.maintenance(60_000, i64::MAX)?;
    let local = db.snapshot(60_000).state.rollups["minute"][&60_000].parts[0]
        .file
        .clone();
    db.commit(batch(&[245_000]), 245_000)?;
    let bytes = std::fs::metadata(work.path().join("series.log"))?.len();
    let mut cut = db.image_cut();

    // Expire the old window and consume the next series allowance while
    // the snapshot worker still owns an unsealed head.
    assert!(!db.maintenance_conflicts(245_000));
    db.maintenance(245_000, i64::MAX)?;
    assert!(db.snapshot(245_000).state.rollups["minute"].is_empty());
    assert_eq!(
        db.commit(delta(245_000, 245_001, 1.0), 245_001)?.0.inserted,
        1
    );
    let (manifest, members) = cut.files(0)?;
    std::fs::write(image.path().join("MANIFEST"), manifest)?;
    for file in members {
        std::fs::copy(work.path().join(&file), image.path().join(file))?;
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(image.path().join("series.log"))?
        .set_len(bytes)?;
    drop(cut);
    assert!(!work.path().join(local).exists());
    let mut restored = Replica::open(cfg, &shared, image.path(), true)?;
    let view = restored.snapshot(245_000);
    assert_eq!(times(&view), [59_000, 245_000]);
    assert!(view.state.rollups["minute"].contains_key(&60_000));
    assert_eq!(restored.series(), 1);
    assert_eq!(
        restored
            .commit(delta(245_000, 245_001, 1.0), 245_001)?
            .0
            .inserted,
        1
    );
    Ok(())
}

#[tokio::test]
async fn warmed_blocks_obey_snapshot_and_selection_budget_through_backfill() {
    for mib in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            query_block_cache_mib: mib,
            ..config(&dir)
        })
        .unwrap();
        let read = |snapshot: &Snapshot, mut left: usize| -> anyhow::Result<Vec<i64>> {
            let spans = snapshot.float_spans(&[0], 10, 100, &mut left, || Ok(()))?;
            let s = spans[0].as_ref().unwrap();
            Ok(s.bits(&mut Vec::new())
                .iter()
                .enumerate()
                .map(|(i, &b)| {
                    let ts = s.time(i);
                    assert_eq!(b, (ts as f64).to_bits());
                    ts
                })
                .collect())
        };
        db.write_at(batch(&[5, 10, 20, 30]), 100).await.unwrap();
        db.checkpoint().await.unwrap();
        let old = db.snapshot();
        assert_eq!(read(&old, 48).unwrap(), [10, 20, 30]);
        assert!(read(&old, 47).is_err());
        assert_eq!(db.query_block_bytes() > 0, mib > 0);
        db.write_at(batch(&[15, 45]), 100).await.unwrap();
        let with_head = db.snapshot();
        db.write_at(batch(&[25, 110]), 120).await.unwrap();
        db.checkpoint().await.unwrap();
        assert_eq!(read(&db.snapshot(), 96).unwrap(), [10, 15, 20, 25, 30, 45]);
        assert_eq!(read(&with_head, 80).unwrap(), [10, 15, 20, 30, 45]);
        assert_eq!(read(&old, 48).unwrap(), [10, 20, 30]);
        assert!(db.query_block_bytes() <= mib * 1024 * 1024);
    }
}

#[tokio::test]
async fn repeated_scrapes_with_reordered_missing_and_new_hosts_replay_to_the_right_series() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    let db = Database::open(cfg.clone()).unwrap();
    let scrape = |ts, hosts: &[u32]| {
        let mut b = Batch::default();
        for &host in hosts {
            let instance = format!("host-{host:04}");
            let key = b
                .key(&mut [(NAME, "requests_total"), ("instance", &instance)])
                .unwrap();
            b.push(key, SampleRef::float(ts, (host as i64 * 100 + ts) as f64))
                .unwrap();
        }
        b
    };
    let all: Vec<_> = (0..2048).collect();
    let changed = [0, 1, 2, 4, 3, 5, 6, 2048, 8, 9, 10, 2047];
    db.write_at(scrape(10, &all), 10).await.unwrap();
    db.write_at(scrape(20, &changed), 20).await.unwrap();
    db.write_at(scrape(30, &all), 30).await.unwrap();
    // A retry crosses an existing run, then fills exactly the missing keys.
    let result = db.write_at(scrape(20, &all), 30).await.unwrap();
    assert_eq!(result.duplicate, changed.len() - 1);
    assert_eq!(result.inserted, all.len() + 1 - changed.len());
    drop(db);
    let reopened = Database::open(cfg).unwrap();
    let ids: Vec<_> = (0..=2048).collect();
    let rows = reopened.snapshot().raw(&ids, 0, 30).unwrap();
    for (id, points) in ids.iter().zip(rows) {
        let expected: &[i64] = if *id == 2048 { &[20] } else { &[10, 20, 30] };
        assert_eq!(points.iter().map(|p| p.ts).collect::<Vec<_>>(), expected);
        for p in points {
            assert_eq!(p.value(), (*id as i64 * 100 + p.ts) as f64);
        }
    }
}

#[tokio::test]
async fn persisted_postings_follow_only_the_verified_dictionary_prefix() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let streams = |location: &str, range: std::ops::Range<usize>| {
        let mut batch = Batch::default();
        for id in range {
            let key = batch
                .key(&mut [
                    (NAME, "jobs"),
                    ("site", location),
                    ("pod", &id.to_string()),
                    ("shard", &(id % 7).to_string()),
                ])
                .unwrap();
            batch.push(key, SampleRef::float(10, id as f64)).unwrap();
        }
        batch
    };
    let select = |db: &Database, name: &str, value: &str| {
        let filter = crate::catalog::Matcher {
            name: name.into(),
            op: 0,
            value: value.into(),
        }
        .compile()
        .unwrap();
        db.snapshot().matching(&[filter])
    };
    for (tmp, site) in [(&a, "东京"), (&b, "北京")] {
        let db = Database::open(config(tmp)).unwrap();
        db.write_at(streams(site, 0..301), 10).await.unwrap();
        db.checkpoint().await.unwrap();
    }
    let path = a.path().join("postings.idx");
    let mut image = std::fs::read(&path).unwrap();
    {
        let db = Database::open(config(&a)).unwrap();
        assert_eq!(db.catalog(|c| c.indexed_on_open()), 301);
        assert_eq!(select(&db, "site", "东京").len(), 301);
        assert_eq!(select(&db, "shard", "0").len(), 43);
        assert_eq!(select(&db, "pod", "300"), [300]);
        db.write_at(streams("东京", 301..302), 10).await.unwrap();
    }
    {
        let db = Database::open(config(&a)).unwrap();
        assert_eq!(db.catalog(|c| c.indexed_on_open()), 301);
        assert_eq!(select(&db, "site", "东京").len(), 302);
        assert_eq!(select(&db, "shard", "0").len(), 44);
        assert_eq!(select(&db, "pod", "301"), [301]);
    }
    // An unrelated but internally valid index must not bind to this directory.
    std::fs::write(b.path().join("postings.idx"), &image).unwrap();
    {
        let db = Database::open(config(&b)).unwrap();
        assert_eq!(db.catalog(|c| c.indexed_on_open()), 0);
        assert_eq!(select(&db, "site", "北京").len(), 301);
        assert!(select(&db, "site", "东京").is_empty());
    }
    image[20] ^= 0x10;
    for bytes in [&image[..], &image[..15]] {
        std::fs::write(&path, bytes).unwrap();
        let db = Database::open(config(&a)).unwrap();
        assert_eq!(db.catalog(|c| c.indexed_on_open()), 0);
        assert_eq!(select(&db, "site", "东京").len(), 302);
        assert_eq!(select(&db, "pod", "301"), [301]);
    }
}

#[tokio::test]
async fn pending_and_frozen_visibility_replay_and_dedup() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    {
        let db = Database::open(cfg.clone()).unwrap();
        assert!(Database::open(cfg.clone()).is_err());
        db.write_at(batch(&[5, 15, 25]), 30).await.unwrap();
        let old = db.snapshot();
        let outcome = db.write_at(batch(&[10, 10, 15, 20]), 30).await.unwrap();
        assert_eq!(
            (outcome.inserted, outcome.duplicate, outcome.late),
            (2, 2, 2)
        );
        assert_eq!(times(&old), [5, 15, 25]);
        let current = db.snapshot();
        db.checkpoint().await.unwrap();
        db.write_at(batch(&[30]), 30).await.unwrap();
        assert_eq!(times(&current), [5, 10, 15, 20, 25]);
        assert_eq!(times(&db.snapshot()), [5, 10, 15, 20, 25, 30]);
    }
    let db = Database::open(cfg).unwrap();
    assert_eq!(db.overview().recovered, 6);
    assert_eq!(
        db.write_at(batch(&[10, 25, 30]), 30)
            .await
            .unwrap()
            .duplicate,
        3
    );
    assert_eq!(times(&db.snapshot()), [5, 10, 15, 20, 25, 30]);
}

#[tokio::test]
async fn checkpoint_reclaims_old_segments_without_invalidating_readers() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    let db = Database::open(cfg.clone()).unwrap();
    db.write_at(batch(&[1]), 99).await.unwrap();
    db.checkpoint().await.unwrap();
    let before = db.snapshot();
    for i in 2..=7 {
        db.write_at(batch(&[i]), 99).await.unwrap();
        db.checkpoint().await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while db.overview().merges == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(times(&before), [1]);
    drop(before);
    assert_eq!(times(&db.snapshot()), [1, 2, 3, 4, 5, 6, 7]);
    drop(db);
    let db = Database::open(cfg).unwrap();
    assert_eq!(times(&db.snapshot()), [1, 2, 3, 4, 5, 6, 7]);
}

#[tokio::test]
async fn overlap_and_duplicate_after_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    let db = Database::open(cfg.clone()).unwrap();
    db.write_at(delta(1, 10, 10.), 30).await.unwrap();
    db.write_at(delta(20, 30, 4.), 30).await.unwrap();
    db.checkpoint().await.unwrap();
    drop(db);
    let db = Database::open(cfg).unwrap();
    assert_eq!(
        db.write_at(delta(20, 30, 4.), 30).await.unwrap().duplicate,
        1
    );
    assert_eq!(
        db.write_at(delta(19, 21, 4.), 30).await.unwrap().rejected,
        1
    );
    assert_eq!(
        db.write_at(delta(10, 20, 6.), 30).await.unwrap().inserted,
        1
    );
    assert_eq!(times(&db.snapshot()), [10, 20, 30]);
}

#[tokio::test]
async fn exact_backfill_limit_and_concurrent_retries() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Database::open(config(&tmp)).unwrap();
    let r = db.write_at(batch(&[0, 1]), 7_200_001).await.unwrap();
    assert_eq!((r.inserted, r.rejected), (1, 1));
    let mut jobs = vec![];
    for _ in 0..32 {
        let db = db.clone();
        jobs.push(tokio::spawn(async move {
            db.write_at(batch(&[2, 3, 4]), 5).await.unwrap()
        }));
    }
    let mut n = 0;
    for task in jobs {
        n += task.await.unwrap().inserted;
    }
    assert_eq!(n, 3);
    assert_eq!(times(&db.snapshot()), [1, 2, 3, 4]);
}

#[tokio::test]
async fn query_wire_rows_match_snapshot_across_head_backfill_and_delta_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    let db = Database::open(cfg).unwrap();
    let times: Vec<_> = (0..600).map(|i| 1000 + 10 * i).collect();
    db.write_at(batch(&times), 8000).await.unwrap();
    db.write_at(delta(1, 10, 10.), 8000).await.unwrap();
    db.write_at(delta(20, 30, 4.), 8000).await.unwrap();
    db.checkpoint().await.unwrap();
    let old = db.snapshot();
    db.write_at(delta(10, 20, 6.), 8000).await.unwrap();
    db.write_at(batch(&[2001, 7000, 7010, 7030]), 8000)
        .await
        .unwrap();
    let current = db.snapshot();
    db.checkpoint().await.unwrap();
    for snapshot in [old, current, db.snapshot()] {
        for (lo, hi) in [(0, 9000), (15, 7000), (30, 30), (1996, 7008), (8000, 8001)] {
            let expected = snapshot.read(&[0, 1], lo, hi).unwrap();
            let rows = snapshot
                .query_rows(&[0, 1], lo, hi, 1 << 20, || Ok(()))
                .unwrap();
            for (row, want) in rows.into_iter().zip(expected) {
                match row {
                    Selected::Plain(v) => assert_eq!(
                        v,
                        want.iter()
                            .map(|p| [p.ts as u64, p.bits])
                            .collect::<Vec<_>>()
                    ),
                    Selected::Detailed(v) => assert_eq!(v, want),
                }
            }
        }
        assert!(snapshot.query_rows(&[0], 0, 8000, 64, || Ok(())).is_err());
    }
}

#[tokio::test]
async fn corrupt_sealed_payload_prevents_recovery_in_full_mode_and_fails_on_read_by_default() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    assert_eq!(
        cfg.verify_segments,
        crate::config::VerifySegments::FooterAndIndex
    );
    let db = Database::open(cfg.clone()).unwrap();
    db.write_at(batch(&[1, 2, 3]), 3).await.unwrap();
    db.checkpoint().await.unwrap();
    drop(db);
    let m = Manifest::open(tmp.path()).unwrap();
    let path = tmp.path().join(&m.parts[0].file);
    let mut data = fs::read(&path).unwrap();
    data[0] ^= 1;
    fs::write(path, data).unwrap();

    // Opt-in Full verification catches corrupt data pages immediately at startup.
    let full_cfg = Config {
        verify_segments: crate::config::VerifySegments::Full,
        ..cfg.clone()
    };
    let e = Database::open(full_cfg)
        .err()
        .expect("corrupt page should fail startup in Full verify mode");
    assert!(format!("{e:#}").contains("corrupt page"));

    // Default FooterAndIndex opens quickly while still CRC-verifying data pages on every read.
    let reopened = Database::open(cfg).unwrap();
    let snap = reopened.snapshot();
    let read_err = snap
        .query_rows(&[0], i64::MIN, i64::MAX, 1 << 20, || Ok(()))
        .err()
        .expect("corrupt page must fail on query read");
    assert!(format!("{read_err:#}").contains("corrupt page"));
}

#[tokio::test]
async fn label_metadata_fast_path_matches_exact_windows_across_head_and_segments() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp);
    let db = Database::open(cfg.clone()).unwrap();
    let make = |rows: &[(&str, &str, i64, f64)]| {
        let mut b = Batch::default();
        for &(svc, host, ts, v) in rows {
            let k = b
                .key(&mut [(NAME, "req"), ("service", svc), ("host", host)])
                .unwrap();
            b.push(k, SampleRef::float(ts, v)).unwrap();
        }
        b
    };
    // Segment 1: t in [1000, 2000], svc-a (host-0) & svc-b (host-1)
    db.write_at(
        make(&[
            ("svc-a", "host-0", 1000, 1.0),
            ("svc-b", "host-1", 2000, 2.0),
        ]),
        3000,
    )
    .await
    .unwrap();
    db.checkpoint().await.unwrap();
    // Active head: t in [5000, 6000], svc-b (host-1) & svc-c (host-2)
    db.write_at(
        make(&[
            ("svc-b", "host-1", 5000, 3.0),
            ("svc-c", "host-2", 6000, 4.0),
        ]),
        6000,
    )
    .await
    .unwrap();

    let check_all = |snap: &Snapshot| {
        let set = |xs: &[&str]| -> std::collections::BTreeSet<String> {
            xs.iter().map(|s| (*s).to_owned()).collect()
        };
        // Full contained range (hits contained bitmap for both segment & head)
        assert_eq!(
            snap.label_values("service", None, 0, 10_000, || Ok(()))
                .unwrap(),
            set(&["svc-a", "svc-b", "svc-c"])
        );
        // Narrow partial window inside segment 1 only (only svc-a at t=1000)
        assert_eq!(
            snap.label_values("service", None, 900, 1500, || Ok(()))
                .unwrap(),
            set(&["svc-a"])
        );
        // Narrow partial window inside segment 1 (only svc-b at t=2000)
        assert_eq!(
            snap.label_values("service", None, 1500, 2500, || Ok(()))
                .unwrap(),
            set(&["svc-b"])
        );
        // Gap between segment and head
        assert_eq!(
            snap.label_values("service", None, 2500, 4500, || Ok(()))
                .unwrap(),
            set(&[])
        );
        // Partial window inside active head (only svc-c at t=6000)
        assert_eq!(
            snap.label_values("service", None, 5500, 6500, || Ok(()))
                .unwrap(),
            set(&["svc-c"])
        );
        // Label names in gap vs populated
        assert_eq!(
            snap.label_names(None, 2500, 4500, || Ok(())).unwrap(),
            set(&[])
        );
        assert_eq!(
            snap.label_names(None, 5500, 6500, || Ok(())).unwrap(),
            set(&["__name__", "host", "service"])
        );
        // Explicit matched subset
        let matched = snap.matching(&[crate::catalog::Matcher {
            name: "host".into(),
            op: 0,
            value: "host-1".into(),
        }
        .compile()
        .unwrap()]);
        assert_eq!(
            snap.label_values("service", Some(&matched), 0, 10_000, || Ok(()))
                .unwrap(),
            set(&["svc-b"])
        );
        assert_eq!(
            snap.label_values("service", Some(&matched), 900, 1500, || Ok(()))
                .unwrap(),
            set(&[])
        );
    };

    check_all(&db.snapshot());
    // Reopen from disk (ZMSEG002 + WAL replay) and verify identical behavior.
    drop(db);
    let reopened = Database::open(cfg).unwrap();
    check_all(&reopened.snapshot());
}

#[tokio::test]
async fn fast_label_json_stamps_cache_and_edge_cases() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        query_block_cache_mib: 4,
        ..config(&dir)
    };
    let db = Database::open(cfg.clone()).unwrap();

    // Two series share service="svc-shared":
    //   first series (id 0) only has points at t=1000,2000 (misses narrow window [5500,6500]),
    //   second series (id 1) has points at t=1000,2000,6000 (hits narrow window [5500,6500]).
    // Third series has a label value requiring JSON escaping (quotes & backslash).
    let mut b = Batch::default();
    let k0 = b
        .key(&mut [
            (NAME, "http_total"),
            ("service", "svc-shared"),
            ("host", "h0"),
        ])
        .unwrap();
    let k1 = b
        .key(&mut [
            (NAME, "http_total"),
            ("service", "svc-shared"),
            ("host", "h1"),
        ])
        .unwrap();
    let k2 = b
        .key(&mut [
            (NAME, "http_total"),
            ("service", "svc\"esc\\x"),
            ("host", "h2"),
        ])
        .unwrap();
    b.push(k0, SampleRef::float(1000, 1.0)).unwrap();
    b.push(k0, SampleRef::float(2000, 2.0)).unwrap();
    b.push(k1, SampleRef::float(1000, 1.0)).unwrap();
    b.push(k1, SampleRef::float(2000, 2.0)).unwrap();
    b.push(k1, SampleRef::float(6000, 3.0)).unwrap();
    b.push(k2, SampleRef::float(1000, 1.0)).unwrap();
    b.push(k2, SampleRef::float(6000, 2.0)).unwrap();
    db.write_at(b, 6000).await.unwrap();
    db.checkpoint().await.unwrap();

    let snap = db.snapshot();
    let parse_data = |bytes: Vec<u8>| -> Vec<String> {
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["status"], "success");
        v["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x.as_str().unwrap().to_owned())
            .collect()
    };

    // Wide contained window hits try_fast directly (zero BTreeSet / zero String clone).
    let wide = snap
        .try_fast_label_values_json("service", 0, 10_000, 0)
        .unwrap()
        .expect("contained wide window should use fast path");
    assert_eq!(parse_data(wide), vec!["svc\"esc\\x", "svc-shared"]);

    // Limit truncation on fast path.
    let limited = snap
        .try_fast_label_values_json("service", 0, 10_000, 1)
        .unwrap()
        .expect("limited wide window should use fast path");
    assert_eq!(parse_data(limited), vec!["svc\"esc\\x"]);

    // Cold narrow window [5500, 6500]: first try_fast returns None (cold cache),
    // blocking label_values_json warms PageStamps AND exercises missed-first fallback for svc-shared!
    assert!(
        snap.try_fast_label_values_json("service", 5500, 6500, 0)
            .unwrap()
            .is_none()
    );
    let narrow = snap
        .label_values_json("service", None, 5500, 6500, 0, &[], || Ok(()))
        .unwrap();
    assert_eq!(parse_data(narrow), vec!["svc\"esc\\x", "svc-shared"]);
    assert!(db.query_block_bytes() > 0);
    assert!(db.query_block_bytes() <= 4 * 1024 * 1024);

    // Narrow window where first ID of every value hits [900, 1500]: now cached in PageStamps,
    // so try_fast succeeds purely from memory with zero disk I/O!
    let cached_fast = snap
        .try_fast_label_values_json("service", 900, 1500, 0)
        .unwrap()
        .expect("warmed PageStamps should satisfy fast narrow window");
    assert_eq!(parse_data(cached_fast), vec!["svc\"esc\\x", "svc-shared"]);

    // Narrow window in gap [2500, 5000]: exact empty result.
    let gap = snap
        .label_values_json("service", None, 2500, 5000, 0, &[], || Ok(()))
        .unwrap();
    assert!(parse_data(gap).is_empty());

    // Label names: wide fast path, cached narrow fast path, and gap.
    let names_wide = snap
        .try_fast_label_names_json(0, 10_000, 0)
        .unwrap()
        .expect("contained label_names should use fast path");
    assert_eq!(parse_data(names_wide), vec!["__name__", "host", "service"]);

    let names_narrow = snap
        .try_fast_label_names_json(900, 1500, 0)
        .unwrap()
        .expect("warmed narrow label_names should use fast path");
    assert_eq!(
        parse_data(names_narrow),
        vec!["__name__", "host", "service"]
    );

    // Upgrading PageStamps -> decoded float Page via float_spans must preserve exactness and budget.
    let mut left = 1024 * 1024;
    let spans = snap
        .float_spans(&[0, 1, 2], 0, 10_000, &mut left, || Ok(()))
        .unwrap();
    assert_eq!(spans.len(), 3);
    let after_upgrade = snap
        .try_fast_label_values_json("service", 900, 1500, 0)
        .unwrap()
        .expect("upgraded Page should still satisfy fast narrow window");
    assert_eq!(parse_data(after_upgrade), vec!["svc\"esc\\x", "svc-shared"]);
    assert!(db.query_block_bytes() <= 4 * 1024 * 1024);
}

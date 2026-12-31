use crate::{
    catalog::Matcher,
    config::Config,
    model::{self, Batch, DELTA, HISTOGRAM, MetricKind, NAME, SampleRef},
    query::{Query, evaluate},
    storage::{Database, Snapshot, now_ms},
    wire::{Count, Histogram, Span},
};
use anyhow::Result;
use prost::Message;
use std::{sync::Arc, time::Duration};

const MIN: i64 = 60_000;
fn db_config(tmp: &tempfile::TempDir, yaml: &str) -> Config {
    let mut c: Config = serde_yaml_ng::from_str(yaml).unwrap();
    c.data_dir = tmp.path().into();
    c.expected_series = 8;
    c
}
#[test]
fn prepared_archive_is_invisible_until_commit_and_invalidated_by_backfill() -> Result<()> {
    use crate::storage::{
        object,
        replica::{Replica, Shared},
    };
    for late in [false, true] {
        let tmp = tempfile::tempdir()?;
        let cfg = db_config(
            &tmp,
            r#"
backfill_window: 2m
tiers:
  - name: minute
    interval: 1m
    retention: 1d
    storage: { type: object, evict_after: 2m }
    rules:
      - { metric: cpu, kind: gauge, stats: [last] }
"#,
        );
        let shared = Shared::new(
            1,
            object::Pool::new(&cfg.platform, "test", tmp.path()),
            Arc::new(crate::storage::replica::NoopWindows),
        );
        let mut db = Replica::open(cfg, &shared, tmp.path(), true)?;
        db.commit(samples("cpu", "a", &[(55_000, 1.)]), 55_000)?;
        assert!(!db.needs_preview_cut(149_999));
        assert!(db.needs_preview_cut(150_000));
        let mut raw = db.freeze();
        assert_eq!(one(&db.snapshot(150_000), "cpu", 55_000), 1.);
        raw.seal(0)?;
        let slot = Arc::new(tokio::sync::Semaphore::new(1));
        db.prepare_window(160_000, &slot, 80);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !db.preparing_finished().unwrap() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        let before = db.snapshot(160_000);
        assert_eq!(before.rollup_window_count("minute"), 0);
        assert_eq!(one(&before, "cpu:zm:minute:last", MIN), 1.);
        if late {
            assert_eq!(
                db.commit(samples("cpu", "a", &[(59_000, 42.)]), 170_000)?
                    .0
                    .inserted,
                1
            );
        }
        assert!(!db.needs_preview_cut(179_999));
        assert!(!db.maintenance_due(179_999, i64::MAX));
        assert!(db.maintenance_due(180_000, i64::MAX));
        if !late {
            // A busy worker may run the next tick more than one maintenance
            // period after the window closed, before maintenance starts.
            db.prepare_window(185_000, &slot, 80);
            assert!(db.preparing_finished().is_some());
        }
        db.maintenance(185_000, i64::MAX)?;
        let after = db.snapshot(185_000);
        assert_eq!(after.rollup_window_count("minute"), 1);
        assert_eq!(
            one(&after, "cpu:zm:minute:last", MIN),
            if late { 42. } else { 1. }
        );
        assert_eq!(one(&before, "cpu:zm:minute:last", MIN), 1.);
    }
    Ok(())
}

fn samples(name: &str, host: &str, points: &[(i64, f64)]) -> Batch {
    let mut batch = Batch::default();
    let key = batch
        .key(&mut [(NAME, name), ("service", "payments"), ("instance", host)])
        .unwrap();
    for &(ts, v) in points {
        batch.push(key, SampleRef::float(ts, v)).unwrap();
    }
    batch
}
fn delta(start: i64, end: i64, amount: f64) -> Batch {
    let mut batch = Batch::default();
    let key = batch.key(&mut [(NAME, "events"), ("source", "a")]).unwrap();
    batch
        .push_timed(key, end, amount, start as u64 * 1_000_000, 0, DELTA, &[])
        .unwrap();
    batch
}
fn query(s: &Snapshot, expr: &str, time: i64) -> serde_json::Value {
    let (code, bytes) = evaluate(s.clone(), Query::instant(expr, time), Arc::default()).unwrap();
    let response: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(code, 200, "{expr} failed: {response}");
    response["data"]["result"].clone()
}
fn one(s: &Snapshot, expr: &str, time: i64) -> f64 {
    let r = query(s, expr, time);
    assert_eq!(r.as_array().unwrap().len(), 1, "{expr}: {r}");
    r[0]["value"][1].as_str().unwrap().parse().unwrap()
}
async fn wait_for(db: &Database, ready: impl Fn(&Database) -> bool) {
    let done = tokio::time::timeout(Duration::from_secs(8), async {
        while !ready(db) {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await;
    assert!(
        done.is_ok(),
        "rollups did not settle: {}",
        db.rollup_stats()
    );
}
async fn settle(db: &Database) {
    db.checkpoint().await.unwrap();
    wait_for(db, |db| {
        db.tiers()
            .iter()
            .all(|t| t.pending_windows == 0 && t.windows > 0)
    })
    .await;
}

#[tokio::test]
async fn repaired_windows_are_snapshot_consistent_before_and_after_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let config = db_config(
        &dir,
        r#"
tiers:
  - {name: five, interval: 5m, retention: 7d}
  - {name: twelve, interval: 12m, retention: 7d}
"#,
    );
    let base = (now_ms() / (60 * MIN) - 1) * 60 * MIN;
    let compare = |s: &Snapshot, peak: f64| {
        assert_eq!(one(s, "cpu:zm:five:max", base + 15 * MIN), 99.);
        assert_eq!(one(s, "cpu:zm:twelve:max", base + 12 * MIN), peak);
    };
    {
        let db = Database::open(config.clone()).unwrap();
        db.write(samples(
            "cpu",
            "a",
            &[(base + 10 * MIN, 40.), (base + 13 * MIN, 99.)],
        ))
        .await
        .unwrap();
        settle(&db).await;
        let old = db.snapshot();
        compare(&old, 40.);
        assert_eq!(
            db.write(samples("cpu", "a", &[(base + 11 * MIN, 95.)]))
                .await
                .unwrap()
                .late,
            1
        );
        let repaired = db.snapshot();
        compare(&repaired, 95.);
        compare(&old, 40.);
        db.write(samples("cpu", "a", &[(base + 11 * MIN + 2000, 97.)]))
            .await
            .unwrap();
        compare(&db.snapshot(), 97.);
        compare(&repaired, 95.);
        // Leave this correction only in the WAL.
    }
    let db = Database::open(config).unwrap();
    compare(&db.snapshot(), 97.);
    let before = db.snapshot();
    settle(&db).await;
    compare(&before, 97.);
    compare(&db.snapshot(), 97.);
    assert_eq!(
        db.write(samples("cpu", "a", &[(base + 11 * MIN, 95.)]))
            .await
            .unwrap()
            .duplicate,
        1
    );
}

#[tokio::test]
async fn delayed_type_metadata_updates_materialized_windows_and_preserves_old_readers() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = db_config(
        &tmp,
        r#"
tiers:
  - {name: auto, interval: 1m, retention: 7d}
  - name: forced
    interval: 1m
    retention: 7d
    rules:
      - {metric: hits, kind: gauge}
"#,
    );
    let t = (now_ms() / MIN - 4) * MIN;
    let end = t + MIN;
    let current = |s: &Snapshot| {
        assert_eq!(one(s, "hits:zm:auto:increase", end), 14.);
        assert_eq!(one(s, "hits:zm:auto:resets", end), 1.);
        assert_eq!(query(s, "hits:zm:auto:max", end), serde_json::json!([]));
        assert_eq!(one(s, "hits:zm:forced:max", end), 18.);
    };
    {
        let db = Database::open(cfg.clone()).unwrap();
        db.write(samples(
            "hits",
            "a",
            &[(t, 8.), (t + 1000, 18.), (t + 2000, 4.)],
        ))
        .await
        .unwrap();
        settle(&db).await;
        let old = db.snapshot();
        assert_eq!(one(&old, "hits:zm:auto:max", end), 18.);
        let mut batch = Batch::default();
        batch.metadata.insert(
            "hits".into(),
            model::Metadata {
                kind: MetricKind::Counter,
                ..Default::default()
            },
        );
        db.write(batch).await.unwrap();
        current(&db.snapshot());
        settle(&db).await;
        current(&db.snapshot());
        assert_eq!(one(&old, "hits:zm:auto:max", end), 18.);
        assert_eq!(
            query(&old, "hits:zm:auto:increase", end),
            serde_json::json!([])
        );
    }
    let db = Database::open(cfg).unwrap();
    current(&db.snapshot());
}

#[tokio::test]
async fn group_only_after_counter_reset_and_delta_repair() {
    let tmp = tempfile::tempdir().unwrap();
    let config = db_config(
        &tmp,
        r#"
tiers:
  - name: five
    interval: 5m
    retention: 3d
    rules:
      - {metric: "requests(_total)?", kind: counter, group_by: [service]}
      - {metric: "events", kind: counter, group_by: [], stats: [last, increase, count]}
"#,
    );
    let t = (now_ms() / (5 * MIN) - 3) * 5 * MIN;
    let db = Database::open(config).unwrap();
    db.write(samples(
        "requests_total",
        "a",
        &[(t, 100.), (t + 1000, 110.), (t + 2000, 3.), (t + 3000, 8.)],
    ))
    .await
    .unwrap();
    db.write(samples(
        "requests_total",
        "b",
        &[(t, 10.), (t + 1000, 15.), (t + 3000, 40.)],
    ))
    .await
    .unwrap();
    db.write(samples("requests_total", "b", &[(t + 6 * MIN, 50.)]))
        .await
        .unwrap();
    db.write(delta(t, t + MIN, 10.)).await.unwrap();
    db.write(delta(t + 2 * MIN, t + 3 * MIN, 4.)).await.unwrap();
    settle(&db).await;
    assert_eq!(
        db.write(delta(t + 2 * MIN, t + 3 * MIN, 4.))
            .await
            .unwrap()
            .duplicate,
        1
    );
    db.write(delta(t + MIN, t + 2 * MIN, 6.)).await.unwrap();
    for materialized in [false, true] {
        if materialized {
            settle(&db).await;
        }
        let s = db.snapshot();
        let end = t + 5 * MIN;
        let result = query(&s, "requests_total:zm:five:increase", end);
        assert_eq!(
            result[0]["metric"],
            serde_json::json!({"__name__":"requests_total:zm:five:increase","service":"payments"})
        );
        assert_eq!(
            one(
                &s,
                r#"requests_total:zm:five:increase{instance="",service="payments"}"#,
                end
            ),
            48.
        );
        assert_eq!(
            one(&s, "requests_total:zm:five:increase", t + 10 * MIN),
            10.
        );
        assert_eq!(one(&s, "requests_total:zm:five:resets", end), 1.);
        assert_eq!(one(&s, "requests_total:zm:five:count", end), 7.);
        assert_eq!(one(&s, "events:zm:five:last", end), 20.);
        assert_eq!(one(&s, "events:zm:five:increase", end), 20.);
        assert_eq!(one(&s, "events:zm:five:count", end), 3.);
        assert_eq!(query(&s, "events:zm:five:min", end), serde_json::json!([]));
    }
}

#[tokio::test]
async fn histogram_rollup_uses_bucket_changes_not_snapshot_totals() {
    let tmp = tempfile::tempdir().unwrap();
    let config = db_config(
        &tmp,
        r#"
tiers:
  - name: m
    interval: 1m
    retention: 3d
    rules:
    - {metric: latency, group_by: [service], kind: histogram}
"#,
    );
    let base = (now_ms() / MIN - 4) * MIN;
    let db = Database::open(config).unwrap();
    for host in ["a", "b"] {
        let mut b = Batch::default();
        let key = b
            .key(&mut [(NAME, "latency"), ("service", "api"), ("host", host)])
            .unwrap();
        for (offset, a, c, sum) in [(1, 1, 2, 4.), (10, 4, 3, 8.), (15, 1, 0, 0.5)] {
            let h = Histogram {
                schema: -53,
                custom_values: vec![1.],
                sum,
                count: Some(Count::Int((a + c) as u64)),
                positive_spans: vec![Span {
                    offset: 0,
                    length: 2,
                }],
                positive_deltas: vec![a, c - a],
                ..Default::default()
            };
            b.push_timed(key, base + offset, sum, 0, 0, HISTOGRAM, &h.encode_to_vec())
                .unwrap();
        }
        db.write(b).await.unwrap();
    }
    for stored in [false, true] {
        if stored {
            settle(&db).await;
        }
        let s = db.snapshot();
        assert_eq!(
            one(&s, "histogram_count(latency:zm:m:histogram)", base + MIN),
            10.
        );
        assert_eq!(
            one(&s, "histogram_sum(latency:zm:m:histogram)", base + MIN),
            9.
        );
        assert_eq!(
            one(
                &s,
                "histogram_quantile(0.5,latency:zm:m:histogram)",
                base + MIN
            ),
            0.625
        );
        assert_eq!(one(&s, "latency:zm:m:count", base + MIN), 10.);
    }
}

#[tokio::test]
async fn retention_saves_dependent_windows_and_cumulative_boundary() {
    let tmp = tempfile::tempdir().unwrap();
    let config = db_config(
        &tmp,
        r#"
backfill_window: 2s
raw_retention: 6s
tiers:
  - {name: second, interval: 1s, retention: 7d, rules: [{metric: events, kind: counter}]}
"#,
    );
    let t = now_ms() / 1000 * 1000 - 15_000;
    {
        let db = Database::open(config.clone()).unwrap();
        db.write_at(delta(t, t + 200, 10.), t + 200).await.unwrap();
        db.write_at(delta(t + 200, t + 400, 7.), t + 400)
            .await
            .unwrap();
        let mut original = db.snapshot();
        original.now = t + 500;
        settle(&db).await;
        wait_for(&db, |db| db.overview().block_points == 0).await;
        assert_eq!(original.read(&[0], t, t + 500).unwrap()[0][1].value(), 17.);
        assert!(db.snapshot().raw(&[0], t, t + 500).unwrap()[0].is_empty());
        assert!(
            query(&db.snapshot(), "events", t + 500)
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(one(&db.snapshot(), "events:zm:second:last", t + 1000), 17.);
    }
    let db = Database::open(config).unwrap();
    let end = now_ms() - 100;
    db.write(delta(end - 10, end, 5.)).await.unwrap();
    // The live interval alone would accept this backfill. It overlaps
    // the archived predecessor by 1ms, so accepting it would drop the prefix.
    let conflict = db.write(delta(t + 399, end - 10, 8.)).await.unwrap();
    assert_eq!((conflict.inserted, conflict.rejected), (0, 1));
    assert_eq!(one(&db.snapshot(), "events", end), 5.);
    let repair = db.write(delta(t + 400, end - 10, 0.)).await.unwrap();
    assert_eq!((repair.inserted, repair.late), (1, 1));
    assert_eq!(one(&db.snapshot(), "events", end), 22.);
    assert_eq!(one(&db.snapshot(), "events:zm:second:last", t + 1000), 17.);
}

#[tokio::test]
async fn contiguous_windows_equal_on_demand_including_gaps_stale_and_late_delta() {
    let tmp = tempfile::tempdir().unwrap();
    let config = db_config(
        &tmp,
        r#"
tiers:
  - name: minute
    interval: 1m
    retention: 3d
    rules:
      - {metric: requests, kind: counter, group_by: [service], stats: [increase, resets, count]}
      - {metric: events, kind: counter, stats: [last, increase]}
"#,
    );
    let t = (now_ms() / MIN - 12) * MIN;
    let all = |s: &Snapshot| {
        let m = Matcher {
            name: NAME.into(),
            op: 2,
            value: String::from(".+"),
        };
        s.derived(&[m], t + MIN, t + 7 * MIN, 1 << 20, |_, _| true, || Ok(()))
            .unwrap()
    };
    let expected;
    {
        let db = Database::open(config.clone()).unwrap();
        let stale = f64::from_bits(crate::kernel::STALE_BITS);
        db.write(samples(
            "requests",
            "a",
            &[
                (t + 1, 10.),
                (t + MIN, 14.),
                (t + 3 * MIN, 2.),
                (t + 4 * MIN, stale),
                (t + 6 * MIN, 7.),
            ],
        ))
        .await
        .unwrap();
        db.write(samples(
            "requests",
            "b",
            &[(t + 100, 8.), (t + MIN + 5, 10.), (t + 3 * MIN, 11.)],
        ))
        .await
        .unwrap();
        db.write(samples(
            "temperature",
            "a",
            &[(t + 200, 3.), (t + MIN + 200, 5.), (t + 4 * MIN, 4.)],
        ))
        .await
        .unwrap();
        db.write(delta(t, t + MIN, 10.)).await.unwrap();
        db.write(delta(t + 2 * MIN, t + 3 * MIN, 4.)).await.unwrap();
        let old = all(&db.snapshot());
        settle(&db).await;
        assert_eq!(all(&db.snapshot()), old);
        let old_snapshot = db.snapshot();
        db.write(delta(t + MIN, t + 2 * MIN, 6.)).await.unwrap();
        expected = all(&db.snapshot());
        assert_ne!(expected, old);
        assert_eq!(
            one(&db.snapshot(), "events:zm:minute:last", t + 4 * MIN),
            20.
        );
        assert_eq!(
            one(&db.snapshot(), "requests:zm:minute:increase", t + 4 * MIN),
            3.
        );
        settle(&db).await;
        assert_eq!(all(&db.snapshot()), expected);
        assert_eq!(all(&old_snapshot), old);
    }
    let db = Database::open(config).unwrap();
    assert_eq!(all(&db.snapshot()), expected);
}

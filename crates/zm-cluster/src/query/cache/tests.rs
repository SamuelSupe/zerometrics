use crate::{
    config::Config,
    model::{Batch, NAME, SampleRef},
    query::{Query, RangeCache, evaluate},
    storage::{Database, Snapshot},
};
use std::sync::Arc;

#[tokio::test]
async fn shifted_ranges_match_full_evaluation_after_resets_and_backfills() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Config {
        data_dir: dir.path().into(),
        expected_series: 8,
        ..Default::default()
    })
    .unwrap();
    let mut initial = Batch::default();
    for host in ["a", "b"] {
        let key = initial
            .key(&mut [(NAME, "calls_total"), ("host", host)])
            .unwrap();
        for t in 1..=48 {
            let v = (if host == "a" { t % 11 } else { 3 * t }) as f64;
            initial.push(key, SampleRef::float(t * 1000, v)).unwrap();
        }
    }
    // This series first appears in a later step of a shifted query.
    let key = initial
        .key(&mut [(NAME, "calls_total"), ("host", "c")])
        .unwrap();
    initial.push(key, SampleRef::float(34_000, 23.)).unwrap();
    assert_eq!(db.write_at(initial, 90_000).await.unwrap().inserted, 97);
    let append = async |t: i64, v: f64| {
        let mut batch = Batch::default();
        let key = batch
            .key(&mut [(NAME, "calls_total"), ("host", "a")])
            .unwrap();
        batch.push(key, SampleRef::float(t, v)).unwrap();
        assert_eq!(db.write_at(batch, 90_000).await.unwrap().inserted, 1);
    };
    append(80_000, 99.).await;
    let cache = RangeCache::new(8);
    let check = |s: Snapshot, expr: &str, first: i64, step: &str| {
        let start = first.to_string();
        let end = (first + 13).to_string();
        let opts = [
            ("start", start.as_str()),
            ("end", end.as_str()),
            ("step", step),
        ]
        .into();
        let q = Query::from_http(expr, &opts, true, 90_000, "").unwrap();
        let full = evaluate(s.clone(), q.clone(), Arc::default()).unwrap();
        assert_eq!(full.0, 200, "{expr}: {}", String::from_utf8_lossy(&full.1));
        let result = cache.evaluate(s, q, Arc::default()).unwrap();
        assert_eq!(result.0, full.0, "{expr} at {first}");
        assert_eq!(result.1, full.1, "{expr} at {first}");
        result.1
    };
    let total = "sum(rate(calls_total[5s]))";
    for expr in [
        total,
        "increase(calls_total[5s])",
        "max by (host) (avg_over_time(calls_total[4s]))",
    ] {
        let prior = cache.usage().2;
        for t in [7, 8, 10, 13] {
            check(db.snapshot(), expr, t, "1");
        }
        assert_eq!(cache.usage().2, prior + 3, "{expr}");
    }
    let shifts = cache.usage().2;
    for expr in [
        "rate(calls_total[5s] @ end())",
        "rate(calls_total[5s] offset 1s)",
        "sum(rate(calls_total[5s])) + time()",
    ] {
        check(db.snapshot(), expr, 7, "1");
        check(db.snapshot(), expr, 8, "1");
    }
    check(db.snapshot(), "last_over_time(calls_total[5s])", 20, "1");
    check(db.snapshot(), "last_over_time(calls_total[5s])", 21, "1");
    check(db.snapshot(), total, 14, "2");
    assert_eq!(cache.usage().2, shifts);
    let old = db.snapshot();
    let before = check(old.clone(), total, 14, "1");
    assert_eq!(cache.usage().2, shifts + 1);
    append(20_500, 150.).await;
    let after = check(db.snapshot(), total, 14, "1");
    assert_ne!(before, after);
    check(db.snapshot(), total, 15, "1");
    assert_eq!(cache.usage().2, shifts + 1);
    assert_eq!(check(old, total, 14, "1"), before);
}

#[tokio::test]
async fn new_steps_cannot_bypass_the_full_selection_memory_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(Config {
        data_dir: dir.path().into(),
        expected_series: 2,
        query_memory_mib: 1,
        ..Default::default()
    })
    .unwrap();
    let mut batch = Batch::default();
    for host in ["a", "b"] {
        let key = batch.key(&mut [(NAME, "gauge"), ("host", host)]).unwrap();
        // The first selection and the new steps each fit under one MiB.
        // The full shifted query includes 70,000 samples and must fail.
        for t in (0..17_000).step_by(1000).chain(17_000..=54_000) {
            batch.push(key, SampleRef::float(t, t as f64)).unwrap();
        }
    }
    db.write_at(batch, 90_000).await.unwrap();
    let mut tick = Batch::default();
    let key = tick.key(&mut [(NAME, "gauge"), ("host", "a")]).unwrap();
    tick.push(key, SampleRef::float(80_000, 0.)).unwrap();
    db.write_at(tick, 90_000).await.unwrap();
    let cache = RangeCache::new(1);
    let check = |start: &str, end: &str| {
        let opts = [("start", start), ("end", end), ("step", "1")].into();
        let q = Query::from_http("max_over_time(gauge[5s])", &opts, true, 90_000, "").unwrap();
        let full = evaluate(db.snapshot(), q.clone(), Arc::default()).unwrap();
        let cached = cache.evaluate(db.snapshot(), q, Arc::default()).unwrap();
        assert_eq!(cached.0, full.0);
        assert_eq!(cached.1, full.1);
        full.0
    };
    assert_eq!(check("10", "40"), 200);
    assert_eq!(check("24", "54"), 422);
}

#[test]
fn cluster_range_cache_isolates_epochs_handles_zero_resize_and_concurrency() {
    use crate::query::Evaluation;
    use std::sync::atomic::AtomicBool;

    let cache = Arc::new(RangeCache::new(1));
    let cancel = AtomicBool::new(false);
    let opts = [("start", "10"), ("end", "20"), ("step", "1")].into();
    let q = Query::from_http("up", &opts, true, 60_000, "").unwrap();
    let make_eval = |body: &str, through: i64| Evaluation {
        status: 200,
        body: body.as_bytes().to_vec(),
        through,
        scan: None,
    };

    // Uncacheable if `through >= before` (touches mutable/unsealed tail).
    let (status, _) =
        cache.store_cluster(1, 20_000, &q, make_eval("{\"status\":\"success\"}", 20_000));
    assert_eq!(status, 200);
    assert!(
        cache
            .lookup_cluster(1, 25_000, &q, true, &cancel)
            .0
            .is_none()
    );

    // Cacheable when `through < before`; isolated by epoch.
    cache.store_cluster(1, 25_000, &q, make_eval("{\"v\":1}", 20_000));
    cache.store_cluster(2, 25_000, &q, make_eval("{\"v\":2}", 20_000));
    assert_eq!(
        cache
            .lookup_cluster(1, 25_000, &q, true, &cancel)
            .0
            .as_deref(),
        Some(&b"{\"v\":1}"[..])
    );
    assert_eq!(
        cache
            .lookup_cluster(2, 25_000, &q, true, &cancel)
            .0
            .as_deref(),
        Some(&b"{\"v\":2}"[..])
    );
    assert!(
        cache
            .lookup_cluster(3, 25_000, &q, true, &cancel)
            .0
            .is_none()
    );
    // Disabled cache or cancelled query never hits.
    assert!(
        cache
            .lookup_cluster(1, 25_000, &q, false, &cancel)
            .0
            .is_none()
    );
    let cancelled = AtomicBool::new(true);
    assert!(
        cache
            .lookup_cluster(1, 25_000, &q, true, &cancelled)
            .0
            .is_none()
    );

    // Resizing to 0 evicts everything cleanly without panicking.
    cache.resize(0);
    assert_eq!(cache.usage().1, 0);
    assert!(
        cache
            .lookup_cluster(1, 25_000, &q, true, &cancel)
            .0
            .is_none()
    );

    // Concurrent reads/writes/resizes across threads remain race-free and bounded.
    cache.resize(4096);
    std::thread::scope(|s| {
        for t in 0..8u64 {
            let c = cache.clone();
            let q = q.clone();
            s.spawn(move || {
                let flag = AtomicBool::new(false);
                for i in 0..64u64 {
                    let epoch = t * 100 + i;
                    c.store_cluster(
                        epoch,
                        30_000,
                        &q,
                        Evaluation {
                            status: 200,
                            body: vec![b'x'; 256],
                            through: 20_000,
                            scan: None,
                        },
                    );
                    let _ = c.lookup_cluster(epoch, 30_000, &q, true, &flag);
                    if i % 16 == 0 {
                        c.resize(2048);
                    }
                }
            });
        }
    });
    assert!(cache.usage().1 <= 4096);
}

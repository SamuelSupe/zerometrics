use super::*;
use serde_json::json;
use std::{fmt::Write, sync::atomic::Ordering::Relaxed};

pub(super) async fn buildinfo() -> Response {
    success(
        json!({"version":"3.17.0","revision":"09044a3c117f4690a75518ae0ef591a9c7181939","product":"ZeroMetrics","zerometricsVersion":env!("CARGO_PKG_VERSION")}),
    )
}
pub(super) async fn tsdb(State(app): State<App>) -> Response {
    let summary = app.db.overview();
    let (labels, metrics, num_pairs) = app.db.catalog(|c| {
        let f = |(k, n): (&str, usize)| json!({"name":k,"value":n});
        (
            c.label_stats()
                .into_iter()
                .take(20)
                .map(f)
                .collect::<Vec<_>>(),
            c.top_metrics(20).into_iter().map(f).collect::<Vec<_>>(),
            c.label_pairs(),
        )
    });
    success(
        json!({"headStats":{"numSeries":summary.series,"numChunks":summary.blocks,"numLabelPairs":num_pairs},
        "seriesCountByMetricName":metrics,"labelValueCountByLabelName":labels,"storage":summary}),
    )
}
pub(super) async fn tiers(State(app): State<App>) -> Response {
    success(app.db.rollup_stats())
}
pub(super) async fn config(State(app): State<App>) -> Response {
    let mut cfg = app.db.config().clone();
    cfg.data_dir = "<redacted>".into();
    success(json!({"yaml":serde_yaml_ng::to_string(&cfg).unwrap_or_default()}))
}
pub(super) async fn checkpoint(State(app): State<App>) -> Response {
    match app.db.checkpoint().await {
        Ok(id) => success(json!({"checkpoint":id})),
        Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", e),
    }
}
pub(super) async fn metrics(State(app): State<App>) -> Response {
    let o = app.db.overview();
    let s = app.db.stats();
    let mut text = String::with_capacity(2500);
    macro_rules! metric {
        ($name:literal,$kind:literal,$value:expr) => {
            let _ = writeln!(
                text,
                concat!(
                    "# TYPE zerometrics_",
                    $name,
                    " ",
                    $kind,
                    "\nzerometrics_",
                    $name,
                    " {}"
                ),
                $value
            );
        };
    }
    metric!("up", "gauge", u8::from(app.db.ready()));
    metric!(
        "uptime_seconds",
        "gauge",
        app.started.elapsed().as_secs_f64()
    );
    metric!("recovery_seconds", "gauge", o.startup_ms as f64 / 1000.);
    metric!("series", "gauge", o.series);
    metric!(
        "index_recovered_series",
        "gauge",
        app.db.catalog(|c| c.indexed_on_open())
    );
    metric!("samples_inserted_total", "counter", o.written);
    metric!("samples_recovered", "gauge", o.recovered);
    metric!("samples_durable", "gauge", o.durable);
    metric!("samples_rejected_total", "counter", o.rejected);
    metric!("samples_duplicate_total", "counter", o.duplicates);
    metric!("samples_late_total", "counter", o.late);
    metric!("queue_requests", "gauge", o.queued);
    metric!("queue_bytes", "gauge", o.queued_bytes);
    metric!("queue_rejections_total", "counter", s.busy.load(Relaxed));
    metric!("wal_active_bytes", "gauge", o.wal_bytes);
    metric!(
        "wal_appended_bytes_total",
        "counter",
        s.wal_appended.load(Relaxed)
    );
    metric!(
        "group_wait_seconds_total",
        "counter",
        s.group_wait_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "group_wait_max_seconds",
        "gauge",
        s.group_wait_max_ns.load(Relaxed) as f64 / 1e9
    );
    metric!("wal_syncs_total", "counter", s.wal_syncs.load(Relaxed));
    metric!(
        "wal_sync_seconds_total",
        "counter",
        s.wal_sync_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "wal_sync_max_seconds",
        "gauge",
        s.wal_sync_max_ns.load(Relaxed) as f64 / 1e9
    );
    text.push_str("# TYPE zerometrics_wal_sync_duration_seconds histogram\n");
    for (limit, total) in s.wal_sync_histogram() {
        let bound = limit.map_or_else(|| "+Inf".into(), |ms| (ms as f64 / 1000.).to_string());
        let _ = writeln!(
            text,
            "zerometrics_wal_sync_duration_seconds_bucket{{le=\"{bound}\"}} {total}"
        );
        if limit.is_none() {
            let _ = writeln!(text, "zerometrics_wal_sync_duration_seconds_count {total}");
        }
    }
    let _ = writeln!(
        text,
        "zerometrics_wal_sync_duration_seconds_sum {}",
        s.wal_sync_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "wal_periodic_gap_seconds",
        "gauge",
        s.wal_periodic_gap_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "wal_periodic_max_gap_seconds",
        "gauge",
        s.wal_periodic_max_gap_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "wal_periodic_missed_total",
        "counter",
        s.wal_periodic_missed.load(Relaxed)
    );
    metric!("commits_total", "counter", s.commits.load(Relaxed));
    metric!(
        "commit_seconds_total",
        "counter",
        s.commit_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "commit_max_seconds",
        "gauge",
        s.commit_max_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "rotation_max_seconds",
        "gauge",
        s.rotation_max_ns.load(Relaxed) as f64 / 1e9
    );
    metric!("checkpoint_pending", "gauge", o.pending_checkpoints);
    metric!(
        "checkpoints_total",
        "counter",
        s.checkpoint_count.load(Relaxed)
    );
    metric!("head_points", "gauge", o.head_points);
    metric!("head_bytes", "gauge", o.head_bytes);
    metric!("block_bytes", "gauge", o.block_bytes);
    metric!("block_points", "gauge", o.block_points);
    metric!("blocks", "gauge", o.blocks);
    metric!("merges_total", "counter", o.merges);
    metric!("merge_pending_bytes", "gauge", o.merge_pending_bytes);
    metric!(
        "merge_oldest_seconds",
        "gauge",
        o.merge_oldest_ms as f64 / 1000.
    );
    metric!("queries_total", "counter", s.queries.load(Relaxed));
    metric!(
        "batch_queries_total",
        "counter",
        s.batch_queries.load(Relaxed)
    );
    metric!(
        "batch_fallbacks_total",
        "counter",
        s.batch_fallbacks.load(Relaxed)
    );
    metric!(
        "query_block_hits_total",
        "counter",
        s.query_block_hits.load(Relaxed)
    );
    metric!(
        "query_block_misses_total",
        "counter",
        s.query_block_misses.load(Relaxed)
    );
    metric!(
        "query_block_cache_bytes",
        "gauge",
        app.db.query_block_bytes()
    );
    let (hits, bytes, shifts) = app.range_cache.usage();
    metric!("range_cache_hits_total", "counter", hits);
    metric!("range_cache_shift_hits_total", "counter", shifts);
    metric!("range_cache_bytes", "gauge", bytes);
    let (live, slow) = app.tracker.lock().counts();
    metric!("queries_active", "gauge", live);
    metric!("queries_slow_total", "counter", slow);
    metric!(
        "storage_errors_total",
        "counter",
        s.write_errors.load(Relaxed)
    );
    metric!(
        "query_errors_total",
        "counter",
        s.query_errors.load(Relaxed)
    );
    metric!(
        "query_seconds_total",
        "counter",
        s.query_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        "zerolang_enabled",
        "gauge",
        u8::from(crate::kernel::enabled())
    );
    #[cfg(feature = "profile-kernels")]
    {
        text.push_str("# TYPE zerometrics_zerolang_calls_total counter\n");
        for (name, calls) in crate::kernel::profile::calls() {
            let _ = writeln!(
                text,
                "zerometrics_zerolang_calls_total{{kernel=\"{}\"}} {calls}",
                name.to_ascii_lowercase()
            );
        }
    }
    for tier in app.db.tiers() {
        let _ = writeln!(
            text,
            "zerometrics_tier_bytes{{tier=\"{}\"}} {}",
            tier.name, tier.bytes
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_windows{{tier=\"{}\"}} {}",
            tier.name, tier.windows
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_pending_windows{{tier=\"{}\"}} {}",
            tier.name, tier.pending_windows
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_eligible_windows{{tier=\"{}\"}} {}",
            tier.name, tier.eligible_windows
        );
        let age = tier
            .first_pending_end_ms
            .map_or(0, |t| now_ms().saturating_sub(t).max(0));
        let _ = writeln!(
            text,
            "zerometrics_tier_oldest_seconds{{tier=\"{}\"}} {}",
            tier.name,
            age as f64 / 1000.
        );
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response()
}

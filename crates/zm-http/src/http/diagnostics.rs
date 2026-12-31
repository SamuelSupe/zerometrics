use super::*;
use crate::storage::{Overview, Stats};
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

macro_rules! metric {
    ($text:expr, $name:literal, $kind:literal, $value:expr) => {
        let _ = writeln!(
            $text,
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

fn escape_label_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(c),
        }
    }
    out
}

fn write_ingest_and_wal_metrics(text: &mut String, o: &Overview, s: &Stats) {
    metric!(text, "samples_inserted_total", "counter", o.written);
    metric!(text, "samples_recovered", "gauge", o.recovered);
    metric!(text, "samples_durable", "gauge", o.durable);
    metric!(text, "samples_rejected_total", "counter", o.rejected);
    metric!(text, "samples_duplicate_total", "counter", o.duplicates);
    metric!(text, "samples_late_total", "counter", o.late);
    metric!(text, "queue_requests", "gauge", o.queued);
    metric!(text, "queue_bytes", "gauge", o.queued_bytes);
    metric!(
        text,
        "queue_rejections_total",
        "counter",
        s.busy.load(Relaxed)
    );
    metric!(text, "wal_active_bytes", "gauge", o.wal_bytes);
    metric!(
        text,
        "wal_appended_bytes_total",
        "counter",
        s.wal_appended.load(Relaxed)
    );
    metric!(
        text,
        "group_wait_seconds_total",
        "counter",
        s.group_wait_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "group_wait_max_seconds",
        "gauge",
        s.group_wait_max_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "wal_syncs_total",
        "counter",
        s.wal_syncs.load(Relaxed)
    );
    metric!(
        text,
        "wal_sync_seconds_total",
        "counter",
        s.wal_sync_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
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
        text,
        "wal_periodic_gap_seconds",
        "gauge",
        s.wal_periodic_gap_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "wal_periodic_max_gap_seconds",
        "gauge",
        s.wal_periodic_max_gap_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "wal_periodic_missed_total",
        "counter",
        s.wal_periodic_missed.load(Relaxed)
    );
    metric!(text, "commits_total", "counter", s.commits.load(Relaxed));
    metric!(
        text,
        "commit_seconds_total",
        "counter",
        s.commit_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "commit_max_seconds",
        "gauge",
        s.commit_max_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
        "rotation_max_seconds",
        "gauge",
        s.rotation_max_ns.load(Relaxed) as f64 / 1e9
    );
}

fn write_storage_and_query_metrics(text: &mut String, app: &App, o: &Overview, s: &Stats) {
    metric!(text, "checkpoint_pending", "gauge", o.pending_checkpoints);
    metric!(
        text,
        "checkpoints_total",
        "counter",
        s.checkpoint_count.load(Relaxed)
    );
    metric!(text, "head_points", "gauge", o.head_points);
    metric!(text, "head_bytes", "gauge", o.head_bytes);
    metric!(text, "block_bytes", "gauge", o.block_bytes);
    metric!(text, "block_points", "gauge", o.block_points);
    metric!(text, "blocks", "gauge", o.blocks);
    metric!(text, "merges_total", "counter", o.merges);
    metric!(text, "merge_pending_bytes", "gauge", o.merge_pending_bytes);
    metric!(
        text,
        "merge_oldest_seconds",
        "gauge",
        o.merge_oldest_ms as f64 / 1000.
    );
    metric!(text, "queries_total", "counter", s.queries.load(Relaxed));
    metric!(
        text,
        "batch_queries_total",
        "counter",
        s.batch_queries.load(Relaxed)
    );
    metric!(
        text,
        "batch_fallbacks_total",
        "counter",
        s.batch_fallbacks.load(Relaxed)
    );
    metric!(
        text,
        "query_block_hits_total",
        "counter",
        s.query_block_hits.load(Relaxed)
    );
    metric!(
        text,
        "query_block_misses_total",
        "counter",
        s.query_block_misses.load(Relaxed)
    );
    metric!(
        text,
        "query_block_cache_bytes",
        "gauge",
        app.db.query_block_bytes()
    );
    let (hits, bytes, shifts) = app.range_cache.usage();
    metric!(text, "range_cache_hits_total", "counter", hits);
    metric!(text, "range_cache_shift_hits_total", "counter", shifts);
    metric!(text, "range_cache_bytes", "gauge", bytes);
    let (live, slow) = app.tracker.lock().counts();
    metric!(text, "queries_active", "gauge", live);
    metric!(text, "queries_slow_total", "counter", slow);
    metric!(
        text,
        "storage_errors_total",
        "counter",
        s.write_errors.load(Relaxed)
    );
    metric!(
        text,
        "query_errors_total",
        "counter",
        s.query_errors.load(Relaxed)
    );
    metric!(
        text,
        "query_seconds_total",
        "counter",
        s.query_ns.load(Relaxed) as f64 / 1e9
    );
    metric!(
        text,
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
    let uring = zm_core::io_uring::metrics();
    metric!(text, "io_uring_enabled", "gauge", u8::from(uring.enabled));
    metric!(
        text,
        "io_uring_submissions_total",
        "counter",
        uring.submissions
    );
    metric!(text, "io_uring_enters_total", "counter", uring.enters);
    metric!(text, "io_uring_read_ops_total", "counter", uring.read_ops);
    metric!(
        text,
        "io_uring_read_bytes_total",
        "counter",
        uring.read_bytes
    );
    metric!(text, "io_uring_write_ops_total", "counter", uring.write_ops);
    metric!(
        text,
        "io_uring_write_bytes_total",
        "counter",
        uring.write_bytes
    );
    metric!(text, "io_uring_fsync_ops_total", "counter", uring.fsync_ops);
    metric!(
        text,
        "io_uring_fadvise_ops_total",
        "counter",
        uring.fadvise_ops
    );
    metric!(text, "io_uring_fallbacks_total", "counter", uring.fallbacks);
}

fn write_tier_metrics(text: &mut String, app: &App) {
    for tier in app.db.tiers() {
        let name = escape_label_value(&tier.name);
        let _ = writeln!(
            text,
            "zerometrics_tier_bytes{{tier=\"{name}\"}} {}",
            tier.bytes
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_windows{{tier=\"{name}\"}} {}",
            tier.windows
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_pending_windows{{tier=\"{name}\"}} {}",
            tier.pending_windows
        );
        let _ = writeln!(
            text,
            "zerometrics_tier_eligible_windows{{tier=\"{name}\"}} {}",
            tier.eligible_windows
        );
        let age = tier
            .first_pending_end_ms
            .map_or(0, |t| now_ms().saturating_sub(t).max(0));
        let _ = writeln!(
            text,
            "zerometrics_tier_oldest_seconds{{tier=\"{name}\"}} {}",
            age as f64 / 1000.
        );
    }
}

pub(super) async fn metrics(State(app): State<App>) -> Response {
    let o = app.db.overview();
    let s = app.db.stats();
    let mut text = String::with_capacity(3500);
    metric!(text, "up", "gauge", u8::from(app.db.ready()));
    metric!(
        text,
        "uptime_seconds",
        "gauge",
        app.started.elapsed().as_secs_f64()
    );
    metric!(
        text,
        "recovery_seconds",
        "gauge",
        o.startup_ms as f64 / 1000.
    );
    metric!(text, "series", "gauge", o.series);
    metric!(
        text,
        "index_recovered_series",
        "gauge",
        app.db.catalog(|c| c.indexed_on_open())
    );
    write_ingest_and_wal_metrics(&mut text, &o, s);
    write_storage_and_query_metrics(&mut text, &app, &o, s);
    write_tier_metrics(&mut text, &app);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response()
}

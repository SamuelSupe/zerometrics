//! Atomic self-monitoring counters and Prometheus exposition renderer (`zeroagent_*`).

use crate::remotewrite::RemoteWriteStatus;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Lock-free atomic metrics exported on `zeroagent`'s `/metrics` endpoint.
#[derive(Debug)]
pub struct AgentStats {
    pub scrapes_total: AtomicU64,
    pub scrapes_failed_total: AtomicU64,
    pub scraped_samples_total: AtomicU64,
    pub active_targets: AtomicU64,
    pub dropped_targets: AtomicU64,
    pub push_requests_total: AtomicU64,
    pub push_errors_total: AtomicU64,
    pub push_samples_total: AtomicU64,
    pub relabel_dropped_samples_total: AtomicU64,
    pub stream_aggr_input_samples_total: AtomicU64,
    pub stream_aggr_output_samples_total: AtomicU64,
    pub stream_aggr_dropped_input_samples_total: AtomicU64,
    pub dedup_dropped_samples_total: AtomicU64,
    pub cardinality_rejected_series_total: AtomicU64,
    pub cardinality_rejected_label_values_total: AtomicU64,
    pub config_reloads_total: AtomicU64,
    pub config_reload_errors_total: AtomicU64,
    pub config_last_reload_success: AtomicU64,
    pub start_time_seconds: u64,
}

impl Default for AgentStats {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentStats {
    pub fn new() -> Self {
        let start_time_seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        Self {
            scrapes_total: AtomicU64::new(0),
            scrapes_failed_total: AtomicU64::new(0),
            scraped_samples_total: AtomicU64::new(0),
            active_targets: AtomicU64::new(0),
            dropped_targets: AtomicU64::new(0),
            push_requests_total: AtomicU64::new(0),
            push_errors_total: AtomicU64::new(0),
            push_samples_total: AtomicU64::new(0),
            relabel_dropped_samples_total: AtomicU64::new(0),
            stream_aggr_input_samples_total: AtomicU64::new(0),
            stream_aggr_output_samples_total: AtomicU64::new(0),
            stream_aggr_dropped_input_samples_total: AtomicU64::new(0),
            dedup_dropped_samples_total: AtomicU64::new(0),
            cardinality_rejected_series_total: AtomicU64::new(0),
            cardinality_rejected_label_values_total: AtomicU64::new(0),
            config_reloads_total: AtomicU64::new(0),
            config_reload_errors_total: AtomicU64::new(0),
            config_last_reload_success: AtomicU64::new(1),
            start_time_seconds,
        }
    }

    /// Render all `zeroagent_*` self-monitoring metrics in Prometheus text exposition format.
    pub fn render_prometheus(&self, rw_statuses: &[RemoteWriteStatus]) -> String {
        let mut out = String::with_capacity(4096);

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let uptime = now_secs.saturating_sub(self.start_time_seconds);

        write_scalar(
            &mut out,
            "zeroagent_process_start_time_seconds",
            "gauge",
            "Unix timestamp when zeroagent started.",
            self.start_time_seconds,
        );
        write_scalar(
            &mut out,
            "zeroagent_uptime_seconds",
            "gauge",
            "Seconds elapsed since zeroagent started.",
            uptime,
        );
        write_scalar(
            &mut out,
            "zeroagent_scrapes_total",
            "counter",
            "Total target scrape attempts executed.",
            self.scrapes_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_scrapes_failed_total",
            "counter",
            "Total failed target scrapes.",
            self.scrapes_failed_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_scraped_samples_total",
            "counter",
            "Total samples collected from scraped targets.",
            self.scraped_samples_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_active_targets",
            "gauge",
            "Number of active scrape targets currently monitored.",
            self.active_targets.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_dropped_targets",
            "gauge",
            "Number of targets dropped by relabeling or sharding.",
            self.dropped_targets.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_push_requests_total",
            "counter",
            "Total push ingest requests accepted across all protocols.",
            self.push_requests_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_push_errors_total",
            "counter",
            "Total push ingest requests rejected or failed.",
            self.push_errors_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_push_samples_total",
            "counter",
            "Total samples received via push ingest endpoints.",
            self.push_samples_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_relabel_dropped_samples_total",
            "counter",
            "Total samples dropped by relabeling rules.",
            self.relabel_dropped_samples_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_stream_aggr_input_samples_total",
            "counter",
            "Total samples processed by stream aggregation rules.",
            self.stream_aggr_input_samples_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_stream_aggr_output_samples_total",
            "counter",
            "Total aggregated samples emitted by stream aggregation.",
            self.stream_aggr_output_samples_total
                .load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_stream_aggr_dropped_input_samples_total",
            "counter",
            "Total raw input samples suppressed by stream_aggr drop_input.",
            self.stream_aggr_dropped_input_samples_total
                .load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_dedup_dropped_samples_total",
            "counter",
            "Total duplicate samples dropped by edge deduplication.",
            self.dedup_dropped_samples_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_cardinality_rejected_series_total",
            "counter",
            "Total observations rejected by max_series_per_metric.",
            self.cardinality_rejected_series_total
                .load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_cardinality_rejected_label_values_total",
            "counter",
            "Total observations rejected by max_values_per_label.",
            self.cardinality_rejected_label_values_total
                .load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_config_reloads_total",
            "counter",
            "Total live configuration reloads attempted.",
            self.config_reloads_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_config_reload_errors_total",
            "counter",
            "Total failed live configuration reloads.",
            self.config_reload_errors_total.load(Ordering::Relaxed),
        );
        write_scalar(
            &mut out,
            "zeroagent_config_last_reload_successful",
            "gauge",
            "Whether the most recent configuration reload succeeded (1 or 0).",
            self.config_last_reload_success.load(Ordering::Relaxed),
        );

        // Native Linux io_uring metrics from zm-core.
        let io = zm_core::io_uring::metrics();
        write_scalar(
            &mut out,
            "zeroagent_io_uring_enabled",
            "gauge",
            "Whether Linux io_uring is active for spool I/O (1 or 0).",
            u64::from(io.enabled),
        );
        write_scalar(
            &mut out,
            "zeroagent_io_uring_write_bytes_total",
            "counter",
            "Total bytes written via zm_core io_uring.",
            io.write_bytes,
        );
        write_scalar(
            &mut out,
            "zeroagent_io_uring_read_bytes_total",
            "counter",
            "Total bytes read via zm_core io_uring.",
            io.read_bytes,
        );

        // Per-URL Remote Write metrics.
        if !rw_statuses.is_empty() {
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_sent_samples_total",
                "counter",
                "Total samples successfully sent to Remote Write destination.",
                rw_statuses,
                |s| s.sent_samples,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_sent_histograms_total",
                "counter",
                "Total native histograms successfully sent to Remote Write destination.",
                rw_statuses,
                |s| s.sent_histograms,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_sent_exemplars_total",
                "counter",
                "Total exemplars successfully sent to Remote Write destination.",
                rw_statuses,
                |s| s.sent_exemplars,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_sent_bytes_total",
                "counter",
                "Total compressed wire bytes sent to Remote Write destination.",
                rw_statuses,
                |s| s.sent_bytes,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_retries_total",
                "counter",
                "Total retryable send failures per Remote Write destination.",
                rw_statuses,
                |s| s.retries,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_non_retryable_errors_total",
                "counter",
                "Total non-retryable 4xx responses per Remote Write destination.",
                rw_statuses,
                |s| s.non_retryable_errors,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_dropped_samples_total",
                "counter",
                "Total samples dropped per Remote Write destination.",
                rw_statuses,
                |s| s.dropped_samples,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_dropped_bytes_total",
                "counter",
                "Total bytes dropped (4xx or spool quota eviction) per Remote Write destination.",
                rw_statuses,
                |s| s.dropped_bytes,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_pending_inmemory_blocks",
                "gauge",
                "Current number of encoded blocks buffered in memory.",
                rw_statuses,
                |s| s.pending_inmemory_blocks as u64,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_spool_bytes",
                "gauge",
                "Current disk spool bytes persisted for this Remote Write destination.",
                rw_statuses,
                |s| s.spool_bytes,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_spool_segments",
                "gauge",
                "Current number of ZMSPOOL1 segment files on disk.",
                rw_statuses,
                |s| s.spool_segments as u64,
            );
            write_rw_metric(
                &mut out,
                "zeroagent_remotewrite_spool_pending_frames",
                "gauge",
                "Current number of unacknowledged frames in the disk spool.",
                rw_statuses,
                |s| s.spool_pending_frames,
            );
        }

        out
    }
}

fn write_scalar(out: &mut String, name: &str, kind: &str, help: &str, value: u64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    let _ = writeln!(out, "{name} {value}");
}

fn write_rw_metric(
    out: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    statuses: &[RemoteWriteStatus],
    value_fn: impl Fn(&RemoteWriteStatus) -> u64,
) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    for st in statuses {
        let escaped_url = escape_label_value(&st.url);
        let escaped_name = escape_label_value(&st.name);
        let _ = writeln!(
            out,
            "{name}{{name=\"{escaped_name}\",url=\"{escaped_url}\"}} {}",
            value_fn(st)
        );
    }
}

fn escape_label_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for ch in v.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_valid_prometheus_metrics_with_escaped_urls() {
        let stats = AgentStats::new();
        stats.scrapes_total.fetch_add(42, Ordering::Relaxed);
        stats
            .dedup_dropped_samples_total
            .fetch_add(7, Ordering::Relaxed);

        let rw = vec![RemoteWriteStatus {
            name: "primary".into(),
            url: "https://zm.example.com/api/v1/write?tag=\"a\"".into(),
            protocol: "v2".into(),
            compression: "zstd".into(),
            queues: 4,
            pending_inmemory_blocks: 3,
            spool_bytes: 4096,
            spool_segments: 1,
            spool_pending_frames: 2,
            sent_samples: 1000,
            sent_histograms: 5,
            sent_exemplars: 2,
            sent_bytes: 8192,
            retries: 1,
            non_retryable_errors: 0,
            dropped_samples: 0,
            dropped_bytes: 0,
            last_error: None,
            last_success_ts_ms: Some(1_700_000_000_000),
        }];

        let text = stats.render_prometheus(&rw);
        assert!(text.contains("zeroagent_scrapes_total 42\n"));
        assert!(text.contains("zeroagent_dedup_dropped_samples_total 7\n"));
        assert!(text.contains(
            "zeroagent_remotewrite_sent_samples_total{name=\"primary\",url=\"https://zm.example.com/api/v1/write?tag=\\\"a\\\"\"} 1000\n"
        ));
        assert!(text.contains("zeroagent_remotewrite_spool_bytes{name=\"primary\""));
    }
}

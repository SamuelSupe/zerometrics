//! Core collection, relabeling, stream aggregation, deduplication, persistent `ZMSPOOL1` spool,
//! and isolated Remote Write v1/v2 fanout engine for `zeroagent`.

pub mod config;
pub mod model;
pub mod relabel;
pub mod remotewrite;
pub mod spool;
pub mod stats;
pub mod stream_aggr;

use crate::config::AgentConfig;
use crate::model::{AgentBatch, apply_external_labels};
use crate::remotewrite::{RemoteWriteFanout, RemoteWriteOptions, RemoteWriteStatus};
use crate::stats::AgentStats;
use crate::stream_aggr::{CardinalityGuard, Deduplicator, StreamAggregator};
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

/// Unified edge pipeline wiring `external_labels` -> [`CardinalityGuard`] -> [`Deduplicator`]
/// -> [`StreamAggregator`] -> [`RemoteWriteFanout`] with atomic [`AgentStats`].
pub struct AgentPipeline {
    external_labels: BTreeMap<String, String>,
    cardinality: CardinalityGuard,
    dedup: Option<Deduplicator>,
    stream_aggr: StreamAggregator,
    fanout: RemoteWriteFanout,
    stats: Arc<AgentStats>,
}

impl AgentPipeline {
    pub fn from_config(cfg: &AgentConfig, stats: Arc<AgentStats>) -> Result<Self> {
        Self::from_config_with_options(cfg, stats, RemoteWriteOptions::default())
    }

    pub fn from_config_with_options(
        cfg: &AgentConfig,
        stats: Arc<AgentStats>,
        rw_opts: RemoteWriteOptions,
    ) -> Result<Self> {
        cfg.validate()?;
        let cardinality = CardinalityGuard::new(&cfg.cardinality);
        let dedup = match cfg.dedup_min_scrape_interval {
            Some(interval) => Some(Deduplicator::new(interval)?),
            None => None,
        };
        let stream_aggr = StreamAggregator::new(&cfg.stream_aggr)?;
        let fanout = RemoteWriteFanout::with_options(&cfg.remote_write, &cfg.spool_dir, rw_opts)?;
        Ok(Self {
            external_labels: cfg.global.external_labels.clone(),
            cardinality,
            dedup,
            stream_aggr,
            fanout,
            stats,
        })
    }

    /// Process a collected batch through external labels, cardinality isolation, deduplication,
    /// stream aggregation, and enqueue to all isolated Remote Write targets.
    pub fn ingest(&self, mut batch: AgentBatch) {
        if batch.is_empty() {
            return;
        }
        if !self.external_labels.is_empty() {
            for s in &mut batch.samples {
                apply_external_labels(&mut s.labels, &self.external_labels, false);
            }
            for h in &mut batch.histograms {
                apply_external_labels(&mut h.labels, &self.external_labels, false);
            }
            for e in &mut batch.exemplars {
                apply_external_labels(&mut e.series_labels, &self.external_labels, false);
            }
        }

        if self.cardinality.is_enabled() {
            let (rej_series, rej_labels) = self.cardinality.filter_batch(&mut batch);
            if rej_series > 0 {
                self.stats
                    .cardinality_rejected_series_total
                    .fetch_add(rej_series, Ordering::Relaxed);
            }
            if rej_labels > 0 {
                self.stats
                    .cardinality_rejected_label_values_total
                    .fetch_add(rej_labels, Ordering::Relaxed);
            }
        }

        if let Some(ref dedup) = self.dedup {
            let (emitted, dropped) = dedup.ingest(batch);
            if dropped > 0 {
                self.stats
                    .dedup_dropped_samples_total
                    .fetch_add(dropped, Ordering::Relaxed);
            }
            batch = emitted;
        }

        if !self.stream_aggr.is_empty() {
            let (pass, sa_stats) = self.stream_aggr.ingest(batch);
            if sa_stats.matched_samples > 0 {
                self.stats
                    .stream_aggr_input_samples_total
                    .fetch_add(sa_stats.matched_samples, Ordering::Relaxed);
            }
            if sa_stats.dropped_input_samples > 0 {
                self.stats
                    .stream_aggr_dropped_input_samples_total
                    .fetch_add(sa_stats.dropped_input_samples, Ordering::Relaxed);
            }
            batch = pass;
        }

        if !batch.is_empty() {
            self.fanout.push(&batch);
        }
    }

    /// Periodic tick flushing completed dedup buckets and due stream_aggr windows.
    pub fn tick_flush(&self, now_ms: i64) {
        if let Some(ref dedup) = self.dedup {
            let due = dedup.flush_due(now_ms);
            if !due.is_empty() {
                if !self.stream_aggr.is_empty() {
                    let (pass, sa_stats) = self.stream_aggr.ingest(due);
                    if sa_stats.matched_samples > 0 {
                        self.stats
                            .stream_aggr_input_samples_total
                            .fetch_add(sa_stats.matched_samples, Ordering::Relaxed);
                    }
                    if sa_stats.dropped_input_samples > 0 {
                        self.stats
                            .stream_aggr_dropped_input_samples_total
                            .fetch_add(sa_stats.dropped_input_samples, Ordering::Relaxed);
                    }
                    if !pass.is_empty() {
                        self.fanout.push(&pass);
                    }
                } else {
                    self.fanout.push(&due);
                }
            }
        }
        if !self.stream_aggr.is_empty() {
            let aggr_out = self.stream_aggr.flush_due(now_ms);
            if !aggr_out.is_empty() {
                self.stats
                    .stream_aggr_output_samples_total
                    .fetch_add(aggr_out.samples.len() as u64, Ordering::Relaxed);
                self.fanout.push(&aggr_out);
            }
        }
    }

    pub fn remotewrite_statuses(&self) -> Vec<RemoteWriteStatus> {
        self.fanout.statuses()
    }

    pub fn render_metrics(&self) -> String {
        let statuses = self.fanout.statuses();
        self.stats.render_prometheus(&statuses)
    }

    pub fn stats(&self) -> &Arc<AgentStats> {
        &self.stats
    }

    /// Flush all buffered dedup + stream_aggr state and shut down Remote Write fanout cleanly.
    pub async fn shutdown(&self) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64);
        if let Some(ref dedup) = self.dedup {
            let rem = dedup.flush_all();
            if !rem.is_empty() {
                if !self.stream_aggr.is_empty() {
                    let (pass, _) = self.stream_aggr.ingest(rem);
                    if !pass.is_empty() {
                        self.fanout.push(&pass);
                    }
                } else {
                    self.fanout.push(&rem);
                }
            }
        }
        if !self.stream_aggr.is_empty() {
            let aggr_out = self.stream_aggr.flush_all(now_ms);
            if !aggr_out.is_empty() {
                self.stats
                    .stream_aggr_output_samples_total
                    .fetch_add(aggr_out.samples.len() as u64, Ordering::Relaxed);
                self.fanout.push(&aggr_out);
            }
        }
        self.fanout.flush();
        self.fanout.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        AgentCardinalityConfig, Compression, RemoteWriteConfig, RemoteWriteProtocol,
        StreamAggrConfig, StreamAggrOutput,
    };
    use crate::model::{Label, SeriesSample};
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::post;
    use std::time::Duration;
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn pipeline_end_to_end_external_labels_cardinality_dedup_aggr_and_metrics() {
        let app = Router::new().route("/api/v1/write", post(|| async { StatusCode::NO_CONTENT }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempdir().unwrap();
        let mut cfg = AgentConfig {
            spool_dir: dir.path().join("spool"),
            dedup_min_scrape_interval: Some(Duration::from_secs(10)),
            cardinality: AgentCardinalityConfig {
                max_series_per_metric: 2,
                max_values_per_label: 0,
            },
            stream_aggr: vec![StreamAggrConfig {
                match_expr: "http_requests_total".into(),
                interval: Duration::from_secs(10),
                by: vec!["cluster".into()],
                without: vec![],
                outputs: vec![StreamAggrOutput::SumSamples],
                drop_input: true,
                keep_metric_names: false,
            }],
            remote_write: vec![RemoteWriteConfig {
                url: format!("http://{addr}/api/v1/write"),
                protocol: RemoteWriteProtocol::V2,
                compression: Some(Compression::Zstd),
                flush_interval: Duration::from_millis(20),
                queues: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        cfg.global
            .external_labels
            .insert("cluster".into(), "edge-1".into());

        let stats = Arc::new(AgentStats::new());
        let pipeline = AgentPipeline::from_config(&cfg, stats).unwrap();

        let mut b = AgentBatch::new();
        // Series 1 duplicated in same 10s bucket -> dedup drops 1!
        b.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("pod", "p1"),
            ],
            value: 10.0,
            ts_ms: 1_000,
            start_ts_ms: 0,
        });
        b.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("pod", "p1"),
            ],
            value: 12.0,
            ts_ms: 4_000,
            start_ts_ms: 0,
        });
        // Series 2 allowed
        b.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("pod", "p2"),
            ],
            value: 8.0,
            ts_ms: 5_000,
            start_ts_ms: 0,
        });
        // Series 3 exceeds max_series_per_metric=2 -> cardinality rejected!
        b.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("pod", "p3"),
            ],
            value: 99.0,
            ts_ms: 6_000,
            start_ts_ms: 0,
        });

        pipeline.ingest(b);
        pipeline.tick_flush(10_000);
        pipeline.fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while pipeline.remotewrite_statuses()[0].sent_samples < 1 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("expected aggregated sample to be delivered");

        let prom = pipeline.render_metrics();
        assert!(prom.contains("zeroagent_cardinality_rejected_series_total 1\n"));
        assert!(prom.contains("zeroagent_dedup_dropped_samples_total 1\n"));
        assert!(prom.contains("zeroagent_stream_aggr_input_samples_total 2\n"));
        assert!(prom.contains("zeroagent_stream_aggr_dropped_input_samples_total 2\n"));
        assert!(prom.contains("zeroagent_stream_aggr_output_samples_total 1\n"));
        assert!(prom.contains("zeroagent_remotewrite_sent_samples_total"));

        pipeline.shutdown().await;
        server_handle.abort();
    }
}

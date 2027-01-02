//! Full `zeroagent` lightweight metrics collection agent crate:
//! - 6 Service Discovery providers (`sd`: Static, File, HTTP, DNS, Kubernetes, Consul)
//! - Pull Scraper (`scrape`: Rendezvous sharding, Text/OpenMetrics/UTF-8, Protobuf + Native Histograms, staggered scheduler + staleness)
//! - 6 Push Ingestion protocols (`ingest`: RW v1/v2, OTLP HTTP+gRPC, InfluxDB, Graphite TCP/HTTP, OpenTSDB HTTP/TCP)
//! - 3-stage Relabeling (`relabel`), Edge Stream Aggregation / Dedup / Cardinality (`stream_aggr`)
//! - Isolated Remote Write v1/v2 fanout (`remotewrite`) & `ZMSPOOL1` `io_uring` disk spool (`spool`)
//! - Atomic Hot Reload (`reload`), Embedded Zero-CDN SHA-256 CSP Web UI (`ui`), HTTP/gRPC/TCP server (`server`).

pub mod config;
pub mod http_util;
pub mod ingest;
pub mod model;
pub mod relabel;
pub mod reload;
pub mod remotewrite;
pub(crate) mod scan;
pub mod scrape;
pub mod sd;
pub mod server;
pub mod spool;
pub mod stats;
pub mod stream_aggr;
pub mod ui;

use crate::config::{AgentConfig, RemoteWriteConfig};
use crate::model::{AgentBatch, apply_external_labels};
use crate::remotewrite::{
    PassthroughBlock, RemoteWriteFanout, RemoteWriteOptions, RemoteWriteStatus, WireComp, WireProto,
};
use crate::stats::AgentStats;
use crate::stream_aggr::{CardinalityGuard, Deduplicator, StreamAggregator};
use anyhow::Result;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Unified edge pipeline wiring `external_labels` -> [`CardinalityGuard`] -> [`Deduplicator`]
/// -> [`StreamAggregator`] -> [`RemoteWriteFanout`] with atomic [`AgentStats`] and live hot-reload.
pub struct AgentPipeline {
    spool_dir: PathBuf,
    rw_opts: RemoteWriteOptions,
    has_external_labels: AtomicBool,
    has_cardinality: AtomicBool,
    has_dedup: AtomicBool,
    has_stream_aggr: AtomicBool,
    external_labels: RwLock<BTreeMap<String, String>>,
    cardinality: RwLock<CardinalityGuard>,
    dedup: RwLock<Option<Deduplicator>>,
    stream_aggr: RwLock<StreamAggregator>,
    fanout: RwLock<Arc<RemoteWriteFanout>>,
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
        let has_external_labels = !cfg.global.external_labels.is_empty();
        let has_cardinality = cardinality.is_enabled();
        let has_dedup = dedup.is_some();
        let has_stream_aggr = !stream_aggr.is_empty();
        Ok(Self {
            spool_dir: cfg.spool_dir.clone(),
            rw_opts,
            has_external_labels: AtomicBool::new(has_external_labels),
            has_cardinality: AtomicBool::new(has_cardinality),
            has_dedup: AtomicBool::new(has_dedup),
            has_stream_aggr: AtomicBool::new(has_stream_aggr),
            external_labels: RwLock::new(cfg.global.external_labels.clone()),
            cardinality: RwLock::new(cardinality),
            dedup: RwLock::new(dedup),
            stream_aggr: RwLock::new(stream_aggr),
            fanout: RwLock::new(Arc::new(fanout)),
            stats,
        })
    }

    /// Process a collected batch through external labels, cardinality isolation, deduplication,
    /// stream aggregation, and enqueue to all isolated Remote Write targets (zero-clone owned move).
    #[inline]
    pub fn ingest(&self, batch: AgentBatch) {
        self.ingest_owned(batch);
    }

    /// Returns `true` when all edge transforms are disabled AND all Remote Write targets match
    /// `(proto, comp)` with empty `write_relabel` and no `tenant_label`.
    #[inline]
    pub(crate) fn can_passthrough_rw(&self, proto: WireProto, comp: WireComp) -> bool {
        if self.has_external_labels.load(Ordering::Acquire)
            || self.has_cardinality.load(Ordering::Acquire)
            || self.has_dedup.load(Ordering::Acquire)
            || self.has_stream_aggr.load(Ordering::Acquire)
        {
            return false;
        }
        self.fanout.read().can_passthrough_all(proto, comp)
    }

    /// Attempt to forward a validated compressed Remote Write block directly to all targets
    /// with zero decoding and zero re-encoding. Returns `false` if any transform or target
    /// constraint requires normal decode+encode fallback.
    pub(crate) fn try_ingest_passthrough(&self, block: &PassthroughBlock) -> bool {
        if self.has_external_labels.load(Ordering::Acquire)
            || self.has_cardinality.load(Ordering::Acquire)
            || self.has_dedup.load(Ordering::Acquire)
            || self.has_stream_aggr.load(Ordering::Acquire)
        {
            return false;
        }
        let fanout = Arc::clone(&*self.fanout.read());
        fanout.try_push_passthrough(block)
    }

    /// Owned zero-clone pipeline ingestion path moving `batch` directly into [`RemoteWriteFanout::push_owned`].
    pub fn ingest_owned(&self, mut batch: AgentBatch) {
        if batch.is_empty() {
            return;
        }
        if self.has_external_labels.load(Ordering::Acquire) {
            let ext = self.external_labels.read();
            if !ext.is_empty() {
                batch.flat.apply_external_labels_batch(&ext, false);
                for s in &mut batch.samples {
                    apply_external_labels(&mut s.labels, &ext, false);
                }
                for h in &mut batch.histograms {
                    apply_external_labels(&mut h.labels, &ext, false);
                }
                for e in &mut batch.exemplars {
                    apply_external_labels(&mut e.series_labels, &ext, false);
                }
            }
        }

        if self.has_cardinality.load(Ordering::Acquire) {
            let card = self.cardinality.read();
            if card.is_enabled() {
                let (rej_series, rej_labels) = card.filter_batch(&mut batch);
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
        }

        if self.has_dedup.load(Ordering::Acquire) {
            let dedup = self.dedup.read();
            if let Some(ref d) = *dedup {
                let (emitted, dropped) = d.ingest(batch);
                if dropped > 0 {
                    self.stats
                        .dedup_dropped_samples_total
                        .fetch_add(dropped, Ordering::Relaxed);
                }
                batch = emitted;
            }
        }

        if self.has_stream_aggr.load(Ordering::Acquire) {
            let sa = self.stream_aggr.read();
            if !sa.is_empty() {
                let (pass, sa_stats) = sa.ingest(batch);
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
        }

        if !batch.is_empty() {
            let fanout = Arc::clone(&*self.fanout.read());
            fanout.push_owned(batch);
        }
    }

    /// Periodic tick flushing completed dedup buckets and due stream_aggr windows.
    pub fn tick_flush(&self, now_ms: i64) {
        let fanout = Arc::clone(&*self.fanout.read());
        let due_dedup = if self.has_dedup.load(Ordering::Acquire) {
            let dedup = self.dedup.read();
            dedup.as_ref().map(|d| d.flush_due(now_ms))
        } else {
            None
        };
        if let Some(due) = due_dedup
            && !due.is_empty()
        {
            let pass = if self.has_stream_aggr.load(Ordering::Acquire) {
                let sa = self.stream_aggr.read();
                if !sa.is_empty() {
                    let (p, sa_stats) = sa.ingest(due);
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
                    p
                } else {
                    due
                }
            } else {
                due
            };
            if !pass.is_empty() {
                fanout.push_owned(pass);
            }
        }

        let aggr_out = if self.has_stream_aggr.load(Ordering::Acquire) {
            let sa = self.stream_aggr.read();
            if sa.is_empty() {
                AgentBatch::new()
            } else {
                sa.flush_due(now_ms)
            }
        } else {
            AgentBatch::new()
        };
        if !aggr_out.is_empty() {
            self.stats
                .stream_aggr_output_samples_total
                .fetch_add(aggr_out.sample_count() as u64, Ordering::Relaxed);
            fanout.push_owned(aggr_out);
        }
    }

    /// Atomically swap edge processing stages (`external_labels`, `cardinality`, `dedup`,
    /// `stream_aggr`) and optionally rebuild the [`RemoteWriteFanout`] without losing spooled data.
    pub async fn reload_from_config(
        &self,
        next: &AgentConfig,
        rebuild_fanout: bool,
        prev_remote_write: &[RemoteWriteConfig],
    ) -> Result<()> {
        // Pre-compile all edge stages before mutating any live field!
        let next_card = CardinalityGuard::new(&next.cardinality);
        let next_dedup = match next.dedup_min_scrape_interval {
            Some(interval) => Some(Deduplicator::new(interval)?),
            None => None,
        };
        let next_sa = StreamAggregator::new(&next.stream_aggr)?;

        let has_ext = !next.global.external_labels.is_empty();
        let has_card = next_card.is_enabled();
        let has_dedup = next_dedup.is_some();
        let has_sa = !next_sa.is_empty();

        // Swap edge stages cleanly and publish atomic fast-path flags with Release ordering.
        *self.external_labels.write() = next.global.external_labels.clone();
        self.has_external_labels.store(has_ext, Ordering::Release);
        *self.cardinality.write() = next_card;
        self.has_cardinality.store(has_card, Ordering::Release);
        *self.dedup.write() = next_dedup;
        self.has_dedup.store(has_dedup, Ordering::Release);
        *self.stream_aggr.write() = next_sa;
        self.has_stream_aggr.store(has_sa, Ordering::Release);

        if rebuild_fanout {
            // Shut down the previous fanout first so `ZMSPOOL1` flushes and releases `.spool.lock`.
            let old_fanout = {
                let empty = Arc::new(RemoteWriteFanout::with_options(
                    &[],
                    &self.spool_dir,
                    self.rw_opts,
                )?);
                std::mem::replace(&mut *self.fanout.write(), empty)
            };
            old_fanout.flush();
            old_fanout.shutdown().await;
            drop(old_fanout);

            match RemoteWriteFanout::with_options(&next.remote_write, &self.spool_dir, self.rw_opts)
            {
                Ok(new_fanout) => {
                    *self.fanout.write() = Arc::new(new_fanout);
                }
                Err(err) => {
                    // Roll back to previous remote_write config if opening the new fanout failed.
                    if let Ok(restored) = RemoteWriteFanout::with_options(
                        prev_remote_write,
                        &self.spool_dir,
                        self.rw_opts,
                    ) {
                        *self.fanout.write() = Arc::new(restored);
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    pub fn flush_fanout(&self) {
        let fanout = Arc::clone(&*self.fanout.read());
        fanout.flush();
    }

    pub fn spool_dir(&self) -> &Path {
        &self.spool_dir
    }

    pub fn remotewrite_statuses(&self) -> Vec<RemoteWriteStatus> {
        let fanout = Arc::clone(&*self.fanout.read());
        fanout.statuses()
    }

    pub fn render_metrics(&self) -> String {
        let statuses = self.remotewrite_statuses();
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
        let fanout = Arc::clone(&*self.fanout.read());
        let rem_dedup = {
            let dedup = self.dedup.read();
            dedup.as_ref().map(Deduplicator::flush_all)
        };
        if let Some(rem) = rem_dedup
            && !rem.is_empty()
        {
            let pass = {
                let sa = self.stream_aggr.read();
                if !sa.is_empty() {
                    sa.ingest(rem).0
                } else {
                    rem
                }
            };
            if !pass.is_empty() {
                fanout.push_owned(pass);
            }
        }
        let aggr_out = {
            let sa = self.stream_aggr.read();
            if sa.is_empty() {
                AgentBatch::new()
            } else {
                sa.flush_all(now_ms)
            }
        };
        if !aggr_out.is_empty() {
            self.stats
                .stream_aggr_output_samples_total
                .fetch_add(aggr_out.sample_count() as u64, Ordering::Relaxed);
            fanout.push_owned(aggr_out);
        }
        fanout.flush();
        fanout.shutdown().await;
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
        b.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("pod", "p2"),
            ],
            value: 8.0,
            ts_ms: 5_000,
            start_ts_ms: 0,
        });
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
        pipeline.flush_fanout();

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

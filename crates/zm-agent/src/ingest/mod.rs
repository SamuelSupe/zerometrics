//! Multi-protocol push ingestion subsystem:
//! - Prometheus Remote Write v1 & v2 (`POST /api/v1/write`)
//! - OpenTelemetry OTLP/HTTP (protobuf + JSON) & OTLP/gRPC (`POST /v1/metrics`, `:4317`)
//! - InfluxDB Line Protocol (`POST /write`, `POST /api/v2/write`)
//! - Graphite Plaintext TCP & HTTP (`POST /api/v1/import/graphite`, `:2003`)
//! - OpenTSDB HTTP & Telnet TCP (`POST /api/put`, `:4242`)

pub mod graphite;
pub mod influx;
pub mod opentsdb;
pub mod otlp;
pub mod remote_write;

use crate::AgentPipeline;
use crate::model::AgentBatch;
use crate::remotewrite::{PassthroughBlock, WireComp, WireProto};
use crate::stats::AgentStats;
use parking_lot::RwLock;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Strict maximum decompressed push request body (32 MiB).
pub const MAX_PUSH_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Strict maximum scalar + histogram observations decoded per push request.
pub const MAX_PUSH_SAMPLES: usize = 500_000;
/// Strict maximum exemplars retained per push request.
pub const MAX_PUSH_EXEMPLARS: usize = 10_000;
/// Maximum concurrent TCP push connections per protocol listener (Graphite / OpenTSDB).
pub const MAX_TCP_CONNECTIONS: usize = 1024;
/// Maximum length of a single line on TCP plaintext push protocols (64 KiB).
pub const MAX_TCP_LINE_BYTES: usize = 64 * 1024;
/// Idle read timeout per TCP push connection.
pub const TCP_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Counts of decoded observations written during a push request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestCounts {
    pub samples: usize,
    pub histograms: usize,
    pub exemplars: usize,
}

impl IngestCounts {
    pub fn from_batch(batch: &AgentBatch) -> Self {
        Self {
            samples: batch.sample_count(),
            histograms: batch.histograms.len(),
            exemplars: batch.exemplars.len(),
        }
    }

    pub fn total_observations(self) -> usize {
        self.samples + self.histograms
    }
}

/// Shared handle used by HTTP, gRPC, and TCP push receivers to submit batches into the live
/// hot-reloadable [`AgentPipeline`] and maintain [`AgentStats`].
#[derive(Clone)]
pub struct PushIngestHandle {
    pub pipeline: Arc<RwLock<Arc<AgentPipeline>>>,
    pub stats: Arc<AgentStats>,
}

impl PushIngestHandle {
    pub fn new(pipeline: Arc<RwLock<Arc<AgentPipeline>>>, stats: Arc<AgentStats>) -> Self {
        Self { pipeline, stats }
    }

    /// Record a successfully decoded push batch into the live pipeline and stats.
    pub fn submit(&self, batch: AgentBatch) -> IngestCounts {
        let counts = IngestCounts::from_batch(&batch);
        self.stats
            .push_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let obs = counts.total_observations() as u64;
        if obs > 0 {
            self.stats
                .push_samples_total
                .fetch_add(obs, Ordering::Relaxed);
        }
        if !batch.is_empty() {
            let pipe = Arc::clone(&*self.pipeline.read());
            pipe.ingest(batch);
        }
        counts
    }

    /// Returns `true` if the live pipeline supports zero-reencode pass-through for `(proto, comp)`.
    #[inline]
    pub(crate) fn can_passthrough_rw(&self, proto: WireProto, comp: WireComp) -> bool {
        self.pipeline.read().can_passthrough_rw(proto, comp)
    }

    /// Attempt zero-reencode pass-through submission; updates stats identically to [`Self::submit`]
    /// if accepted, or returns `None` if caller must fall back to full decoding.
    pub(crate) fn try_submit_passthrough(&self, block: &PassthroughBlock) -> Option<IngestCounts> {
        let pipe = Arc::clone(&*self.pipeline.read());
        if !pipe.try_ingest_passthrough(block) {
            return None;
        }
        let counts = IngestCounts {
            samples: block.samples as usize,
            histograms: block.histograms as usize,
            exemplars: block.exemplars as usize,
        };
        self.stats
            .push_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let obs = counts.total_observations() as u64;
        if obs > 0 {
            self.stats
                .push_samples_total
                .fetch_add(obs, Ordering::Relaxed);
        }
        Some(counts)
    }

    /// Record a rejected/failed push request.
    pub fn record_error(&self) {
        self.stats
            .push_requests_total
            .fetch_add(1, Ordering::Relaxed);
        self.stats.push_errors_total.fetch_add(1, Ordering::Relaxed);
    }
}

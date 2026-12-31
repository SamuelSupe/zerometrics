//! ZeroMetrics storage, query, and replication engines.
//!
//! Strictly acyclic workspace facade re-exporting:
//! - `zm-promql`: Pure-Rust Prometheus 3.17.0 compatible PromQL & Remote Read engine
//! - `zm-core`: Data model, canonical catalog, Delta state, codecs, and Zerolang leaves
//! - `zm-storage`: TSDB engine, sparse paged Head, rollups, object cold tier, tenancy, ingest
//! - `zm-cluster`: Shared-Nothing replication, v6 ShardGroup WAL, CAS snapshots, pushdown, RangeCache
//! - `zm-http`: Unified HTTP/gRPC server, mTLS transport, OTLP collector, and cluster runtime bridge

pub use zm_cluster::{cluster, query};
pub use zm_core::{catalog, codec, delta, history, kernel, model, wire};
pub use zm_http::http;
pub use zm_storage::{config, ingest, storage, tenant};

#[doc(hidden)]
pub mod runtime {
    use tracing_subscriber::EnvFilter;

    pub const DEFAULT_LOG_FILTER: &str =
        "zerometrics=info,zm_storage=info,zm_cluster=info,zm_http=info";

    pub fn init_default() {
        init(DEFAULT_LOG_FILTER);
    }

    pub fn init(default_filter: &str) {
        tracing_subscriber::fmt()
            .with_ansi(false)
            // Keep stdout machine-readable even when a publication needs retries.
            .with_writer(std::io::stderr)
            // stderr may share a full disk with stdout and the WAL. Failing
            // to log an event must not panic a storage worker.
            .log_internal_errors(false)
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| EnvFilter::new(default_filter)),
            )
            .init();
        // Keep the same explicit provider as the tonic mesh.
        #[allow(deprecated)]
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    }

    pub async fn terminate() {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {},
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
}

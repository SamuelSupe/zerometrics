//! ZeroMetrics HTTP/gRPC serving layer and role runtime bridge.
//! Strictly depends only on `zm-core`, `zm-promql`, `zm-storage`, and `zm-cluster` (acyclic).
pub use zm_cluster::{cluster, query};
pub use zm_core::{catalog, codec, delta, history, kernel, model, wire};
pub use zm_storage::{config, ingest, storage, tenant};

pub mod http;

//! ZeroMetrics Shared-Nothing cluster consensus/replication, v6 ShardGroup WAL,
//! CAS Blob Pool snapshots, and pure-Rust PromQL + distributed pushdown adapter.
//! Strictly depends only on `zm-core`, `zm-promql`, and `zm-storage` (acyclic).
pub use zm_core::{catalog, codec, delta, history, kernel, model, wire};
pub use zm_storage::{config, ingest, storage, tenant};

pub mod cluster;
pub mod query;

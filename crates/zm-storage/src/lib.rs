//! ZeroMetrics storage, tenancy, configuration, and ingestion crate.
//! Strictly depends only on `zm-core` and `zm-promql` (acyclic).
pub use zm_core::{catalog, codec, delta, history, io_uring, kernel, layout, model, wire};

pub mod config;
pub mod ingest;
pub mod storage;
pub mod tenant;

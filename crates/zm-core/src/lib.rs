//! Core ZeroMetrics leaf crate: data model, wire encoding, canonical catalog,
//! Delta accumulator, SHA-256/bincode codecs, replica history merge, and Zerolang leaves.
pub mod catalog;
pub mod codec;
pub mod delta;
pub mod history;
pub mod io_uring;
pub mod kernel;
pub mod layout;
pub mod model;
pub mod prop;
pub mod wire;

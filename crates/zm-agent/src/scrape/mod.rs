//! Pull scraper subsystem: Rendezvous Hash sharding, Prometheus Text/OpenMetrics/UTF-8
//! parser, Protobuf exposition parser (including Native Histograms), and staggered scheduler.

pub mod parser_proto;
pub mod parser_text;
pub mod scheduler;
pub mod sharding;

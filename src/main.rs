use anyhow::{Result, ensure};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use zerometrics::{
    config::{Config, SegmentCompression, VerifySegments, WalMode},
    http, kernel, runtime,
};

#[derive(Parser, Debug)]
#[command(version, about)]
struct Cli {
    /// YAML configuration file. CLI arguments take precedence.
    #[arg(short, long, alias = "cluster-config")]
    config: Option<PathBuf>,
    #[command(flatten)]
    cluster: zerometrics::cluster::Args,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    http_addr: Option<SocketAddr>,
    #[arg(long)]
    grpc_addr: Option<SocketAddr>,
    #[arg(long, value_enum)]
    wal: Option<WalMode>,
    /// Segment startup verification depth (`full` checks all pages; `index` checks footers/indices and verifies pages on read).
    #[arg(long, value_enum)]
    verify_segments: Option<VerifySegments>,
    /// Segment page compression tiering (`auto`: hot L0/L1 LZ4 + cold L2+ Zstd; `lz4`; `zstd`).
    #[arg(long, value_enum)]
    segment_compression: Option<SegmentCompression>,
    #[arg(long)]
    expected_series: Option<usize>,
    #[arg(long)]
    checkpoint_points: Option<usize>,
    /// Use Rust reference kernels for comparison.
    #[arg(long)]
    no_zerolang: bool,
    /// Bypass whole and sliding range results. Does not disable storage block caching.
    #[arg(long)]
    no_query_cache: bool,
    /// Run every expression with the upstream PromQL evaluator.
    #[arg(long, alias = "no-pushdown")]
    no_batch_queries: bool,
    /// Validate configuration and exit without opening storage.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    runtime::init("zerometrics=info,zm_storage=info,zm_cluster=info,zm_http=info");
    let cli = Cli::parse();
    if cli.cluster.role.is_some() {
        ensure!(
            cli.expected_series.is_none() && cli.checkpoint_points.is_none(),
            "use cluster policy and resources to configure all replicas together"
        );
        kernel::set_enabled(!cli.no_zerolang);
        let opts = zerometrics::cluster::Options {
            wal: cli.wal,
            path: cli.config.unwrap_or_default(),
            root: cli.data_dir,
            http: cli.http_addr,
            grpc: cli.grpc_addr,
            batch: !cli.no_batch_queries,
            check: cli.check_config,
        };
        return http::run_cluster(cli.cluster, opts, runtime::terminate()).await;
    }
    let mut cfg = if let Some(path) = cli.config {
        Config::load(&path)?
    } else {
        Config::default()
    };
    if let Some(path) = cli.data_dir {
        cfg.data_dir = path;
    }
    if let Some(a) = cli.http_addr {
        cfg.http_addr = a;
    }
    if let Some(a) = cli.grpc_addr {
        cfg.grpc_addr = a;
    }
    if let Some(w) = cli.wal {
        cfg.wal = w;
    }
    if let Some(v) = cli.verify_segments {
        cfg.verify_segments = v;
    }
    if let Some(c) = cli.segment_compression {
        cfg.segment_compression = c;
    }
    if let Some(n) = cli.expected_series {
        cfg.expected_series = n;
    }
    if let Some(n) = cli.checkpoint_points {
        cfg.checkpoint_points = n;
    }
    if cli.no_zerolang {
        cfg.zerolang = false;
    }
    if cli.no_query_cache {
        cfg.query_result_cache = false;
    }
    if cli.no_batch_queries {
        cfg.batch_queries = false;
    }
    cfg.validate()?;
    cfg.platform.validate(&cfg.cluster_id, &cfg)?;
    if cli.check_config {
        println!("configuration valid");
        return Ok(());
    }
    kernel::set_enabled(cfg.zerolang);
    http::standalone(cfg, runtime::terminate()).await
}

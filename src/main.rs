use anyhow::{Result, ensure};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use zerometrics::{
    config::{Config, SegmentCompression, VerifySegments, WalMode},
    http,
    io_uring::IoEngine,
    kernel, runtime,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum IoEngineArg {
    Auto,
    #[value(alias = "io_uring", alias = "io-uring")]
    Uring,
    Posix,
}

impl From<IoEngineArg> for IoEngine {
    fn from(arg: IoEngineArg) -> Self {
        match arg {
            IoEngineArg::Auto => IoEngine::Auto,
            IoEngineArg::Uring => IoEngine::Uring,
            IoEngineArg::Posix => IoEngine::Posix,
        }
    }
}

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
    /// Storage I/O engine (`auto`: Linux io_uring with POSIX fallback; `uring`: require io_uring; `posix`).
    #[arg(long, value_enum)]
    io_engine: Option<IoEngineArg>,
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
    runtime::init_default();
    let cli = Cli::parse();
    if cli.cluster.role.is_some() {
        ensure!(
            cli.expected_series.is_none() && cli.checkpoint_points.is_none(),
            "use cluster policy and resources to configure all replicas together"
        );
        kernel::set_enabled(!cli.no_zerolang);
        if !cli.check_config {
            runtime::init_io_engine(cli.io_engine.map(Into::into), None)?;
        }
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
    let (mut cfg, io_engine_set) = if let Some(path) = cli.config {
        Config::load_checked(&path)?
    } else {
        (Config::default(), false)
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
    if let Some(e) = cli.io_engine {
        cfg.io_engine = e.into();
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
    cfg.io_engine = runtime::init_io_engine(
        cli.io_engine.map(Into::into),
        Some((cfg.io_engine, io_engine_set)),
    )?;
    http::standalone(cfg, runtime::terminate()).await
}

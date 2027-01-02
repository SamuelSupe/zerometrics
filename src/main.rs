use anyhow::{Result, ensure};
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use zerometrics::{cli, config::*, http, kernel, runtime};

macro_rules! cli_fields {
    ($($(#[$m:meta])* $f:ident: $t:ty),* $(,)?) => {
        #[derive(Parser, Debug)]
        #[command(version, about)]
        struct Cli { $($(#[$m])* $f: $t,)* }
    };
}
cli_fields!(
    #[arg(short, long, alias = "cluster-config")] config: Option<PathBuf>,
    #[command(flatten)] cluster: zerometrics::cluster::Args,
    #[arg(long)] data_dir: Option<PathBuf>, #[arg(long)] http_addr: Option<SocketAddr>,
    #[arg(long)] grpc_addr: Option<SocketAddr>, #[arg(long, value_enum)] wal: Option<WalMode>,
    #[arg(long, value_enum)] io_engine: Option<cli::IoEngineArg>,
    #[arg(long, value_enum)] verify_segments: Option<VerifySegments>,
    #[arg(long, value_enum)] segment_compression: Option<SegmentCompression>,
    #[arg(long)] expected_series: Option<usize>, #[arg(long)] checkpoint_points: Option<usize>,
    #[arg(long)] no_zerolang: bool, #[arg(long)] no_query_cache: bool,
    #[arg(long, alias = "no-pushdown")] no_batch_queries: bool, #[arg(long)] check_config: bool,
);
macro_rules! set_some { ($c:expr, $cfg:expr; $($f:ident),*) => { $(if let Some(v) = $c.$f { $cfg.$f = v; })* }; }

#[tokio::main]
async fn main() -> Result<()> {
    runtime::init_default();
    let c = Cli::parse();
    let io = c.io_engine.map(Into::into);
    if c.cluster.role.is_some() {
        let ok = c.expected_series.is_none() && c.checkpoint_points.is_none();
        ensure!(
            ok,
            "use cluster policy and resources to configure all replicas together"
        );
        let o = zerometrics::cluster::Options {
            wal: c.wal,
            path: c.config.unwrap_or_default(),
            root: c.data_dir,
            http: c.http_addr,
            grpc: c.grpc_addr,
            batch: !c.no_batch_queries,
            check: c.check_config,
        };
        if !c.check_config {
            runtime::init_io_engine(io, None)?;
        }
        return cli::run_plan((c.cluster, o, !c.no_zerolang, None)).await;
    }
    let config_path = c.config.clone();
    let (mut cfg, set) = c
        .config
        .as_deref()
        .map_or_else(|| Ok((Config::default(), false)), Config::load_checked)?;
    set_some!(c, cfg; data_dir, http_addr, grpc_addr, wal, verify_segments, segment_compression, expected_series, checkpoint_points);
    if let Some(e) = io {
        cfg.io_engine = e;
    }
    cfg.zerolang &= !c.no_zerolang;
    cfg.query_result_cache &= !c.no_query_cache;
    cfg.batch_queries &= !c.no_batch_queries;
    cfg.validate()?;
    cfg.platform.validate(&cfg.cluster_id, &cfg)?;
    if c.check_config {
        println!("configuration valid");
        return Ok(());
    }
    if let Some(level) = &cfg.log_level {
        runtime::set_log_filter(level)?;
    }
    kernel::set_enabled(cfg.zerolang);
    cfg.io_engine = runtime::init_io_engine(io, Some((cfg.io_engine, set)))?;
    http::standalone_with_config_path(cfg, config_path, runtime::terminate()).await
}

//! Standalone `zeroagent` lightweight metrics collector binary.

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use tracing_subscriber::{
    EnvFilter, Registry, layer::SubscriberExt, reload, util::SubscriberInitExt,
};
use zm_agent::config::AgentConfig;
use zm_agent::http_util::validate_log_filter;
use zm_agent::reload::{AgentRuntime, register_log_filter_handler};
use zm_agent::scrape::sharding::TargetSharder;
use zm_agent::server::AgentServer;
use zm_core::io_uring::{self, IoEngine};

const DEFAULT_LOG_FILTER: &str = "zeroagent=info,zm_agent=info,zm_core=info";

type FilterHandle = reload::Handle<EnvFilter, Registry>;
static LOG_RELOAD: OnceLock<FilterHandle> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum IoEngineArg {
    Auto,
    #[value(alias = "io_uring", alias = "io-uring")]
    Uring,
    Posix,
}

impl From<IoEngineArg> for IoEngine {
    fn from(a: IoEngineArg) -> Self {
        match a {
            IoEngineArg::Auto => IoEngine::Auto,
            IoEngineArg::Uring => IoEngine::Uring,
            IoEngineArg::Posix => IoEngine::Posix,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "zeroagent",
    version,
    about = "Lightweight high-performance metrics collector (pull scraper, multi-protocol push, edge stream aggregation, io_uring disk spool, Remote Write v2/Zstd)"
)]
struct Cli {
    /// Path to YAML configuration file (Prometheus-compatible + zeroagent extensions).
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// HTTP listen address for Web UI, diagnostics, push ingest, /metrics, and /-/reload.
    #[arg(long)]
    http_addr: Option<SocketAddr>,

    /// Optional OTLP/gRPC push listen address (e.g. 0.0.0.0:4317).
    #[arg(long)]
    grpc_addr: Option<SocketAddr>,

    /// Optional Graphite Plaintext TCP push listen address (e.g. 0.0.0.0:2003).
    #[arg(long)]
    graphite_addr: Option<SocketAddr>,

    /// Optional OpenTSDB Telnet TCP push listen address (e.g. 0.0.0.0:4242).
    #[arg(long)]
    opentsdb_addr: Option<SocketAddr>,

    /// Root directory for per-destination ZMSPOOL1 persistent disk spools.
    #[arg(long)]
    spool_dir: Option<PathBuf>,

    /// Linux I/O engine for disk spool: auto (prefer io_uring), uring, or posix.
    #[arg(long, value_enum)]
    io_engine: Option<IoEngineArg>,

    /// Total number of zeroagent instances participating in consistent-hash scrape sharding.
    #[arg(long)]
    cluster_members_count: Option<usize>,

    /// Zero-based shard ordinal (0..N-1); auto-derived from POD_NAME when omitted.
    #[arg(long)]
    cluster_member_num: Option<usize>,

    /// Number of zeroagent instances scraping each target (1 <= R <= N).
    #[arg(long)]
    cluster_replication_factor: Option<usize>,

    /// Validate configuration and exit without starting listeners.
    #[arg(long)]
    check_config: bool,

    /// Disable statically verified Zerolang SIMD kernels.
    #[arg(long)]
    no_zerolang: bool,
}

fn init_logging() {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_FILTER));
    let (reload_layer, handle) = reload::Layer::new(filter);
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .log_internal_errors(false);
    if tracing_subscriber::registry()
        .with(reload_layer)
        .with(fmt_layer)
        .try_init()
        .is_ok()
    {
        let _ = LOG_RELOAD.set(handle);
    }
    register_log_filter_handler(Arc::new(set_log_filter));
    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
}

fn set_log_filter(filter: &str) -> Result<()> {
    validate_log_filter(filter)?;
    let parsed = EnvFilter::try_new(filter)
        .map_err(|e| anyhow::anyhow!("invalid log_level filter {filter:?}: {e}"))?;
    if let Some(handle) = LOG_RELOAD.get() {
        handle
            .reload(parsed)
            .map_err(|e| anyhow::anyhow!("failed reloading log_level: {e}"))?;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging();
    let cli = Cli::parse();

    let mut cfg = match cli.config.as_deref() {
        Some(path) => AgentConfig::from_file(path)?,
        None => AgentConfig::default(),
    };

    if let Some(addr) = cli.http_addr {
        cfg.http_addr = addr;
    }
    if let Some(addr) = cli.grpc_addr {
        cfg.grpc_addr = Some(addr);
    }
    if let Some(addr) = cli.graphite_addr {
        cfg.graphite_addr = Some(addr);
    }
    if let Some(addr) = cli.opentsdb_addr {
        cfg.opentsdb_addr = Some(addr);
    }
    if let Some(dir) = cli.spool_dir {
        cfg.spool_dir = dir;
    }
    if let Some(eng) = cli.io_engine {
        cfg.io_engine = match eng {
            IoEngineArg::Auto => "auto".to_owned(),
            IoEngineArg::Uring => "uring".to_owned(),
            IoEngineArg::Posix => "posix".to_owned(),
        };
    }
    if let Some(n) = cli.cluster_members_count {
        cfg.cluster.members_count = n;
    }
    if let Some(k) = cli.cluster_member_num {
        cfg.cluster.member_num = Some(k);
    }
    if let Some(r) = cli.cluster_replication_factor {
        cfg.cluster.replication_factor = r;
    }

    cfg.validate()?;
    if let Some(ref lvl) = cfg.log_level {
        validate_log_filter(lvl)?;
    }
    if cli.check_config {
        // Validate sharding bounds if member_num or single-member cluster is configured.
        if cfg.cluster.members_count == 1 || cfg.cluster.member_num.is_some() {
            let _ = TargetSharder::from_config(&cfg.cluster)?;
        }
        println!("configuration valid");
        return Ok(());
    }

    if let Some(ref lvl) = cfg.log_level {
        set_log_filter(lvl)?;
    }

    zm_core::kernel::set_enabled(!cli.no_zerolang);
    let io_mode = IoEngine::from_str(&cfg.io_engine)
        .map_err(|e| anyhow::anyhow!("{e}"))
        .context("invalid io_engine")?;
    io_uring::configure(io_mode).map_err(anyhow::Error::msg)?;

    let runtime = AgentRuntime::start(cfg.clone(), cli.config.clone())?;
    let server = AgentServer::start(Arc::clone(&runtime), &cfg).await?;

    eprintln!("zeroagent listening on http={}", server.http_addr);
    if let Some(a) = server.grpc_addr {
        eprintln!("zeroagent OTLP/gRPC listening on {a}");
    }
    if let Some(a) = server.graphite_addr {
        eprintln!("zeroagent Graphite TCP listening on {a}");
    }
    if let Some(a) = server.opentsdb_addr {
        eprintln!("zeroagent OpenTSDB TCP listening on {a}");
    }

    // Wire SIGHUP -> atomic live config reload, and SIGINT/SIGTERM -> graceful shutdown.
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sighup = signal(SignalKind::hangup())?;
        let mut sigterm = signal(SignalKind::terminate())?;
        let reload_rt = Arc::clone(&runtime);
        let sighup_task = tokio::spawn(async move {
            while sighup.recv().await.is_some() {
                match reload_rt.reload_from_disk().await {
                    Ok(()) => eprintln!("zeroagent configuration reloaded via SIGHUP"),
                    Err((_, msg)) => eprintln!("zeroagent SIGHUP reload failed: {msg}"),
                }
            }
        });

        tokio::select! {
            _ = sigterm.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
        sighup_task.abort();
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }

    server.shutdown().await;
    Ok(())
}

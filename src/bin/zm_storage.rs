//! Dedicated ZeroMetrics Shared-Nothing storage replica binary (`zm-storage`).
use anyhow::Result;
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use zerometrics::{
    cluster::{AdminArgs, Args, Mode, Options},
    config::WalMode,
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
#[command(
    name = "zm-storage",
    version,
    about = "ZeroMetrics Shared-Nothing storage replica node"
)]
struct Cli {
    /// Signed cluster deployment manifest.
    #[arg(short, long, alias = "cluster-config")]
    config: PathBuf,
    /// Name of this storage member in the deployment and its TLS identity.
    #[arg(long)]
    node_id: String,
    /// Local storage volume root directory.
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Override health/metrics HTTP bind address.
    #[arg(long)]
    http_addr: Option<SocketAddr>,
    /// Override WAL sync mode.
    #[arg(long, value_enum)]
    wal: Option<WalMode>,
    /// Storage I/O engine (`auto`: Linux io_uring with POSIX fallback; `uring`: require io_uring; `posix`).
    #[arg(long, value_enum)]
    io_engine: Option<IoEngineArg>,
    /// Initialize a new, empty volume using the initial routing table.
    #[arg(long, conflicts_with = "join")]
    bootstrap: bool,
    /// Initialize a replacement on an empty volume until zm-repair restores it.
    #[arg(long, conflicts_with_all = ["bootstrap", "join"])]
    recover_volume: bool,
    /// Join a staged deployment as a newly provisioned identity.
    #[arg(long)]
    join: bool,
    /// Writable directory for this identity's local generation guard.
    #[arg(long)]
    node_state_dir: Option<PathBuf>,
    /// Ed25519 deployment public trust anchor path.
    #[arg(long)]
    config_public_key: Option<PathBuf>,
    /// Use Rust reference kernels for comparison.
    #[arg(long)]
    no_zerolang: bool,
    /// Validate configuration and exit without opening storage.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    runtime::init_default();
    let cli = Cli::parse();
    kernel::set_enabled(!cli.no_zerolang);
    if !cli.check_config {
        runtime::init_io_engine(cli.io_engine.map(Into::into), None)?;
    }
    let mut operation = AdminArgs::default();
    operation.config_public_key = cli.config_public_key;
    let args = Args {
        role: Some(Mode::Storage),
        node_id: Some(cli.node_id),
        bootstrap: cli.bootstrap,
        recover_volume: cli.recover_volume,
        join: cli.join,
        once: false,
        node_state_dir: cli.node_state_dir,
        operation,
    };
    let opts = Options {
        wal: cli.wal,
        path: cli.config,
        root: cli.data_dir,
        http: cli.http_addr,
        grpc: None,
        batch: true,
        check: cli.check_config,
    };
    http::run_cluster(args, opts, runtime::terminate()).await
}

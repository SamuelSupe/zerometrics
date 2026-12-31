//! Dedicated ZeroMetrics stateless ingestion gateway binary (`zm-insert`).
use anyhow::Result;
use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
use zerometrics::{
    cluster::{AdminArgs, Args, Mode, Options},
    http, kernel, runtime,
};

#[derive(Parser, Debug)]
#[command(
    name = "zm-insert",
    version,
    about = "ZeroMetrics stateless ingestion gateway (Remote Write v1/v2 + OTLP HTTP/gRPC)"
)]
struct Cli {
    /// Signed cluster deployment manifest.
    #[arg(short, long, alias = "cluster-config")]
    config: PathBuf,
    /// Name of this insert gateway in the deployment and its TLS identity.
    #[arg(long)]
    node_id: String,
    /// Override HTTP bind address.
    #[arg(long)]
    http_addr: Option<SocketAddr>,
    /// Override OTLP gRPC bind address.
    #[arg(long)]
    grpc_addr: Option<SocketAddr>,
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
    /// Validate configuration and exit.
    #[arg(long)]
    check_config: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    runtime::init("zerometrics=info,zm_storage=info,zm_cluster=info,zm_http=info");
    let cli = Cli::parse();
    kernel::set_enabled(!cli.no_zerolang);
    let mut operation = AdminArgs::default();
    operation.config_public_key = cli.config_public_key;
    let args = Args {
        role: Some(Mode::Insert),
        node_id: Some(cli.node_id),
        bootstrap: false,
        recover_volume: false,
        join: cli.join,
        once: false,
        node_state_dir: cli.node_state_dir,
        operation,
    };
    let opts = Options {
        wal: None,
        path: cli.config,
        root: None,
        http: cli.http_addr,
        grpc: cli.grpc_addr,
        batch: true,
        check: cli.check_config,
    };
    http::run_cluster(args, opts, runtime::terminate()).await
}

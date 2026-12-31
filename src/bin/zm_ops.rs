//! Dedicated ZeroMetrics cluster administration, backup, and anti-entropy repair binary (`zm-ops`).
use anyhow::Result;
use clap::{Parser, ValueEnum};
use std::path::PathBuf;
use zerometrics::{
    cluster::{AdminArgs, Args, Mode, Options},
    http, kernel, runtime,
};

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
enum OpsRole {
    #[value(name = "zm-admin", alias = "admin")]
    Admin,
    #[value(name = "zm-backup", alias = "backup")]
    Backup,
    #[value(name = "zm-repair", alias = "repair")]
    Repair,
}

impl From<OpsRole> for Mode {
    fn from(role: OpsRole) -> Self {
        match role {
            OpsRole::Admin => Mode::Admin,
            OpsRole::Backup => Mode::Backup,
            OpsRole::Repair => Mode::Repair,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "zm-ops",
    version,
    about = "ZeroMetrics cluster administration, backup, and anti-entropy repair CLI"
)]
struct Cli {
    /// Operational role to run.
    #[arg(long, value_enum, default_value_t = OpsRole::Admin)]
    role: OpsRole,
    /// Signed cluster deployment manifest.
    #[arg(short, long, alias = "cluster-config")]
    config: Option<PathBuf>,
    /// Name of this client in the deployment and its TLS identity.
    #[arg(long)]
    node_id: Option<String>,
    /// Run a single reconciliation pass and exit (zm-repair).
    #[arg(long)]
    once: bool,
    /// Writable directory for this identity's local generation guard.
    #[arg(long)]
    node_state_dir: Option<PathBuf>,
    #[command(flatten)]
    operation: AdminArgs,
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
    let args = Args {
        role: Some(cli.role.into()),
        node_id: cli.node_id,
        bootstrap: false,
        recover_volume: false,
        join: false,
        once: cli.once,
        node_state_dir: cli.node_state_dir,
        operation: cli.operation,
    };
    let opts = Options {
        wal: None,
        path: cli.config.unwrap_or_default(),
        root: None,
        http: None,
        grpc: None,
        batch: true,
        check: cli.check_config,
    };
    http::run_cluster(args, opts, runtime::terminate()).await
}

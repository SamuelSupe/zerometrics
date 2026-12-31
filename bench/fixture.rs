//! Offline, optional load-test tooling. This binary isn't linked into the service.
use clap::{Parser, ValueEnum};
use std::path::PathBuf;
use zerometrics::storage::fixture::Fixture;
#[derive(Parser)]
struct Args {
    #[arg(value_enum)]
    action: Action,
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    tenant_id: zerometrics::tenant::TenantId,
    #[arg(long, default_value_t = 10_000)]
    pools: u32,
    #[arg(long)]
    base_ms: i64,
    #[arg(long)]
    ledger: Option<PathBuf>,
    #[arg(long)]
    issued: Option<PathBuf>,
}
#[derive(Clone, ValueEnum)]
enum Action {
    Seed,
    Verify,
}

fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    let mut cfg = zerometrics::config::Config::load(&a.config)?;
    cfg.data_dir = a.data_dir;
    let f = Fixture::new(cfg, a.tenant_id, a.pools, a.base_ms)?;
    match a.action {
        Action::Seed => f.seed(),
        Action::Verify => f.verify(a.ledger.as_deref(), a.issued.as_deref()),
    }
}

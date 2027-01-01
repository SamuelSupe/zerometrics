//! Dedicated ZeroMetrics stateless ingestion gateway binary (`zm-insert`).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    zerometrics::cli::run::<zerometrics::cli::InsertCli>().await
}

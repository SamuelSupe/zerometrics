//! Dedicated ZeroMetrics cluster administration, backup, and anti-entropy repair binary (`zm-ops`).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    zerometrics::cli::run::<zerometrics::cli::OpsCli>().await
}

//! Dedicated ZeroMetrics Shared-Nothing storage replica binary (`zm-storage`).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    zerometrics::cli::run::<zerometrics::cli::StorageCli>().await
}

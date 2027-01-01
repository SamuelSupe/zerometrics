//! Dedicated ZeroMetrics stateless query & PromQL gateway binary (`zm-select`).
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    zerometrics::cli::run::<zerometrics::cli::SelectCli>().await
}

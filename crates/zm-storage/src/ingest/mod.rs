pub mod histogram;
pub mod otlp;
pub mod remote;

/// The protocol adapters preserve their own counting and error semantics
/// regardless of whether the commit is local or crosses shard boundaries.
pub trait Destination: Clone + Send + Sync + 'static {
    fn config(&self) -> &crate::config::Config;
    /// Optional local storage handle for recording exemplars alongside ingested samples.
    fn exemplar_db(&self) -> Option<&crate::storage::Database> {
        None
    }
    /// The wire length is counted before OTLP expansion or arena allocation.
    fn write_decoded(
        &self,
        batch: crate::model::Batch,
        received: i64,
        decoded_bytes: usize,
    ) -> impl std::future::Future<
        Output = Result<crate::storage::Outcome, crate::storage::WriteError>,
    > + Send;
}
impl Destination for crate::storage::Database {
    fn config(&self) -> &crate::config::Config {
        self.config()
    }
    fn exemplar_db(&self) -> Option<&crate::storage::Database> {
        Some(self)
    }
    async fn write_decoded(
        &self,
        batch: crate::model::Batch,
        received: i64,
        _decoded_bytes: usize,
    ) -> Result<crate::storage::Outcome, crate::storage::WriteError> {
        self.write_at(batch, received).await
    }
}

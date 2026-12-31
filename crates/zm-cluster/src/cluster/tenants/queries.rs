//! Optional management fan-out. Neither availability nor query results
//! depend on another gateway's diagnostics listener.
use super::*;
use crate::{
    cluster::rpc::{Handler, Role},
    tenant::auth::{Action, Grant},
};
use std::sync::Weak;
use tokio::{sync::OwnedSemaphorePermit, time::Instant};

/// Decouples cluster management RPCs from `zm-http`'s `Access` struct.
pub trait LocalQueries: Send + Sync {
    fn local_queries(&self, grant: Grant, cancel: Option<&str>) -> serde_json::Value;
}

pub(super) struct Operations {
    pub hub: Weak<Hub>,
    pub access: Weak<dyn LocalQueries>,
}
#[tonic::async_trait]
impl Handler for Operations {
    async fn dispatch(
        &self,
        peer: &str,
        from: Role,
        call: Call,
        _until: Instant,
        _permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        let Some(h) = self.hub.upgrade() else {
            anyhow::bail!("gateway shutting down")
        };
        let Some(a) = self.access.upgrade() else {
            anyhow::bail!("request service shutting down")
        };
        match call {
            Call::QueryReport { grant, cancel } if from == Role::Select => {
                anyhow::ensure!(
                    grant.ingress == xxhash_rust::xxh3::xxh3_64(peer.as_bytes())
                        && grant.fresh(now_ms())
                        && h.catalog()?
                            .available(grant.tenant)
                            .is_some_and(|r| grant.permits(r, Action::Operate)),
                    "invalid operator grant"
                );
                let bytes = serde_json::to_vec(&a.local_queries(grant, cancel.as_deref()))?;
                anyhow::ensure!(bytes.len() <= 4 << 20, "diagnostics response too large");
                Ok(Reply::Data(bytes))
            }
            _ => anyhow::bail!("unsupported gateway request"),
        }
    }
}
impl Hub {
    pub fn name(&self) -> &str {
        &self.name
    }
    pub async fn serve_management(self: Arc<Self>, access: Weak<dyn LocalQueries>) -> Result<()> {
        if !self
            .client()
            .cfg()
            .transport
            .management
            .contains_key(self.name())
        {
            return std::future::pending().await;
        }
        let net = self.client().net.clone();
        net.serve(
            Arc::new(Operations {
                hub: Arc::downgrade(&self),
                access,
            }),
            std::future::pending(),
        )
        .await
    }
    pub async fn query_reports(
        &self,
        grant: Grant,
        cancel: Option<&str>,
    ) -> Result<Vec<(String, Option<serde_json::Value>)>, Denied> {
        let target = cancel.and_then(|id| id.rsplit_once('.').map(|v| v.0));
        let client = self.client();
        let peers = client.cfg().transport.clients.iter().filter(|n| {
            n.starts_with("select-")
                && n.as_str() != self.name()
                && target.is_none_or(|t| t == n.as_str())
        });
        let call = &Call::QueryReport {
            grant,
            cancel: cancel.map(str::to_owned),
        };
        let end = client.deadline();
        let client = &client;
        Ok(futures_util::future::join_all(peers.map(|name| async move {
            let node = xxhash_rust::xxh3::xxh3_64(name.as_bytes());
            let body = match client.net.call(node, call, end).await {
                Ok(Reply::Data(bytes)) => serde_json::from_slice(&bytes).ok(),
                _ => None,
            };
            (name.clone(), body)
        }))
        .await)
    }
}

//! Each gateway is pinned to one independently verified, immutable catalog.
use super::{
    config::{Deployment, NodeId},
    manifest::Catalog,
    ring::Loads,
    rpc::{Authority, Network, Role},
    wire::{Call, Reply},
};
use anyhow::{Result, ensure};
use futures_util::future::join_all;
use parking_lot::RwLock;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

/// A disconnected gateway cannot keep using an old generation indefinitely.
/// Measure from the start of a probe. Late replies never extend its life.
pub(super) const AUTHORITY_TTL: Duration = Duration::from_secs(4);
pub struct Client {
    pub net: Arc<Network>,
    pub(super) buffered: super::insert::Buffer,
    pub(super) budgets: Arc<super::budgets::Budgets>,
    pub(super) labels: super::indexed::labels::Seen,
    health: RwLock<Loads>,
    refreshing: tokio::sync::Mutex<()>,
    last: RwLock<Option<Instant>>,
}
impl Client {
    pub fn new(net: Arc<Network>) -> Arc<Self> {
        Self::with_budget(net, Default::default())
    }
    pub(super) fn with_budget(
        net: Arc<Network>,
        budgets: Arc<super::budgets::Budgets>,
    ) -> Arc<Self> {
        Arc::new(Self {
            buffered: super::insert::Buffer::new(net.cfg.resources.max_ingest_mib << 20),
            net,
            budgets,
            labels: Default::default(),
            health: Default::default(),
            refreshing: Default::default(),
            last: Default::default(),
        })
    }
    pub fn cfg(&self) -> &Deployment {
        &self.net.cfg
    }
    pub fn deadline(&self) -> Instant {
        Instant::now() + Duration::from_millis(self.cfg().resources.request_timeout_ms)
    }
    pub(super) fn witnessed(&self) -> bool {
        self.net.publication.get().is_none() || self.net.witnessed()
    }
    pub fn current(&self) -> Result<Arc<Catalog>> {
        ensure!(
            self.witnessed(),
            "deployment not confirmed by a storage majority"
        );
        ensure!(
            self.cfg().current() && self.net.publication.get().is_none_or(|v| v.serves()),
            "configuration lease expired or activation in progress"
        );
        if let Some(pin) = &self.cfg().restore_from
            && self.net.publication.get().is_some()
        {
            let health = self.health.read();
            ensure!(
                self.net
                    .catalog
                    .route
                    .nodes()
                    .iter()
                    .all(|id| health.get(id).is_some_and(|h| h
                        .origin
                        .is_some_and(|o| super::snapshot::name(&o) == *pin)
                        && h.slots.values().all(|s| !s.damaged))),
                "waiting for the complete restored volume set"
            );
        }
        Ok(self.net.catalog.clone())
    }
    pub fn node_status(&self) -> Loads {
        self.health.read().clone()
    }
    /// Compute cluster-wide immutable range watermark `(cache_epoch, safe_unchanged_before_ms)`
    /// by taking the minimum per-slot `unchanged_before` across every owner of every slot,
    /// minus clock-skew and heartbeat safety margin. Returns `None` if any replica is unhealthy,
    /// damaged, skewed, or on a different policy version.
    pub fn range_boundary(
        &self,
        tenant: crate::tenant::TenantId,
        policy: u64,
        backfill_ms: i64,
    ) -> Option<(u64, i64)> {
        let d = self.current().ok()?;
        if self
            .last
            .read()
            .is_none_or(|t| t.elapsed() > Duration::from_secs(5))
        {
            return None;
        }
        let health = self.health.read();
        let nodes = d.route.nodes();
        if nodes.is_empty()
            || nodes
                .iter()
                .any(|n| health.get(n).is_none_or(|h| h.clock_skewed))
        {
            return None;
        }
        let fallback_before = super::wall_ms().saturating_sub(backfill_ms);
        let mut min_before = i64::MAX;
        for slot in 0..self.cfg().shard_count {
            for &node in d.route.ring.owners(slot) {
                let h = health.get(&node)?;
                if d.volumes.get(&node) != Some(&h.volume)
                    || (h.revision != d.route.revision()
                        && h.previous_revision != Some(d.route.revision()))
                {
                    return None;
                }
                let load = h.slots.get(&slot)?;
                if load.damaged {
                    return None;
                }
                let before = match load.range_watermarks.get(&tenant) {
                    Some(&(ep, b)) if ep == policy => b,
                    Some(_) => return None,
                    None => fallback_before,
                };
                min_before = min_before.min(before);
            }
        }
        if min_before == i64::MAX {
            return None;
        }
        let margin = (self.cfg().resources.max_clock_skew_ms as i64).saturating_add(2_000);
        let safe_before = min_before.saturating_sub(margin);
        let mut seed = [0u8; 32];
        seed[..8].copy_from_slice(&d.route.revision().to_le_bytes());
        seed[8..16].copy_from_slice(&d.version.to_le_bytes());
        seed[16..24].copy_from_slice(&tenant.get().to_le_bytes());
        seed[24..32].copy_from_slice(&policy.to_le_bytes());
        let epoch = xxhash_rust::xxh3::xxh3_64(&seed);
        Some((epoch, safe_before))
    }
    pub fn ready(&self) -> bool {
        if self.net.publication.get().is_some_and(|v| v.backup_held()) {
            return false;
        }
        let Ok(d) = self.current() else { return false };
        if self
            .last
            .read()
            .is_none_or(|t| t.elapsed() > Duration::from_secs(5))
        {
            return false;
        }
        self.coverage(&d, &self.health.read())
            .all(|(_, n, needed)| n >= needed)
    }
    // Insert must satisfy W on both owner sets during a transfer. Select
    // continues to read the old ring until the coverage check publishes.
    pub(super) fn coverage<'a>(
        &'a self,
        d: &'a Catalog,
        health: &'a Loads,
    ) -> impl Iterator<Item = (u32, usize, usize)> + 'a {
        let cfg = self.cfg();
        let writer = matches!(super::rpc::role(cfg, &self.net.id), Ok(Role::Insert));
        (0..cfg.shard_count).map(move |s| {
            let live = |n: NodeId| {
                health.get(&n).is_some_and(|h| {
                    d.volumes.get(&n) == Some(&h.volume)
                        && (h.revision == d.route.revision()
                            || h.previous_revision == Some(d.route.revision()))
                        && h.slots.get(&s).is_some_and(|c| !c.damaged)
                })
            };
            if writer {
                let count = d.route.ranges(s).map(|r| r.votes(live)).min().unwrap_or(0);
                (s, count, cfg.write_mode.acks())
            } else {
                let range = d.route.ring.range(s);
                (
                    s,
                    range.owners.iter().filter(|id| live(**id)).count(),
                    range.reads(cfg.write_mode),
                )
            }
        })
    }
    pub(super) async fn inspect_nodes(
        &self,
        nodes: impl Iterator<Item = NodeId>,
        until: Instant,
    ) -> Loads {
        let results = join_all(nodes.map(|id| async move {
            match self.net.call(id, &Call::Status, until).await {
                Ok(Reply::Status(s)) if s.node == id && !s.clock_skewed => Some((id, *s)),
                Err(error) => {
                    tracing::debug!(node=id,%error,"replica health probe failed");
                    None
                }
                _ => None,
            }
        }))
        .await;
        results.into_iter().flatten().collect()
    }
    pub async fn observe(&self, until: Instant) -> Loads {
        let started = Instant::now();
        let observation = Authority::start();
        let values = self
            .inspect_nodes(self.cfg().storage.iter().map(|n| n.number()), until)
            .await;
        if values.len() > self.cfg().storage.len() / 2 {
            self.net.witness(observation);
        }
        *self.health.write() = values.clone();
        *self.last.write() = Some(started);
        values
    }
    // Initial activation and periodic renewals use the same bounded
    // round. A silent minority cannot consume the entire observation TTL.
    pub(super) async fn refresh(&self) {
        let requested = Instant::now();
        let _poll = self.refreshing.lock().await;
        if self.last.read().is_some_and(|started| started >= requested) {
            return;
        }
        self.observe(
            self.deadline()
                .min(Instant::now() + Duration::from_millis(1200)),
        )
        .await;
    }
    // A restarted owner may already be accepting the older routing window
    // while the periodic probe still reports its outage. Coalesce concurrent
    // negative checks. Never admit from the queue on a failed or expired check.
    pub(super) async fn ready_for_queue(&self, until: Instant) -> bool {
        self.ready()
            || (tokio::time::timeout_at(until, self.refresh()).await.is_ok() && self.ready())
    }
    pub fn follow(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(c) = weak.upgrade() {
                c.refresh().await;
                drop(c);
                tokio::time::sleep(Duration::from_millis(750)).await;
            }
        });
    }
}

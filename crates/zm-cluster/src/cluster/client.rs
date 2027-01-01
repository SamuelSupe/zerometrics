//! Each gateway is pinned to one independently verified, immutable catalog.
use super::config::{Deployment, NodeId};
use super::rpc::{Authority, Network, Role};
use super::wire::{self, Call, Reply};
use super::{manifest::Catalog, ring::Loads};
use anyhow::{Result, ensure};
use futures_util::future::join_all;
use parking_lot::RwLock;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

pub(super) const AUTHORITY_TTL: Duration = Duration::from_secs(4);
const CACHE_HEALTH_TTL: Duration = Duration::from_millis(1_500);

pub struct Client {
    pub net: Arc<Network>,
    pub(super) buffered: super::insert::Buffer,
    pub(super) budgets: Arc<super::tenants::Budgets>,
    pub(super) labels: super::indexed::Seen,
    health: RwLock<Loads>,
    refreshing: tokio::sync::Mutex<()>,
    last: RwLock<Option<Instant>>,
}
impl Client {
    pub fn new(net: Arc<Network>) -> Arc<Self> {
        Self::with_budget(net, Default::default())
    }
    pub(super) fn with_budget(net: Arc<Network>, b: Arc<super::tenants::Budgets>) -> Arc<Self> {
        let cap = net.cfg.resources.max_ingest_mib << 20;
        Arc::new(Self {
            buffered: super::insert::Buffer::new(cap),
            net,
            budgets: b,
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
        ensure!(self.witnessed(), "deployment not confirmed by majority");
        let pg = self.net.publication.get();
        let ok = self.cfg().current() && pg.is_none_or(|v| v.serves());
        ensure!(ok, "configuration lease expired or fenced");
        if let (Some(pin), Some(_)) = (&self.cfg().restore_from, pg) {
            let health = self.health.read();
            let restored = self.net.catalog.route.nodes().iter().all(|id| {
                health.get(id).is_some_and(|h| {
                    let o = h.origin.is_some_and(|o| super::snapshot::name(&o) == *pin);
                    o && h.slots.values().all(|s| !s.damaged)
                })
            });
            ensure!(restored, "waiting for restored volume set");
        }
        Ok(self.net.catalog.clone())
    }
    #[cfg(test)]
    pub(crate) fn set_health_for_test(&self, loads: Loads, at: Instant) {
        (*self.health.write(), *self.last.write()) = (loads, Some(at));
    }
    pub fn node_status(&self) -> Loads {
        self.health.read().clone()
    }
    fn healthy_slot<'a>(d: &Catalog, h: &'a Loads, n: NodeId, s: u32) -> Option<&'a wire::Load> {
        let (h, rev) = (h.get(&n)?, d.route.revision());
        let ok = d.volumes.get(&n) == Some(&h.volume)
            && (h.revision == rev || h.previous_revision == Some(rev));
        ok.then(|| h.slots.get(&s).filter(|s| !s.damaged)).flatten()
    }
    pub fn range_boundary(
        &self,
        tenant: crate::tenant::TenantId,
        policy: u64,
        cacheable: bool,
    ) -> Option<(u64, i64)> {
        if !cacheable || !self.cfg().resources.query_result_cache {
            return None;
        }
        let d = self.current().ok()?;
        let fresh = self
            .last
            .read()
            .is_some_and(|t| t.elapsed() <= CACHE_HEALTH_TTL);
        let (health, nodes) = (self.health.read(), d.route.nodes());
        if !fresh
            || nodes.is_empty()
            || nodes
                .iter()
                .any(|n| health.get(n).is_none_or(|h| h.clock_skewed))
        {
            return None;
        }
        let mut h = xxhash_rust::xxh3::Xxh3::new();
        for w in [d.route.revision(), d.version, tenant.get(), policy] {
            h.update(&w.to_le_bytes());
        }
        let mut min_before = i64::MAX;
        for slot in 0..self.cfg().shard_count {
            for &node in d.route.ring.owners(slot) {
                let s = Self::healthy_slot(&d, &health, node, slot)?;
                let &(tag, before) = s.range_watermarks.get(&tenant)?;
                if !wire::watermark_policy_matches(tag, policy) {
                    return None;
                }
                h.update(&slot.to_le_bytes());
                h.update(&node.to_le_bytes());
                h.update(&tag.to_le_bytes());
                min_before = min_before.min(before);
            }
        }
        let margin = (self.cfg().resources.max_clock_skew_ms as i64).saturating_add(2_000);
        (min_before != i64::MAX).then(|| (h.digest(), min_before.saturating_sub(margin)))
    }
    pub fn ready(&self) -> bool {
        if self.net.publication.get().is_some_and(|v| v.backup_held()) {
            return false;
        }
        let Ok(d) = self.current() else { return false };
        let fresh = self
            .last
            .read()
            .is_some_and(|t| t.elapsed() <= Duration::from_secs(5));
        fresh
            && self
                .coverage(&d, &self.health.read())
                .all(|(_, n, need)| n >= need)
    }
    pub(super) fn coverage<'a>(
        &'a self,
        d: &'a Catalog,
        health: &'a Loads,
    ) -> impl Iterator<Item = (u32, usize, usize)> + 'a {
        let cfg = self.cfg();
        let writer = matches!(super::rpc::role(cfg, &self.net.id), Ok(Role::Insert));
        (0..cfg.shard_count).map(move |s| {
            let live = |n: NodeId| Self::healthy_slot(d, health, n, s).is_some();
            if writer {
                let n = d.route.ranges(s).map(|r| r.votes(live)).min().unwrap_or(0);
                (s, n, cfg.write_mode.acks())
            } else {
                let r = d.route.ring.range(s);
                let n = r.owners.iter().filter(|&&id| live(id)).count();
                (s, n, r.reads(cfg.write_mode))
            }
        })
    }
    pub(super) async fn inspect_nodes(
        &self,
        nodes: impl Iterator<Item = NodeId>,
        until: Instant,
    ) -> Loads {
        let futs = nodes.map(|id| async move {
            match self.net.call(id, &Call::Status, until).await {
                Ok(Reply::Status(s)) if s.node == id && !s.clock_skewed => Some((id, *s)),
                Err(e) => {
                    tracing::debug!(node = id, %e, "replica health probe failed");
                    None
                }
                _ => None,
            }
        });
        join_all(futs).await.into_iter().flatten().collect()
    }
    pub async fn observe(&self, until: Instant) -> Loads {
        let (started, obs) = (Instant::now(), Authority::start());
        let ids = self.cfg().storage.iter().map(|n| n.number());
        let values = self.inspect_nodes(ids, until).await;
        if values.len() > self.cfg().storage.len() / 2 {
            self.net.witness(obs);
        }
        (*self.health.write(), *self.last.write()) = (values.clone(), Some(started));
        values
    }
    pub(super) async fn refresh(&self) {
        let (req, _poll) = (Instant::now(), self.refreshing.lock().await);
        if self.last.read().is_none_or(|s| s < req) {
            let dl = self
                .deadline()
                .min(Instant::now() + Duration::from_millis(1200));
            self.observe(dl).await;
        }
    }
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

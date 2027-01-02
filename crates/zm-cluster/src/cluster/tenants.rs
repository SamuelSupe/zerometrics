//! Gateway tenant hub, per-gateway quota shares, and peer query-report management RPCs.
use super::config::{Deployment, QuotaStrategy};
use super::rpc::{Handler, Role};
use super::wire::{Call, Reply};
use super::{Client, Gateway, Network, hash_id, manifest::Catalog};
use crate::config::Config;
use crate::query::RangeCache;
use crate::storage::{Stats, now_ms};
use crate::tenant::auth::{Action, Denied, Grant, Principal, TenantContext};
use crate::tenant::quota::{Charge, Ledger, Report};
use crate::tenant::{Platform, Quotas, Record, TenantId, directory::Deletion};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

pub trait LocalQueries: Send + Sync {
    fn local_queries(&self, grant: Grant, cancel: Option<&str>) -> serde_json::Value;
}

#[derive(Default)]
pub(super) struct Budgets(Mutex<BTreeMap<TenantId, Ledger>>);

fn allot(total: u64, index: u32, count: u32, mode: QuotaStrategy, burst: u64) -> u64 {
    let base = crate::tenant::share(total, index, count);
    match mode {
        QuotaStrategy::StrictStatic => base,
        QuotaStrategy::ElasticLocal => {
            base.saturating_add(base.saturating_mul(burst).div_ceil(100))
        }
    }
}

fn local_quotas(cfg: &Deployment, who: &str, mut q: Quotas) -> Result<Quotas> {
    let ins = who.starts_with("insert-");
    let pfx = if ins { "insert-" } else { "select-" };
    let ids = cfg.transport.clients.iter().filter(|s| s.starts_with(pfx));
    let count = ids.clone().count() as u32;
    let idx = ids
        .into_iter()
        .position(|s| s == who)
        .context("gateway has no budget")? as u32;
    let shares: [&mut Option<u64>; 3] = if ins {
        [
            &mut q.samples_per_second,
            &mut q.decoded_bytes_per_second,
            &mut q.queued_bytes,
        ]
    } else {
        [
            &mut q.concurrent_queries,
            &mut q.queued_queries,
            &mut q.cold_read_mib_per_second,
        ]
    };
    for lim in shares {
        *lim = lim.map(|v| allot(v, idx, count, cfg.quota_strategy, cfg.burst_percent));
    }
    Ok(q)
}

impl Client {
    pub(super) fn charge(&self, g: Grant, op: Charge) -> Result<bool> {
        let (d, at) = (self.current()?, super::wall_ms());
        let rec = d.available(g.tenant).context("tenant unavailable")?;
        let ok = g.ingress == hash_id(&self.net.id)
            && g.permits(rec, g.action)
            && (g.fresh(at) || matches!(op, Charge::Release { .. }));
        ensure!(ok, "stale quota grant");
        let lims = local_quotas(self.cfg(), &self.net.id, rec.tenant.quotas.clone())?;
        let mut map = self.budgets.0.lock();
        Ok(map.entry(g.tenant).or_default().charge(&lims, at, op))
    }
    pub(super) fn report(&self, tenant: TenantId) -> Report {
        self.budgets
            .0
            .lock()
            .entry(tenant)
            .or_default()
            .report(super::wall_ms())
    }
}

struct Operations(Weak<Hub>, Weak<dyn LocalQueries>);
#[tonic::async_trait]
impl Handler for Operations {
    async fn dispatch(
        &self,
        peer: &str,
        from: Role,
        call: Call,
        _: Instant,
        _: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        let h = self.0.upgrade().context("gateway down")?;
        let a = self.1.upgrade().context("service down")?;
        let Call::QueryReport { grant: g, cancel } = call else {
            anyhow::bail!("unsupported gateway request")
        };
        ensure!(from == Role::Select, "unsupported gateway request");
        let cat = h.catalog()?;
        let ok = g.ingress == hash_id(peer)
            && g.fresh(now_ms())
            && cat
                .available(g.tenant)
                .is_some_and(|r| g.permits(r, Action::Operate));
        ensure!(ok, "invalid operator grant");
        let bytes = serde_json::to_vec(&a.local_queries(g, cancel.as_deref()))?;
        ensure!(bytes.len() <= 4 << 20, "diagnostics too large");
        Ok(Reply::Data(bytes))
    }
}

pub struct Hub {
    pub config: Config,
    client: RwLock<Arc<Client>>,
    initial: Arc<Deployment>,
    name: String,
    runtime: tokio::runtime::Handle,
    ingest: Arc<Semaphore>,
    range_caches: Mutex<BTreeMap<TenantId, Arc<RangeCache>>>,
    fallback_reshard: Arc<super::autoscale::ReshardTracker>,
    fallback_peers: Arc<super::discovery::PeerRegistry>,
}
impl Hub {
    pub(super) fn new(net: Arc<Network>, batch: bool) -> Arc<Self> {
        let client = Client::new(net);
        client.follow();
        let mut config = client.cfg().engine();
        config.batch_queries = batch;
        let ingest = Arc::new(Semaphore::new(config.max_ingest_mib << 20));
        let fallback_reshard = Arc::new(super::autoscale::ReshardTracker::from_deployment(
            client.cfg(),
        ));
        let fallback_peers = Arc::new(super::discovery::PeerRegistry::from_deployment(
            client.cfg(),
        ));
        Arc::new(Self {
            runtime: tokio::runtime::Handle::current(),
            ingest,
            initial: client.net.cfg.clone(),
            name: client.net.id.clone(),
            client: RwLock::new(client),
            config,
            range_caches: Default::default(),
            fallback_reshard,
            fallback_peers,
        })
    }
    pub(super) fn fallback_reshard(&self) -> &Arc<super::autoscale::ReshardTracker> {
        &self.fallback_reshard
    }
    pub(super) fn fallback_peers(&self) -> &Arc<super::discovery::PeerRegistry> {
        &self.fallback_peers
    }
    fn client(&self) -> Arc<Client> {
        self.client.read().clone()
    }
    pub(super) async fn prepare(&self, cfg: Arc<Deployment>) -> Result<Arc<Client>> {
        let old = self.client();
        let net = Network::with_metrics(cfg, self.name.clone(), old.net.metrics.clone())?;
        let state = old
            .net
            .publication
            .get()
            .context("missing publication guard")?;
        net.publication
            .set(state.clone())
            .ok()
            .context("duplicate publication guard")?;
        let client = Client::with_budget(net, old.budgets.clone());
        client.refresh().await;
        ensure!(client.witnessed(), "cannot verify successor config");
        Ok(client)
    }
    pub(super) fn switch(&self, next: Arc<Client>) -> Weak<Client> {
        let mut caches = self.range_caches.lock();
        if next.cfg().resources.query_result_cache {
            let active: BTreeSet<_> = next.cfg().platform.tenants.iter().map(|t| t.id).collect();
            caches.retain(|id, _| active.contains(id));
        } else {
            caches.clear();
        }
        drop(caches);
        next.follow();
        Arc::downgrade(&std::mem::replace(&mut *self.client.write(), next))
    }
    pub(super) fn witnessed(&self) -> bool {
        self.client().witnessed()
    }
    pub fn ready(&self) -> bool {
        self.client().ready()
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn platform(&self) -> &Platform {
        &self.initial.platform
    }
    pub fn base(&self) -> &Config {
        &self.config
    }
    pub fn deployment(&self) -> Arc<Deployment> {
        self.client().net.cfg.clone()
    }
    fn catalog(&self) -> Result<Arc<Catalog>, Denied> {
        self.client().current().map_err(|_| Denied::Unavailable)
    }
    pub async fn drain_writes(&self) {
        let c = self.client();
        if c.cfg().write_mode.asynchronous() {
            c.buffered.drain().await;
        }
    }
    pub async fn record(&self, id: TenantId) -> Result<Option<Record>, Denied> {
        Ok(self.catalog()?.available(id).cloned())
    }
    pub async fn resolve(&self, p: Principal) -> Result<TenantContext, Denied> {
        let (d, client) = (self.catalog()?, self.client());
        let rec = d.available(p.id).cloned().ok_or(Denied::Forbidden)?;
        let cfg = client.cfg();
        let revoked = cfg.revoked_subjects.contains(&p.subject)
            || cfg
                .access
                .get(&p.id)
                .is_none_or(|a| a.revoked_subjects.contains(&p.subject));
        if revoked {
            return Err(Denied::Forbidden);
        }
        let mut ctx = p.bind(&self.config.cluster_id, rec)?;
        ctx.grant.ingress = hash_id(&client.net.id);
        Ok(ctx)
    }
    pub fn bind(&self, context: TenantContext, stats: Arc<Stats>) -> Arc<Gateway> {
        let (client, mut base) = (self.client(), self.config.clone());
        base.query_result_cache = client.cfg().resources.query_result_cache;
        let mut config = context.record.engine(&base, 0, 1);
        config.cluster_ha = context.record.tenant.ha.clone();
        if config.cluster_ha.is_some() {
            config.batch_queries = false;
        }
        let range_cache = config.query_result_cache.then(|| {
            let mut m = self.range_caches.lock();
            let mk = || Arc::new(RangeCache::new(config.query_memory_mib));
            m.entry(context.grant.tenant).or_insert_with(mk).clone()
        });
        let (runtime, ingest) = (self.runtime.clone(), self.ingest.clone());
        Arc::new(Gateway {
            config,
            context,
            stats,
            client,
            runtime,
            ingest,
            range_cache,
        })
    }
    pub async fn current(&self, c: &TenantContext) -> Result<(), Denied> {
        let cat = self.catalog()?;
        let ok = c.cluster.as_ref() == self.config.cluster_id
            && c.grant.fresh(now_ms())
            && cat
                .available(c.grant.tenant)
                .is_some_and(|r| c.grant.permits(r, c.grant.action));
        if ok { Ok(()) } else { Err(Denied::Forbidden) }
    }
    pub async fn charge(&self, c: &TenantContext, op: Charge) -> Result<(), Denied> {
        match self.client().charge(c.grant, op) {
            Ok(true) => Ok(()),
            Ok(false) => Err(Denied::Quota),
            Err(_) => Err(Denied::Unavailable),
        }
    }
    pub async fn usage(&self, p: &Principal, r: &Record) -> Result<Report, Denied> {
        if self.catalog()?.available(p.id) != Some(r) || p.epoch != r.auth_epoch {
            return Err(Denied::Forbidden);
        }
        Ok(self.client().report(p.id))
    }
    pub async fn deletion(&self, p: &Principal, r: &Record) -> Result<Deletion, Denied> {
        let mut res = Deletion::begin(r, now_ms());
        if r.purge_started_at.is_none() {
            return Ok(res);
        }
        let (d, c) = (self.catalog()?, self.client());
        let grant = Grant {
            ingress: hash_id(&c.net.id),
            actor: super::wire::sha256(p.subject.as_bytes()),
            delegate: None,
            tenant: r.id(),
            auth_epoch: p.epoch,
            policy_version: r.policy_version,
            dictionary: r.dictionary,
            request: p.request,
            until: p.until,
            action: p.action,
        };
        let call = Call::Deletion {
            grant,
            shards: (0..c.cfg().shard_count).collect(),
        };
        let end = c.deadline();
        for &node in d.volumes.keys() {
            match c.net.call(node, &call, end).await {
                Ok(Reply::Blockers(b)) => res.blockers.extend(b),
                _ => {
                    res.blockers.insert("unconfirmed_replica".into());
                }
            }
        }
        Ok(res)
    }
    pub async fn serve_management(self: Arc<Self>, access: Weak<dyn LocalQueries>) -> Result<()> {
        let net = self.client().net.clone();
        if !net.cfg.transport.management.contains_key(self.name()) {
            return std::future::pending().await;
        }
        let ops = Arc::new(Operations(Arc::downgrade(&self), access));
        net.serve(ops, std::future::pending()).await
    }
    pub async fn query_reports(
        &self,
        grant: Grant,
        cancel: Option<&str>,
    ) -> Result<Vec<(String, Option<serde_json::Value>)>, Denied> {
        let (tgt, c) = (
            cancel.and_then(|id| id.rsplit_once('.').map(|v| v.0)),
            self.client(),
        );
        let peers = c.cfg().transport.clients.iter().filter(|n| {
            n.starts_with("select-")
                && n.as_str() != self.name()
                && tgt.is_none_or(|t| t == n.as_str())
        });
        let call = &Call::QueryReport {
            grant,
            cancel: cancel.map(str::to_owned),
        };
        let (end, c) = (c.deadline(), &c);
        let futs = peers.map(|name| async move {
            let body = match c.net.call(hash_id(name), call, end).await {
                Ok(Reply::Data(b)) => serde_json::from_slice(&b).ok(),
                _ => None,
            };
            (name.clone(), body)
        });
        Ok(futures_util::future::join_all(futs).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_shares_do_not_create_extra_credits_when_budget_is_small() {
        for budget in [1, 3, 10, 1_000_000, u64::MAX] {
            let total: u128 = (0..7)
                .map(|i| u128::from(allot(budget, i, 7, QuotaStrategy::StrictStatic, 50)))
                .sum();
            assert_eq!(total, u128::from(budget));
        }
        assert_eq!(allot(100, 1, 4, QuotaStrategy::ElasticLocal, 20), 30);
    }
}

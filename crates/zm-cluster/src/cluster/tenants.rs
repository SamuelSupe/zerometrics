mod queries;
use super::{
    Client, Gateway, Network,
    manifest::Catalog,
    wire::{Call, Reply},
};
use crate::{
    storage::{Stats, now_ms},
    tenant::{
        TenantId,
        auth::{Denied, Principal, TenantContext},
        quota::Charge,
    },
};
use anyhow::Result;
pub use queries::LocalQueries;
use std::sync::Arc;
use tokio::sync::Semaphore;

pub struct Hub {
    pub config: crate::config::Config,
    client: parking_lot::RwLock<Arc<Client>>,
    initial: Arc<super::Deployment>,
    name: String,
    runtime: tokio::runtime::Handle,
    ingest: Arc<Semaphore>,
    range_caches:
        parking_lot::Mutex<std::collections::BTreeMap<TenantId, Arc<crate::query::RangeCache>>>,
}
impl Hub {
    pub(super) fn new(net: Arc<Network>, batch: bool) -> Arc<Self> {
        let client = Client::new(net);
        client.follow();
        let mut config = client.cfg().engine();
        config.batch_queries = batch;
        Arc::new(Self {
            runtime: tokio::runtime::Handle::current(),
            ingest: Arc::new(Semaphore::new(config.max_ingest_mib << 20)),
            initial: client.net.cfg.clone(),
            name: client.net.id.clone(),
            client: parking_lot::RwLock::new(client),
            config,
            range_caches: Default::default(),
        })
    }
    fn client(&self) -> Arc<Client> {
        self.client.read().clone()
    }
    pub(super) async fn prepare(&self, cfg: Arc<super::Deployment>) -> Result<Arc<Client>> {
        let old = self.client();
        let net = Network::with_metrics(cfg, self.name.clone(), old.net.metrics.clone())?;
        let state = old
            .net
            .publication
            .get()
            .ok_or_else(|| anyhow::anyhow!("missing local publication guard"))?;
        net.publication
            .set(state.clone())
            .map_err(|_| anyhow::anyhow!("duplicate publication guard on fresh client"))?;
        let client = Client::with_budget(net, old.budgets.clone());
        client.refresh().await;
        anyhow::ensure!(client.witnessed(), "cannot verify successor configuration");
        Ok(client)
    }
    pub(super) fn switch(&self, next: Arc<Client>) -> std::sync::Weak<Client> {
        next.follow();
        let old = std::mem::replace(&mut *self.client.write(), next);
        Arc::downgrade(&old)
    }
    pub(super) fn witnessed(&self) -> bool {
        self.client().witnessed()
    }
    pub fn ready(&self) -> bool {
        self.client().ready()
    }
    pub async fn drain_writes(&self) {
        if self.client().cfg().write_mode.asynchronous() {
            self.client().buffered.drain().await;
        }
    }
    pub fn platform(&self) -> &crate::tenant::Platform {
        &self.initial.platform
    }
    pub fn base(&self) -> &crate::config::Config {
        &self.config
    }
    fn catalog(&self) -> Result<Arc<Catalog>, Denied> {
        self.client().current().map_err(|_| Denied::Unavailable)
    }
    pub fn deployment(&self) -> Arc<super::Deployment> {
        self.client().net.cfg.clone()
    }
    pub async fn record(&self, id: TenantId) -> Result<Option<crate::tenant::Record>, Denied> {
        Ok(self.catalog()?.available(id).cloned())
    }
    pub async fn resolve(&self, p: Principal) -> Result<TenantContext, Denied> {
        let d = self.catalog()?;
        let record = d.available(p.id).cloned().ok_or(Denied::Forbidden)?;
        if self.client().cfg().revoked_subjects.contains(&p.subject)
            || self
                .client()
                .cfg()
                .access
                .get(&p.id)
                .is_none_or(|a| a.revoked_subjects.contains(&p.subject))
        {
            return Err(Denied::Forbidden);
        }
        let mut c = p.bind(&self.config.cluster_id, record)?;
        c.grant.ingress = xxhash_rust::xxh3::xxh3_64(self.client().net.id.as_bytes());
        Ok(c)
    }
    pub fn bind(&self, context: TenantContext, stats: Arc<Stats>) -> Arc<Gateway> {
        let mut config = context.record.engine(&self.config, 0, 1);
        config.cluster_ha = context.record.tenant.ha.clone();
        if config.cluster_ha.is_some() {
            config.batch_queries = false;
        }
        let range_cache = self
            .range_caches
            .lock()
            .entry(context.grant.tenant)
            .or_insert_with(|| Arc::new(crate::query::RangeCache::new(config.query_memory_mib)))
            .clone();
        Arc::new(Gateway {
            config,
            context,
            stats,
            client: self.client(),
            runtime: self.runtime.clone(),
            ingest: self.ingest.clone(),
            range_cache,
        })
    }
    pub async fn current(&self, c: &TenantContext) -> Result<(), Denied> {
        if c.cluster.as_ref() != self.config.cluster_id
            || !c.grant.fresh(now_ms())
            || !self
                .catalog()?
                .available(c.grant.tenant)
                .is_some_and(|r| c.grant.permits(r, c.grant.action))
        {
            return Err(Denied::Forbidden);
        }
        Ok(())
    }
    pub async fn charge(&self, c: &TenantContext, op: Charge) -> Result<(), Denied> {
        match self.client().charge(c.grant, op) {
            Ok(true) => Ok(()),
            Ok(false) => Err(Denied::Quota),
            Err(_) => Err(Denied::Unavailable),
        }
    }
    pub async fn usage(
        &self,
        p: &Principal,
        r: &crate::tenant::Record,
    ) -> Result<crate::tenant::quota::Report, Denied> {
        let record = self.catalog()?;
        if record.available(p.id) != Some(r) || p.epoch != r.auth_epoch {
            return Err(Denied::Forbidden);
        }
        Ok(self.client().report(p.id))
    }
    fn admin_grant(&self, p: &Principal, r: &crate::tenant::Record) -> crate::tenant::auth::Grant {
        crate::tenant::auth::Grant {
            ingress: xxhash_rust::xxh3::xxh3_64(self.client().net.id.as_bytes()),
            actor: super::wire::sha256(p.subject.as_bytes()),
            delegate: None,
            tenant: r.id(),
            auth_epoch: p.epoch,
            policy_version: r.policy_version,
            dictionary: r.dictionary,
            request: p.request,
            until: p.until,
            action: p.action,
        }
    }
    pub async fn deletion(
        &self,
        p: &Principal,
        r: &crate::tenant::Record,
    ) -> Result<crate::tenant::directory::Deletion, Denied> {
        let mut result = crate::tenant::directory::Deletion::begin(r, now_ms());
        if r.purge_started_at.is_none() {
            return Ok(result);
        }
        let d = self.catalog()?;
        let grant = self.admin_grant(p, r);
        let end = self.client().deadline();
        for &node in d.volumes.keys() {
            let call = Call::Deletion {
                grant,
                shards: (0..self.client().cfg().shard_count).collect(),
            };
            if let Ok(Reply::Blockers(blockers)) = self.client().net.call(node, &call, end).await {
                result.blockers.extend(blockers);
            } else {
                result.blockers.insert("unconfirmed_replica".into());
            }
        }
        Ok(result)
    }
}

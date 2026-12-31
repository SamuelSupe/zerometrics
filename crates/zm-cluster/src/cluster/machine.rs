//! A virtual slot owns tenant-local dictionaries, snapshots and retry keys.
//! Only the local volume worker can mutate it.
use super::{
    Orders,
    config::{Deployment, Shard},
    routing,
    wire::{Command, Digest, Id, Order, Reply, Ticket, Write},
};
use crate::{
    model::Batch,
    storage::{
        Outcome, Snapshot,
        replica::{Replica, Shared},
    },
    tenant::{
        Record, TenantId,
        auth::{Action, Grant},
    },
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tempfile::TempDir;

const DEDUP: usize = 4096;
#[derive(Serialize, Deserialize)]
pub struct Partition {
    pub record: Record,
    pub metadata_version: u64,
    pub(super) pending_metadata: Option<Arc<super::wire::Meta>>,
    pub sealed_before: i64,
    pub cleared_at: u64,
    pub maintenance_at: i64,
    pub blocked: bool,
    dedup: BTreeMap<(u64, Id, u32), (Digest, Outcome)>,
    fifo: VecDeque<(u64, Id, u32)>,
}
impl Partition {
    pub(super) fn new(record: Record) -> Self {
        Self {
            record,
            metadata_version: 0,
            pending_metadata: None,
            sealed_before: i64::MIN,
            cleared_at: 0,
            maintenance_at: 0,
            blocked: false,
            dedup: Default::default(),
            fifo: Default::default(),
        }
    }
    fn duplicate(&self, w: &Write) -> Option<Reply> {
        self.dedup
            .get(&(w.grant.ingress, w.chunk.id, w.chunk.sequence))
            .map(|(hash, result)| {
                if hash == &w.chunk.digest {
                    Reply::Written(result.clone())
                } else {
                    Reply::Error("request id reused with a different body".into())
                }
            })
    }
    pub fn needs_maintenance(&self) -> bool {
        let p = &self.record.tenant.policy;
        self.record.tenant.state.maintenance()
            && (!p.tiers.is_empty() || !p.raw_retention.is_zero())
    }
}
#[derive(Serialize, Deserialize)]
pub struct State {
    pub tenants: BTreeMap<TenantId, Partition>,
}
impl State {
    pub fn new(cfg: &Deployment) -> Result<Self> {
        let tenants = cfg
            .records()?
            .into_iter()
            .map(|(id, record)| (id, Partition::new(record)))
            .collect();
        Ok(Self { tenants })
    }
    pub fn accepts(&self, w: &Write) -> bool {
        w.grant.tenant == w.chunk.tenant
            && w.grant.dictionary == w.chunk.dictionary
            && w.grant.request == w.chunk.id.bytes()
            && self.tenants.get(&w.chunk.tenant).is_some_and(|p| {
                p.record.policy_version == w.policy && w.grant.permits(&p.record, Action::Write)
            })
    }
}
pub struct Live {
    pub db: Replica,
    pub orders: Arc<RwLock<Orders>>,
    valid: Arc<AtomicBool>,
}
pub struct Machine {
    pub shard: Shard,
    pub cfg: Arc<Deployment>,
    pub state: State,
    shared: Shared,
    pub live: BTreeMap<TenantId, Live>,
    work_root: std::path::PathBuf,
    pub work: Option<Arc<TempDir>>,
    pub head_estimate: usize,
    decoded: Batch,
    last_state_bytes: usize,
}
pub struct Lease {
    pub ticket: Ticket,
    pub snapshot: Snapshot,
    pub orders: Arc<RwLock<Orders>>,
    valid: Arc<AtomicBool>,
    closed: AtomicBool,
    _files: Arc<TempDir>,
}
impl Lease {
    #[cfg(test)]
    pub(crate) fn for_test(
        ticket: Ticket,
        snapshot: Snapshot,
        orders: Arc<RwLock<Orders>>,
        files: Arc<TempDir>,
    ) -> Self {
        Self {
            ticket,
            snapshot,
            orders,
            valid: Arc::new(AtomicBool::new(true)),
            closed: AtomicBool::new(false),
            _files: files,
        }
    }
    pub fn close(&self) {
        // Only this snapshot is cancelled. The tenant-wide epoch remains valid.
        self.closed.store(true, Ordering::Release);
    }
    pub fn valid(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self.valid.load(Ordering::Acquire)
            && self.ticket.grant.fresh(super::wall_ms())
    }
}
pub fn tenant_path(root: &std::path::Path, id: TenantId) -> std::path::PathBuf {
    root.join("tenants").join(id.to_string())
}
impl Machine {
    pub fn open(
        shard: Shard,
        cfg: Arc<Deployment>,
        shared: &Shared,
        work_root: std::path::PathBuf,
        work: Option<TempDir>,
        state: State,
        orders: BTreeMap<TenantId, Orders>,
    ) -> Result<Self> {
        ensure!(
            state.tenants.iter().all(|(id, p)| *id == p.record.id()),
            "snapshot type or tenant mismatch"
        );
        let mut m = Self {
            cfg,
            shard,
            state,
            shared: shared.clone(),
            live: BTreeMap::new(),
            work_root,
            work: work.map(Arc::new),
            head_estimate: 0,
            decoded: Batch::default(),
            last_state_bytes: 0,
        };
        for (id, rows) in orders {
            m.open_one(id, rows)?;
        }
        Ok(m)
    }
    pub fn ensure_work(&mut self) -> Result<&Arc<TempDir>> {
        if self.work.is_none() {
            self.work = Some(Arc::new(TempDir::new_in(&self.work_root)?));
        }
        self.work.as_ref().context("missing slot work directory")
    }
    pub(super) fn encode_state(&mut self) -> Result<Vec<u8>> {
        // Serialize the bounded retry table once, while the cut is pinned.
        let mut bytes = Vec::with_capacity(self.last_state_bytes.min(8 << 20));
        super::wire::encode_into(&mut bytes, &self.state)?;
        self.last_state_bytes = bytes.len();
        Ok(bytes)
    }
    pub fn admit(&self, w: &Write) -> Result<(), crate::storage::WriteError> {
        let size = w.chunk.logical as u64;
        let id = w.chunk.tenant;
        let check_path = self
            .work
            .as_ref()
            .map_or(self.work_root.as_path(), |d| d.path());
        self.shared.1.space.check(
            check_path,
            self.cfg.platform.node_resources.minimum_free_mib,
            size,
        )?;
        if let Some(work) = &self.work
            && let Some(n) = self
                .state
                .tenants
                .get(&id)
                .and_then(|p| p.record.tenant.quotas.local_bytes)
        {
            let limit = crate::tenant::share(n, self.shard, self.cfg.shard_count);
            let head = self.live.get(&id).map_or(0, |l| l.db.head_bytes() as u64);
            crate::storage::space::tenant_space(
                &tenant_path(work.path(), id),
                Some(limit),
                head.saturating_add(size),
            )?;
        }
        Ok(())
    }
    pub fn engine(&self, id: TenantId) -> Result<crate::config::Config> {
        let p = self.state.tenants.get(&id).context("unknown tenant")?;
        ensure!(
            p.record.tenant.state != crate::tenant::State::Purged,
            "tenant purged"
        );
        let mut cfg = p
            .record
            .engine(&self.cfg.engine(), self.shard, self.cfg.shard_count);
        // The dictionary writer rotates the per-second new-series share
        // across slots. Pass the original rate so it is split exactly once.
        cfg.cluster_ha = p.record.tenant.ha.clone();
        self.shared.1.attach(&mut cfg, &p.record)?;
        Ok(cfg)
    }
    pub(super) fn open_one(&mut self, id: TenantId, rows: Orders) -> Result<()> {
        let work_path = self.ensure_work()?.path().to_path_buf();
        let dir = tenant_path(&work_path, id);
        let mut db = Replica::open(self.engine(id)?, &self.shared, &dir, self.cfg.indexed_log)?;
        if let Some(metadata) = self
            .state
            .tenants
            .get_mut(&id)
            .context("unknown tenant")?
            .pending_metadata
            .take()
        {
            let mut b = Batch::default();
            b.metadata.extend(metadata.as_ref().clone());
            db.commit(b, 0)?;
        }
        ensure!(db.series() == rows.len(), "incomplete dictionary order");
        self.live.insert(
            id,
            Live {
                db,
                orders: Arc::new(RwLock::new(rows)),
                valid: Arc::new(AtomicBool::new(true)),
            },
        );
        Ok(())
    }
    fn load(&mut self, id: TenantId) -> Result<()> {
        if !self.live.contains_key(&id) {
            self.open_one(id, Orders::default())?;
        }
        Ok(())
    }
    pub fn lease(
        &mut self,
        epoch: u64,
        applied: u64,
        now: i64,
        id: Id,
        grant: Grant,
    ) -> Result<Option<Lease>> {
        let tenant = grant.tenant;
        ensure!(
            grant.fresh(super::wall_ms())
                && self.state.tenants.get(&tenant).is_some_and(|p| matches!(
                    grant.action,
                    Action::Read | Action::Archive | Action::Operate
                ) && grant
                    .permits(&p.record, grant.action)),
            "invalid tenant read grant"
        );
        // A never-opened partition has no dictionary, files or samples.
        // The authenticated empty answer is itself an immutable cut. A
        // later first write must not turn it into a nonempty selector.
        if grant.action == Action::Read && !self.live.contains_key(&tenant) {
            return Ok(None);
        }
        self.load(tenant)?;
        let v = &self.live[&tenant];
        let (snapshot, orders, valid) = (v.db.snapshot(now), v.orders.clone(), v.valid.clone());
        let _ = snapshot.cold.orders.set(orders.clone());
        Ok(Some(Lease {
            ticket: Ticket {
                grant,
                shard: self.shard,
                epoch,
                policy: self.state.tenants[&tenant].record.policy_version,
                applied,
                id,
            },
            snapshot,
            orders,
            valid,
            closed: AtomicBool::new(false),
            _files: self
                .work
                .as_ref()
                .context("live tenant missing work directory")?
                .clone(),
        }))
    }

    fn barrier(&mut self, next: Record) -> Result<Reply> {
        let id = next.id();
        if let Some(p) = self.state.tenants.get_mut(&id) {
            if p.record == next {
                return Ok(Reply::Done);
            }
            if p.record.auth_epoch + 1 != next.auth_epoch
                || p.record.tenant.state == crate::tenant::State::Purged
            {
                return Ok(Reply::Error("stale tenant barrier".into()));
            }
            let reopen = p.record.tenant.storage_binding.is_some()
                || p.record.policy_version != next.policy_version
                || p.record.quota_version != next.quota_version
                || p.record.tenant.retention_hold != next.tenant.retention_hold;
            p.record = next;
            if let Some(l) = self.live.get_mut(&id) {
                l.valid.store(false, Ordering::Release);
                l.db.revoke_archive();
                if (!p.record.tenant.state.readable() || reopen) && self.shared.clear(id).is_err() {
                    tracing::warn!(tenant=%id,"cache cleanup pending");
                }
                l.valid = Arc::new(AtomicBool::new(true));
            }
            if reopen && let Some(mut live) = self.live.remove(&id) {
                live.db.freeze().seal(0)?;
                let orders = live.orders.read().clone();
                drop(live);
                self.open_one(id, orders)?;
            }
        } else if next.auth_epoch == 1 {
            self.state.tenants.insert(id, Partition::new(next));
        } else {
            return Ok(Reply::Error("missing initial tenant record".into()));
        }
        self.head_estimate = self.live.values().map(|v| v.db.head_bytes()).sum();
        Ok(Reply::Done)
    }

    fn write(&mut self, w: Write, at: i64, indexed: bool) -> Result<Reply> {
        ensure!(w.chunk.shard == self.shard, "misrouted committed command");
        if !self.state.accepts(&w) {
            return Ok(Reply::Error(
                "write crossed a tenant or configuration barrier".into(),
            ));
        }
        let id = w.chunk.tenant;
        if let Some(prior) = self.state.tenants[&id].duplicate(&w) {
            return Ok(prior);
        }
        self.load(id)?;
        let p = self.state.tenants.get_mut(&id).context("unknown tenant")?;
        let live = self.live.get_mut(&id).context("missing live tenant")?;
        let db = &mut live.db;
        let protected = p
            .sealed_before
            .saturating_add(p.record.tenant.policy.backfill_window.as_millis() as i64);
        let previous = db.head_bytes();
        let received = at.max(protected);
        let ((out, created), positions) = if indexed {
            ensure!(
                self.cfg.indexed_log,
                "indexed log not enabled for this layout"
            );
            super::indexed::decode(&w.chunk, db.series(), &mut self.decoded)?;
            let result = db.commit(&mut self.decoded, received)?;
            // One scratch batch per shard, shared by all its tenants. Do not
            // retain exceptional scatter or replay batches indefinitely.
            if self.decoded.points.capacity() > *crate::storage::packed::LENGTHS.end() {
                self.decoded = Batch::default();
            }
            (result, vec![])
        } else {
            let (batch, positions) =
                routing::decode_for(&w.chunk, self.cfg.shard_count, p.record.tenant.ha.as_ref())?;
            (db.commit(batch, received)?, positions)
        };
        if out.inserted > 0 {
            self.head_estimate = self.head_estimate.saturating_sub(previous) + db.head_bytes();
        }
        if !created.is_empty() {
            let mut orders = live.orders.write();
            for i in created {
                orders.push(Order {
                    received: w.received,
                    id: w.chunk.id,
                    ordinal: positions[i],
                });
            }
            ensure!(orders.len() == db.series(), "dictionary order diverged");
        }
        let key = (w.grant.ingress, w.chunk.id, w.chunk.sequence);
        if p.fifo.len() >= DEDUP
            && let Some(old) = p.fifo.pop_front()
        {
            p.dedup.remove(&old);
        }
        p.fifo.push_back(key);
        p.dedup.insert(key, (w.chunk.digest, out.clone()));
        Ok(Reply::Written(out))
    }
    pub fn apply(&mut self, cmd: Command) -> Result<Reply> {
        match cmd {
            Command::ClearTenant {
                tenant,
                epoch,
                through,
            } => {
                let Some(p) = self.state.tenants.get_mut(&tenant) else {
                    return Ok(Reply::Error("unknown purge tenant".into()));
                };
                if p.record.auth_epoch != epoch || p.record.purge_started_at.is_none() {
                    return Ok(Reply::Error("purge barrier changed".into()));
                }
                p.record.finish_purge(epoch)?;
                p.cleared_at = through;
                p.pending_metadata = None;
                p.metadata_version = 0;
                p.dedup.clear();
                p.fifo.clear();
                p.sealed_before = i64::MIN;
                p.blocked = false;
                self.live.remove(&tenant);
                if let Some(work) = &self.work {
                    let dir = tenant_path(work.path(), tenant);
                    if dir.try_exists()? {
                        std::fs::remove_dir_all(dir)?;
                    }
                }
                self.shared.clear(tenant)?;
                self.head_estimate = self.live.values().map(|v| v.db.head_bytes()).sum();
            }
            Command::Barrier(next) => return self.barrier(*next),
            Command::Archive(op) => {
                let id = op.tenant;
                if self.state.tenants.get(&id).is_none_or(|p| {
                    p.record.auth_epoch != op.auth_epoch || !p.record.tenant.state.maintenance()
                }) {
                    return Ok(Reply::Error("archive barrier changed".into()));
                }
                self.load(id)?;
                if !self.live[&id].db.archive(&op)? {
                    return Ok(Reply::Error("stale archive source".into()));
                }
            }
            Command::Write { write, at } => return self.write(write, at, false),
            Command::Indexed { write, at } => return self.write(write, at, true),
            Command::Install {
                tenant,
                version,
                metadata,
            } => {
                let p = self
                    .state
                    .tenants
                    .get_mut(&tenant)
                    .context("unknown tenant")?;
                if version <= p.metadata_version {
                    return Ok(Reply::Done);
                }
                if !self.live.contains_key(&tenant) {
                    p.pending_metadata = Some(metadata);
                    p.metadata_version = version;
                    return Ok(Reply::Done);
                }
                let mut batch = Batch::default();
                batch.metadata.extend(metadata.as_ref().clone());
                self.live
                    .get_mut(&tenant)
                    .context("missing live tenant")?
                    .db
                    .commit(batch, 0)?;
                self.state
                    .tenants
                    .get_mut(&tenant)
                    .context("unknown tenant")?
                    .metadata_version = version;
            }
            Command::Maintenance {
                tenant,
                at,
                expiry_limit,
            } => {
                if self
                    .state
                    .tenants
                    .get(&tenant)
                    .is_some_and(|p| p.needs_maintenance())
                {
                    self.load(tenant)?;
                }
                let p = self
                    .state
                    .tenants
                    .get_mut(&tenant)
                    .context("missing maintenance tenant")?;
                if p.needs_maintenance()
                    && at > p.maintenance_at
                    && let Some(live) = self.live.get_mut(&tenant)
                {
                    self.head_estimate = self.head_estimate.saturating_sub(live.db.head_bytes());
                    p.blocked = live.db.maintenance(at, expiry_limit)?;
                    self.head_estimate += live.db.head_bytes();
                    p.maintenance_at = at;
                }
            }
        }
        Ok(Reply::Done)
    }
    // Immutable read tickets own the old work directory until close. A
    // replacement only fences background writers. Tenant barriers explicitly
    // close outstanding tickets across all generations in the volume.
    pub fn retire(&mut self) {
        for v in self.live.values() {
            v.db.retire_readers();
        }
    }
}

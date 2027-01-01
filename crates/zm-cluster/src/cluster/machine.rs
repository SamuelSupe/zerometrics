//! A virtual slot owns tenant-local dictionaries, snapshots and retry keys.
use super::config::{Deployment, Shard};
use super::{Orders, routing, wire::*};
use crate::model::Batch;
use crate::storage::replica::{Replica, Shared};
use crate::storage::{Outcome, Snapshot, WriteError, space::tenant_space};
use crate::tenant::auth::{Action, Grant};
use crate::tenant::{Record, State as TState, TenantId, share};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;

const DEDUP: usize = 4096;
type SharedOrders = Arc<RwLock<Orders>>;
fn commit_meta(db: &mut Replica, meta: &Meta) -> Result<()> {
    let mut b = Batch::default();
    b.metadata.extend(meta.clone());
    db.commit(b, 0)?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub struct Partition {
    pub record: Record,
    pub metadata_version: u64,
    pub(super) pending_metadata: Option<Arc<Meta>>,
    pub sealed_before: i64,
    pub cleared_at: u64,
    pub maintenance_at: i64,
    pub blocked: bool,
    dedup: BTreeMap<(u64, Id, u32), (Digest, Outcome)>,
    fifo: VecDeque<(u64, Id, u32)>,
}
impl Partition {
    pub(super) fn new(record: Record) -> Self {
        let (dedup, fifo) = (BTreeMap::new(), VecDeque::new());
        Self {
            record,
            metadata_version: 0,
            pending_metadata: None,
            sealed_before: i64::MIN,
            cleared_at: 0,
            maintenance_at: 0,
            blocked: false,
            dedup,
            fifo,
        }
    }
    fn duplicate(&self, w: &Write) -> Option<Reply> {
        let key = (w.grant.ingress, w.chunk.id, w.chunk.sequence);
        let (h, r) = self.dedup.get(&key)?;
        Some(if h == &w.chunk.digest {
            Reply::Written(r.clone())
        } else {
            Reply::Error("request id reused".into())
        })
    }
    pub fn needs_maintenance(&self) -> bool {
        let t = &self.record.tenant;
        t.state.maintenance() && (!t.policy.tiers.is_empty() || !t.policy.raw_retention.is_zero())
    }
}

#[derive(Serialize, Deserialize)]
pub struct State {
    pub tenants: BTreeMap<TenantId, Partition>,
}
impl State {
    pub fn new(cfg: &Deployment) -> Result<Self> {
        let mk = |(i, r)| (i, Partition::new(r));
        let tenants = cfg.records()?.into_iter().map(mk).collect();
        Ok(Self { tenants })
    }
    pub fn accepts(&self, w: &Write) -> bool {
        let (g, c) = (&w.grant, &w.chunk);
        let ok = g.tenant == c.tenant && g.dictionary == c.dictionary && g.request == c.id.bytes();
        let Some(p) = self.tenants.get(&c.tenant) else {
            return false;
        };
        ok && p.record.policy_version == w.policy && g.permits(&p.record, Action::Write)
    }
}

pub struct Live {
    pub db: Replica,
    pub orders: SharedOrders,
    valid: Arc<AtomicBool>,
}
pub struct Machine {
    pub shard: Shard,
    pub cfg: Arc<Deployment>,
    pub state: State,
    shared: Shared,
    pub live: BTreeMap<TenantId, Live>,
    work_root: PathBuf,
    pub work: Option<Arc<TempDir>>,
    pub head_estimate: usize,
    decoded: Batch,
    last_state_bytes: usize,
}
pub struct Lease {
    pub ticket: Ticket,
    pub snapshot: Snapshot,
    pub orders: SharedOrders,
    valid: Arc<AtomicBool>,
    closed: AtomicBool,
    _files: Arc<TempDir>,
}
impl Lease {
    #[cfg(test)]
    pub(crate) fn for_test(t: Ticket, s: Snapshot, o: SharedOrders, f: Arc<TempDir>) -> Self {
        let (valid, closed) = (Arc::new(true.into()), false.into());
        Self {
            ticket: t,
            snapshot: s,
            orders: o,
            valid,
            closed,
            _files: f,
        }
    }
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
    pub fn valid(&self) -> bool {
        let open = !self.closed.load(Ordering::Acquire) && self.valid.load(Ordering::Acquire);
        open && self.ticket.grant.fresh(super::wall_ms())
    }
}
pub fn tenant_path(root: &Path, id: TenantId) -> PathBuf {
    root.join("tenants").join(id.to_string())
}

impl Machine {
    fn part(&self, id: TenantId) -> Result<&Partition> {
        self.state.tenants.get(&id).context("unknown tenant")
    }
    pub fn open(
        shard: Shard,
        cfg: Arc<Deployment>,
        shared: &Shared,
        work_root: PathBuf,
        work: Option<TempDir>,
        state: State,
        orders: BTreeMap<TenantId, Orders>,
    ) -> Result<Self> {
        let ok = state.tenants.iter().all(|(id, p)| *id == p.record.id());
        ensure!(ok, "snapshot tenant mismatch");
        let (shared, work, live) = (shared.clone(), work.map(Arc::new), BTreeMap::new());
        let (head_estimate, decoded, last_state_bytes) = (0, Batch::default(), 0);
        let mut m = Self {
            cfg,
            shard,
            state,
            shared,
            live,
            work_root,
            work,
            head_estimate,
            decoded,
            last_state_bytes,
        };
        orders
            .into_iter()
            .try_for_each(|(id, r)| m.open_one(id, r))?;
        Ok(m)
    }
    pub fn ensure_work(&mut self) -> Result<&Arc<TempDir>> {
        if self.work.is_none() {
            self.work = Some(Arc::new(TempDir::new_in(&self.work_root)?));
        }
        self.work.as_ref().context("missing slot work dir")
    }
    pub(super) fn encode_state(&mut self) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(self.last_state_bytes.min(8 << 20));
        encode_into(&mut bytes, &self.state)?;
        self.last_state_bytes = bytes.len();
        Ok(bytes)
    }
    pub fn admit(&self, w: &Write) -> Result<(), WriteError> {
        let (size, id) = (w.chunk.logical as u64, w.chunk.tenant);
        let wd = self.work.as_deref();
        let path = wd.map_or(self.work_root.as_path(), TempDir::path);
        let min = self.cfg.platform.node_resources.minimum_free_mib;
        self.shared.1.space.check(path, min, size)?;
        let t = self.state.tenants.get(&id);
        let cap = t.and_then(|p| p.record.tenant.quotas.local_bytes);
        if let (Some(work), Some(n)) = (&self.work, cap) {
            let lim = share(n, self.shard, self.cfg.shard_count);
            let head = self.live.get(&id).map_or(0, |l| l.db.head_bytes() as u64);
            let dir = tenant_path(work.path(), id);
            tenant_space(&dir, Some(lim), head.saturating_add(size))?;
        }
        Ok(())
    }
    pub fn engine(&self, id: TenantId) -> Result<crate::config::Config> {
        let p = self.part(id)?;
        ensure!(p.record.tenant.state != TState::Purged, "tenant purged");
        let base = self.cfg.engine();
        let mut cfg = p.record.engine(&base, self.shard, self.cfg.shard_count);
        cfg.cluster_ha = p.record.tenant.ha.clone();
        self.shared.1.attach(&mut cfg, &p.record)?;
        Ok(cfg)
    }
    pub(super) fn open_one(&mut self, id: TenantId, rows: Orders) -> Result<()> {
        let dir = tenant_path(self.ensure_work()?.path(), id);
        let mut db = Replica::open(self.engine(id)?, &self.shared, &dir, self.cfg.indexed_log)?;
        let p = self.state.tenants.get_mut(&id).context("unknown tenant")?;
        if let Some(meta) = p.pending_metadata.take() {
            commit_meta(&mut db, &meta)?;
        }
        ensure!(db.series() == rows.len(), "incomplete dictionary order");
        let (orders, valid) = (Arc::new(RwLock::new(rows)), Arc::new(true.into()));
        self.live.insert(id, Live { db, orders, valid });
        Ok(())
    }
    fn load(&mut self, id: TenantId) -> Result<()> {
        if !self.live.contains_key(&id) {
            self.open_one(id, Orders::default())?;
        }
        Ok(())
    }
    fn refresh_head(&mut self) {
        self.head_estimate = self.live.values().map(|v| v.db.head_bytes()).sum();
    }
    pub fn lease(&mut self, ep: u64, ap: u64, at: i64, id: Id, g: Grant) -> Result<Option<Lease>> {
        let t = g.tenant;
        let ok_act = matches!(g.action, Action::Read | Action::Archive | Action::Operate);
        let ok_t = self.part(t).is_ok_and(|p| g.permits(&p.record, g.action));
        let ok = g.fresh(super::wall_ms()) && ok_act && ok_t;
        ensure!(ok, "invalid tenant read grant");
        if g.action == Action::Read && !self.live.contains_key(&t) {
            return Ok(None);
        }
        self.load(t)?;
        let v = &self.live[&t];
        let (snapshot, orders, valid) = (v.db.snapshot(at), v.orders.clone(), v.valid.clone());
        let _ = snapshot.cold.orders.set(orders.clone());
        let policy = self.state.tenants[&t].record.policy_version;
        let _files = self.work.as_ref().context("missing work dir")?.clone();
        let ticket = Ticket {
            grant: g,
            shard: self.shard,
            epoch: ep,
            policy,
            applied: ap,
            id,
        };
        let closed = false.into();
        Ok(Some(Lease {
            ticket,
            snapshot,
            orders,
            valid,
            closed,
            _files,
        }))
    }
    fn barrier(&mut self, next: Record) -> Result<Reply> {
        let id = next.id();
        let Some(p) = self.state.tenants.get_mut(&id) else {
            if next.auth_epoch != 1 {
                return Ok(Reply::Error("missing initial tenant record".into()));
            }
            self.state.tenants.insert(id, Partition::new(next));
            self.refresh_head();
            return Ok(Reply::Done);
        };
        if p.record == next {
            return Ok(Reply::Done);
        }
        let stale =
            p.record.auth_epoch + 1 != next.auth_epoch || p.record.tenant.state == TState::Purged;
        if stale {
            return Ok(Reply::Error("stale tenant barrier".into()));
        }
        let reopen = p.record.tenant.storage_binding.is_some()
            || p.record.policy_version != next.policy_version
            || p.record.quota_version != next.quota_version
            || p.record.tenant.retention_hold != next.tenant.retention_hold;
        p.record = next;
        let clear = !p.record.tenant.state.readable() || reopen;
        if let Some(l) = self.live.get_mut(&id) {
            l.valid.store(false, Ordering::Release);
            l.db.revoke_archive();
            if clear && self.shared.clear(id).is_err() {
                tracing::warn!(tenant = %id, "cache cleanup pending");
            }
            l.valid = Arc::new(true.into());
        }
        if let Some(mut live) = reopen.then(|| self.live.remove(&id)).flatten() {
            live.db.freeze().seal(0)?;
            let orders = live.orders.read().clone();
            drop(live);
            self.open_one(id, orders)?;
        }
        self.refresh_head();
        Ok(Reply::Done)
    }
    fn write(&mut self, w: Write, at: i64, indexed: bool) -> Result<Reply> {
        ensure!(w.chunk.shard == self.shard, "misrouted committed command");
        if !self.state.accepts(&w) {
            return Ok(Reply::Error("write crossed barrier".into()));
        }
        let id = w.chunk.tenant;
        if let Some(prior) = self.state.tenants[&id].duplicate(&w) {
            return Ok(prior);
        }
        self.load(id)?;
        let p = self.state.tenants.get_mut(&id).context("unknown tenant")?;
        let live = self.live.get_mut(&id).context("missing live tenant")?;
        let db = &mut live.db;
        let win = p.record.tenant.policy.backfill_window.as_millis() as i64;
        let (prev_head, received) = (db.head_bytes(), at.max(p.sealed_before.saturating_add(win)));
        let ((out, created), pos) = if indexed {
            ensure!(self.cfg.indexed_log, "indexed log disabled");
            super::indexed::decode(&w.chunk, db.series(), &mut self.decoded)?;
            let res = db.commit(&mut self.decoded, received)?;
            if self.decoded.points.capacity() > *crate::storage::packed::LENGTHS.end() {
                self.decoded = Batch::default();
            }
            (res, vec![])
        } else {
            let ha = p.record.tenant.ha.as_ref();
            let (batch, pos) = routing::decode_for(&w.chunk, self.cfg.shard_count, ha)?;
            (db.commit(batch, received)?, pos)
        };
        if out.inserted > 0 {
            self.head_estimate = self.head_estimate.saturating_sub(prev_head) + db.head_bytes();
        }
        if !created.is_empty() {
            let (mut orders, received, cid) = (live.orders.write(), w.received, w.chunk.id);
            for i in created {
                orders.push(Order {
                    received,
                    id: cid,
                    ordinal: pos[i],
                });
            }
            ensure!(orders.len() == db.series(), "dictionary order diverged");
        }
        let key = (w.grant.ingress, w.chunk.id, w.chunk.sequence);
        if p.fifo.len() >= DEDUP {
            let _ = p.fifo.pop_front().map(|k| p.dedup.remove(&k));
        }
        p.fifo.push_back(key);
        p.dedup.insert(key, (w.chunk.digest, out.clone()));
        Ok(Reply::Written(out))
    }
    pub fn apply(&mut self, cmd: Command) -> Result<Reply> {
        use Command::*;
        match cmd {
            ClearTenant {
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
                *p = Partition::new(p.record.clone());
                p.cleared_at = through;
                // Bug #14: revoke leases & archive workers BEFORE removing tenant dir on disk.
                if let Some(l) = self.live.remove(&tenant) {
                    l.valid.store(false, Ordering::Release);
                    l.db.revoke_archive();
                }
                if let Some(work) = &self.work {
                    let dir = tenant_path(work.path(), tenant);
                    if dir.try_exists()? {
                        std::fs::remove_dir_all(dir)?;
                    }
                }
                self.shared.clear(tenant)?;
                self.refresh_head();
            }
            Barrier(next) => return self.barrier(*next),
            Archive(op) => {
                let id = op.tenant;
                let ok = self.part(id).is_ok_and(|p| {
                    p.record.auth_epoch == op.auth_epoch && p.record.tenant.state.maintenance()
                });
                if !ok {
                    return Ok(Reply::Error("archive barrier changed".into()));
                }
                self.load(id)?;
                if !self.live[&id].db.archive(&op)? {
                    return Ok(Reply::Error("stale archive source".into()));
                }
            }
            Write { write, at } => return self.write(write, at, false),
            Indexed { write, at } => return self.write(write, at, true),
            Install {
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
                if let Some(l) = self.live.get_mut(&tenant) {
                    commit_meta(&mut l.db, &metadata)?;
                } else {
                    p.pending_metadata = Some(metadata);
                }
                p.metadata_version = version;
            }
            Maintenance {
                tenant,
                at,
                expiry_limit,
            } => {
                if self.part(tenant).is_ok_and(Partition::needs_maintenance) {
                    self.load(tenant)?;
                }
                let p = self
                    .state
                    .tenants
                    .get_mut(&tenant)
                    .context("missing tenant")?;
                let run = p.needs_maintenance() && at > p.maintenance_at;
                if let Some(l) = self.live.get_mut(&tenant).filter(|_| run) {
                    self.head_estimate = self.head_estimate.saturating_sub(l.db.head_bytes());
                    p.blocked = l.db.maintenance(at, expiry_limit)?;
                    self.head_estimate += l.db.head_bytes();
                    p.maintenance_at = at;
                }
            }
        }
        Ok(Reply::Done)
    }
    pub fn retire(&mut self) {
        self.live.values().for_each(|v| v.db.retire_readers());
    }
}

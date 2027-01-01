//! Single-owner storage volume with persistent Rayon ShardGroup pool (Cliff #3),
//! compact vector leases (Cliff #1), parallel slot recovery (Cliff #5), and Bug #3/#6/#9/#15a fixes.
pub(crate) mod maintenance;
mod reconcile;
pub(crate) mod wal;

use super::config::{NodeId, Shard, VERSION};
use super::machine::{Lease, Machine, Partition};
use super::metadata::{self, Values};
use super::ring::Route;
use super::snapshot::{self, Images};
use super::wire::{self, Answer, Call, Command, Health, Id, Image, Load, Open, Patch};
use super::wire::{Reply, STALE_WRITE, Ticket, Write};
use super::{Deployment, Metrics, Network, indexed, wall_ms};
use crate::storage::{WriteError::Quota, object::Operation};
use crate::tenant::{Record, State as TState, TenantId, auth::Action, auth::Grant};
use anyhow::{Context, Result, bail, ensure};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant as Tick};
use tokio::sync::{OwnedSemaphorePermit as Permit, oneshot};
use tokio::time::{Instant, timeout_at};
use wal::Wal;

fn keep_or_close(drop_it: bool, close: impl FnOnce()) -> bool {
    if drop_it {
        close();
    }
    !drop_it
}
fn bucket<T>(gc: usize, items: impl IntoIterator<Item = (Shard, T)>) -> Vec<Vec<(usize, T)>> {
    let mut out: Vec<Vec<(usize, T)>> = (0..gc).map(|_| vec![]).collect();
    for (i, (s, v)) in items.into_iter().enumerate() {
        out[s as usize % gc].push((i, v));
    }
    out
}
fn all_cells(groups: &mut [Group]) -> impl Iterator<Item = &mut Cell> {
    groups.iter_mut().flat_map(|g| &mut g.cells)
}
fn scatter<T>(n: usize, parts: impl IntoIterator<Item = (usize, T)>) -> Result<Vec<T>> {
    let mut out: Vec<Option<T>> = (0..n).map(|_| None).collect();
    for (i, v) in parts {
        out[i] = Some(v);
    }
    let out: Option<Vec<T>> = out.into_iter().collect();
    out.context("missing grouped item")
}

struct VectorLease(Grant, u64, u64, Vec<Arc<Lease>>);
impl VectorLease {
    fn close(&self) {
        self.3.iter().for_each(|l| l.close());
    }
}

pub(super) struct View {
    pub clock: Arc<super::rpc::Clock>,
    leases: Mutex<BTreeMap<Id, Arc<Lease>>>,
    vectors: Mutex<HashMap<Id, Arc<VectorLease>>>,
    pub health: RwLock<Health>,
    pub descriptions: RwLock<BTreeMap<TenantId, Arc<Values>>>,
    pub records: RwLock<BTreeMap<TenantId, Record>>,
}
impl View {
    pub fn lease_count(&self) -> usize {
        let v: usize = self.vectors.lock().values().map(|v| v.3.len()).sum();
        self.leases.lock().len() + v
    }
    pub fn lease(&self, t: &Ticket) -> Result<Arc<Lease>> {
        let g = self.leases.lock();
        let l = g.get(&t.id).filter(|v| v.ticket == *t && v.valid());
        l.cloned().context("expired read ticket")
    }
    pub fn vector_leases(
        &self,
        g: Grant,
        id: Id,
        ep: u64,
        pol: u64,
        slots: &[u8],
        lim: Shard,
    ) -> Result<Vec<Arc<Lease>>> {
        let vl = {
            let map = self.vectors.lock();
            let ok = |v: &&Arc<VectorLease>| v.0 == g && v.1 == ep && v.2 == pol;
            map.get(&id).filter(ok).cloned()
        }
        .context("expired vector lease")?;
        let mut out = Vec::with_capacity(wire::bitset_count(slots, lim));
        for s in wire::bitset_iter(slots, lim) {
            let pos = vl.3.binary_search_by_key(&s, |l| l.ticket.shard).ok();
            let l = &vl.3[pos.context("slot not in vector lease")?];
            ensure!(l.valid(), "expired vector slot lease");
            out.push(l.clone());
        }
        Ok(out)
    }
    pub fn close(&self, grant: Grant, tickets: &[Id]) {
        let mut m = self.leases.lock();
        for id in tickets {
            if m.get(id).is_some_and(|l| l.ticket.grant == grant) {
                let _ = m.remove(id).inspect(|l| l.close());
            }
        }
    }
    pub fn close_vector(&self, grant: Grant, id: Id) {
        let mut m = self.vectors.lock();
        let hit = m.get(&id).is_some_and(|v| v.0 == grant);
        let v = hit.then(|| m.remove(&id)).flatten();
        drop(m);
        if let Some(v) = v {
            v.close();
        }
    }
    pub fn close_tenant(&self, t: TenantId) {
        let mut ls = self.leases.lock();
        ls.retain(|_, l| keep_or_close(l.ticket.grant.tenant == t, || l.close()));
        let mut vs = self.vectors.lock();
        vs.retain(|_, v| keep_or_close(v.0.tenant == t, || v.close()));
    }
    pub fn has_active_slot(&self, shard: Shard) -> bool {
        let hit = |l: &Arc<Lease>| l.ticket.shard == shard && l.valid();
        if self.leases.lock().values().any(hit) {
            return true;
        }
        self.vectors.lock().values().any(|v| {
            let i = v.3.binary_search_by_key(&shard, |l| l.ticket.shard);
            i.is_ok_and(|i| v.3[i].valid())
        })
    }
    fn expire(&self) {
        let now = wall_ms();
        self.leases.lock().retain(|_, v| v.valid());
        let mut vs = self.vectors.lock();
        vs.retain(|_, v| v.0.fresh(now) && v.3.iter().all(|l| l.valid()));
    }
}

type AnswerTx = oneshot::Sender<Answer>;
pub(super) enum Job {
    Request(Box<Call>),
    Routing(Option<Arc<Deployment>>),
    Vacate,
    Archive(Shard, u64, Box<Operation>),
}
pub(super) struct Request {
    pub job: Job,
    pub queued: Tick,
    pub until: Instant,
    pub reply: AnswerTx,
    pub _permit: Option<Permit>,
}
impl Request {
    pub(super) fn new(job: Job, until: Instant, reply: AnswerTx, _permit: Option<Permit>) -> Self {
        Self {
            job,
            queued: Tick::now(),
            until,
            reply,
            _permit,
        }
    }
}
fn is_write_batch(r: &Request) -> bool {
    matches!(&r.job, Job::Request(c) if matches!(c.as_ref(), Call::WriteBatch(_)))
}

#[derive(Clone)]
pub(super) struct Handle {
    pub tx: Sender<Request>,
    opens: Sender<Request>,
    pub view: Arc<View>,
    pub images: Arc<Images>,
    pub work: Arc<reconcile::Transfers>,
}
impl Handle {
    async fn send_call(q: &Sender<Request>, c: Call, at: Instant, p: Permit) -> Result<Reply> {
        Self::enqueue(q, Job::Request(Box::new(c)), at, Some(p)).await
    }
    pub(super) async fn gateway_probe(&self, until: Instant, p: Permit) -> Result<Reply> {
        Self::send_call(&self.opens, Call::Status, until, p).await
    }
    pub async fn ask(&self, call: Call, until: Instant, permit: Permit) -> Result<Reply> {
        let fast = match &call {
            Call::OpenRead { parts, .. } => parts.iter().all(|p| p.grant.action == Action::Read),
            Call::OpenVector { grant, .. } => grant.action == Action::Read,
            _ => false,
        };
        let q = if fast { &self.opens } else { &self.tx };
        Self::send_call(q, call, until, permit).await
    }
    pub(in crate::cluster) async fn route(&self, next: Option<Arc<Deployment>>) -> Result<()> {
        self.transition(Job::Routing(next)).await
    }
    pub(in crate::cluster) async fn vacate(&self) -> Result<()> {
        self.transition(Job::Vacate).await
    }
    async fn transition(&self, job: Job) -> Result<()> {
        let at = Instant::now() + Duration::from_secs(30);
        let res = Self::enqueue(&self.tx, job, at, None).await?;
        ensure!(matches!(res, Reply::Done), "route change deferred");
        Ok(())
    }
    async fn enqueue(q: &Sender<Request>, j: Job, at: Instant, p: Option<Permit>) -> Result<Reply> {
        let (reply, rx) = oneshot::channel();
        let req = Request::new(j, at, reply, p);
        ensure!(q.try_send(req).is_ok(), "volume queue full");
        let got = timeout_at(at, rx).await;
        got.context("local operation deadline")??
            .map_err(anyhow::Error::msg)
    }
    pub fn shutdown(&self) {
        self.work.stopping.store(true, Relaxed);
    }
}

struct Cell {
    machine: Machine,
    image: Option<Image>,
    applied: u64,
    bytes: u64,
    writes: u64,
    reads: u64,
    cutting: bool,
    damaged: bool,
    requested: bool,
    verified_at: i64,
    handoff_verified: Option<(u64, Tick)>,
    retention_waiting: bool,
    repairing: Option<reconcile::Pin>,
    recheck_until: Option<Tick>,
    incarnation: u64,
}
impl Cell {
    fn tenants(&self) -> &BTreeMap<TenantId, Partition> {
        &self.machine.state.tenants
    }
    fn checkpoint(&self) -> u64 {
        self.image.as_ref().map_or(0, |i| i.index)
    }
    fn busy(&self) -> bool {
        self.cutting || self.repairing.is_some()
    }
    fn defer_maintenance(&self) -> bool {
        self.repairing.is_some() || self.recheck_until.is_some_and(|u| Tick::now() < u)
    }
    fn install_machine(&mut self, next: Machine, image: Image, bytes: u64) {
        self.machine.retire();
        (self.machine, self.image, self.bytes) = (next, Some(image), bytes);
        self.incarnation += 1;
    }
    fn watermark(&self, id: TenantId, p: &Partition, now: i64) -> (u64, i64) {
        let pol = &p.record.tenant.policy;
        if !pol.raw_retention.is_zero() || !pol.tiers.is_empty() || p.record.restoring.is_some() {
            return (0, i64::MIN);
        }
        let pv = p.record.policy_version;
        if let Some(l) = self.machine.live.get(&id) {
            let Some((ep, b)) = l.db.snapshot(now).range_boundary() else {
                return (0, i64::MIN);
            };
            let seq = ep.wrapping_add(self.incarnation).wrapping_add(1);
            (wire::watermark_tag(pv, seq), b)
        } else {
            let cutoff = now.saturating_sub(pol.backfill_window.as_millis() as i64);
            (wire::watermark_tag(pv, self.incarnation), cutoff)
        }
    }
    fn load(&self, cache_enabled: bool) -> Load {
        let ts = self.tenants();
        let mut range_watermarks = BTreeMap::new();
        if cache_enabled {
            let now = wall_ms();
            for (&id, p) in ts {
                if p.record.delete_after.is_none() {
                    range_watermarks.insert(id, self.watermark(id, p, now));
                }
            }
        }
        let live = &self.machine.live;
        let idle = self.image.is_none() && live.is_empty() && !self.busy() && !self.damaged;
        let empty_inventory = idle && ts.values().all(|p| p.record.restoring.is_none());
        let acc = |(s, p), l: &super::machine::Live| (s + l.db.series() as u64, p + l.db.points());
        let (series, points) = live.values().fold((0, 0), acc);
        Load {
            head_bytes: self.machine.head_estimate as u64,
            series,
            points,
            writes: self.writes,
            reads: self.reads,
            log_bytes: self.bytes,
            image_bytes: self.image.as_ref().map_or(0, |i| i.size),
            applied: self.applied,
            checkpoint: self.checkpoint(),
            empty_inventory,
            retention_waiting: self.retention_waiting,
            blocked: ts.values().any(|p| p.blocked),
            damaged: self.damaged,
            range_watermarks,
        }
    }
}

#[derive(Default)]
struct Group {
    cells: Vec<Cell>,
    enc: indexed::Encoder,
    labels: indexed::Cache,
}
struct Entry {
    slot: Shard,
    index: u64,
    bytes: u64,
    command: Command,
}
type WalTask = Box<dyn FnOnce(&Wal) + Send + 'static>;
struct WalWorker {
    tx: Sender<WalTask>,
    handle: Option<std::thread::JoinHandle<()>>,
}
impl WalWorker {
    fn spawn(wal: Arc<Wal>, node: NodeId, gid: usize) -> Result<Self> {
        let (tx, rx) = crossbeam_channel::bounded::<WalTask>(8);
        let b = std::thread::Builder::new().name(format!("zm-wal-{node}-g{gid}"));
        let h = b.spawn(move || {
            while let Ok(t) = rx.recv() {
                t(&wal);
            }
        })?;
        Ok(Self {
            tx,
            handle: Some(h),
        })
    }
    fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Wal) -> Result<T> + Send + 'static,
    ) -> Result<Receiver<Result<T>>> {
        let (send, done) = crossbeam_channel::bounded(1);
        let task: WalTask = Box::new(move |wal| {
            let _ = send.send(f(wal));
        });
        ensure!(self.tx.send(task).is_ok(), "WAL worker stopped");
        Ok(done)
    }
}
impl Drop for WalWorker {
    fn drop(&mut self) {
        self.tx = crossbeam_channel::bounded(0).0;
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn par_groups<W: Send, R: Send>(
    pool: &rayon::ThreadPool,
    groups: &mut [Group],
    work: Vec<Vec<W>>,
    par: bool,
    f: impl Fn(&mut Group, Vec<W>) -> R + Sync,
) -> Vec<R> {
    let it = groups.iter_mut().zip(work);
    let active: Vec<_> = it.filter(|(_, w)| !w.is_empty()).collect();
    if par && active.len() > 1 {
        pool.install(|| active.into_par_iter().map(|(g, w)| f(g, w)).collect())
    } else {
        active.into_iter().map(|(g, w)| f(g, w)).collect()
    }
}
fn partitions(records: &BTreeMap<TenantId, Record>) -> BTreeMap<TenantId, Partition> {
    let mk = |(&id, r): (&TenantId, &Record)| (id, Partition::new(r.clone()));
    records.iter().map(mk).collect()
}
type SlotLease = Option<Arc<Lease>>;
type PrepRes = std::result::Result<Command, Box<Reply>>;
fn is_write(c: &Command) -> bool {
    matches!(c, Command::Write { .. } | Command::Indexed { .. })
}
fn apply_entry(c: &mut Cell, e: Entry, labels: &mut indexed::Cache, m: &Metrics) -> Result<Reply> {
    let (mut handoff, mut maint) = (false, None);
    match &e.command {
        Command::ClearTenant { tenant, .. } => {
            labels.clear(*tenant);
            c.verified_at = i64::MIN;
        }
        Command::Barrier(next) => {
            labels.clear(next.id());
            c.verified_at = i64::MIN;
        }
        Command::Write { write, .. } | Command::Indexed { write, .. } => {
            handoff = write.handoff.is_some();
        }
        Command::Maintenance { tenant, .. } => maint = Some(*tenant),
        _ => {}
    }
    let r = c.machine.apply(e.command)?;
    if let Reply::Written(v) = &r {
        c.writes += v.inserted as u64;
        if handoff && v.inserted + v.duplicate > 0 {
            m.handoff_committed.fetch_add(1, Relaxed);
        }
    }
    if maint.is_some_and(|id| c.machine.state.tenants.get(&id).is_some_and(|t| t.blocked)) {
        m.rollups_blocked.fetch_add(1, Relaxed);
    }
    (c.applied, c.bytes) = (e.index, c.bytes + e.bytes);
    Ok(r)
}
fn shard_groups(n: Shard) -> usize {
    let p = std::thread::available_parallelism();
    let cpus = p.map(usize::from).unwrap_or(1);
    ((n as usize) / 4).clamp(1, cpus.min(8))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mount {
    Existing,
    Initialize,
    Recover,
}
pub(crate) struct Volume {
    cfg: Arc<Deployment>,
    node: NodeId,
    route: Route,
    previous: Option<Route>,
    retiring: VecDeque<Shard>,
    groups: Vec<Group>,
    pool: rayon::ThreadPool,
    wal: Arc<Wal>,
    wal_workers: Vec<WalWorker>,
    handle: Handle,
    rx: Receiver<Request>,
    opens: Receiver<Request>,
    completed: Sender<maintenance::Finished>,
    results: Receiver<maintenance::Finished>,
    failures: u64,
    poisoned: bool,
    tick: Tick,
    maintenance_queue: VecDeque<(Shard, TenantId)>,
    pending_purges: BTreeMap<TenantId, u64>,
    purge_checks: BTreeMap<(TenantId, u64), maintenance::PurgeCheck>,
    gc: bool,
    capture: Option<reconcile::Capture>,
    collection: maintenance::Collection,
    preparing: Arc<tokio::sync::Semaphore>,
}

impl Volume {
    fn cell(&self, s: Shard) -> &Cell {
        let gc = self.groups.len();
        &self.groups[s as usize % gc].cells[s as usize / gc]
    }
    fn cell_mut(&mut self, s: Shard) -> &mut Cell {
        let gc = self.groups.len();
        &mut self.groups[s as usize % gc].cells[s as usize / gc]
    }
    fn get_cell_mut(&mut self, s: Shard) -> Option<&mut Cell> {
        let gc = self.groups.len();
        let g = self.groups.get_mut(s as usize % gc)?;
        g.cells.get_mut(s as usize / gc)
    }
    fn cells(&self) -> impl Iterator<Item = &Cell> {
        self.groups.iter().flat_map(|g| &g.cells)
    }
    fn owner(&self, s: Shard, rev: u64) -> bool {
        let r = if self.route.revision() == rev {
            Some(&self.route)
        } else {
            self.previous.as_ref().filter(|r| r.revision() == rev)
        };
        s < self.cfg.shard_count && r.is_some_and(|r| r.owners(s).contains(&self.node))
    }

    pub fn open(root: &Path, net: &Network, node: NodeId, init: Mount) -> Result<Self> {
        let cfg = net.cfg.clone();
        let ok = init == Mount::Existing || cfg.restore_from.is_none();
        ensure!(ok, "restore pinned backup before boot");
        let (wal, route) = Wal::open(root, net, node, init, shard_groups(cfg.shard_count))?;
        if let Some(pin) = &cfg.restore_from {
            let hit = wal.origin().is_some_and(|o| snapshot::name(&o) == *pin);
            ensure!(hit, "recovery digest mismatch");
        }
        let images = Images::new(root, cfg.clone(), &net.id)?;
        let (recs, unv, gc) = (wal.records()?, wal.damaged()?, wal.group_count);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(gc.max(1))
            .thread_name(move |i| format!("zm-grp-{node}-{i}"))
            .build()?;
        let wal = Arc::new(wal);
        let recover = |slot: Shard| -> Result<_> {
            let (mut image, applied) = wal.recover(slot)?;
            let empty = || -> Result<Machine> {
                let mut m = images.empty(slot)?;
                m.state.tenants = partitions(&recs);
                Ok(m)
            };
            let rec = (|| -> Result<_> {
                let mut m = match &image {
                    Some(i) => images.load(i)?,
                    None => empty()?,
                };
                let from = image.as_ref().map_or(0, |i| i.index);
                let b = wal.replay(slot, from, applied, |c| m.apply(c).map(|_| ()))?;
                Ok((m, b))
            })();
            let u = unv.contains(&slot);
            let (machine, bytes, damaged, fail) = match rec {
                Ok((m, b)) => (m, b, u, false),
                Err(e) => {
                    tracing::error!(slot, error = %e, "quarantining unreadable slot");
                    image = None;
                    (empty()?, 0, true, true)
                }
            };
            let cell = Cell {
                machine,
                image,
                applied,
                bytes,
                damaged,
                writes: 0,
                reads: 0,
                cutting: false,
                requested: false,
                verified_at: i64::MIN,
                handoff_verified: None,
                retention_waiting: false,
                repairing: None,
                recheck_until: None,
                incarnation: 0,
            };
            Ok((cell, fail))
        };
        let loaded: Vec<_> =
            pool.install(|| (0..cfg.shard_count).into_par_iter().map(recover).collect());
        let mut groups: Vec<_> = (0..gc).map(|_| Group::default()).collect();
        let mut failures = 0u64;
        for (slot, item) in loaded.into_iter().enumerate() {
            let (cell, fail) = item?;
            if cell.damaged {
                wal.quarantine(slot as Shard)?;
            }
            failures += u64::from(fail);
            groups[slot % gc].cells.push(cell);
        }
        let (tx, rx) = crossbeam_channel::bounded(2048);
        let (open_tx, opens) = crossbeam_channel::bounded(2048);
        let (completed, results) = crossbeam_channel::unbounded();
        let view = Arc::new(View {
            clock: net.clock.clone(),
            records: Default::default(),
            descriptions: Default::default(),
            leases: Mutex::default(),
            vectors: Mutex::default(),
            health: RwLock::default(),
        });
        let work = reconcile::Transfers::open(root)?;
        let handle = Handle {
            tx,
            opens: open_tx,
            images,
            work,
            view,
        };
        let spawn = |g| WalWorker::spawn(wal.clone(), node, g);
        let wal_workers: Vec<_> = (0..gc).map(spawn).collect::<Result<_>>()?;
        let prev = net.publication.get().map(|p| p.previous_route());
        let previous = prev.transpose()?.flatten();
        let preparing = Arc::new(tokio::sync::Semaphore::new(gc.clamp(2, 4)));
        let mut this = Self {
            cfg,
            node,
            route,
            previous,
            retiring: VecDeque::new(),
            groups,
            pool,
            wal,
            wal_workers,
            rx,
            opens,
            handle,
            completed,
            results,
            failures,
            poisoned: false,
            tick: Tick::now(),
            maintenance_queue: VecDeque::new(),
            pending_purges: BTreeMap::new(),
            purge_checks: BTreeMap::new(),
            gc: true,
            capture: None,
            collection: Default::default(),
            preparing,
        };
        this.refresh_records();
        this.wal.guard(&this.cfg)?;
        if this.route.revision() != net.catalog.route.revision() {
            this.apply_patch(Patch::Route(net.catalog.route.clone()))?;
        }
        for (&tenant, rec) in &net.catalog.records {
            let act = this.handle.view.records.read().get(&tenant).cloned();
            if rec.purging() {
                this.pending_purges.insert(tenant, rec.auth_epoch);
                this.wal.set_schema(tenant, 0, &Default::default())?;
            }
            if act.is_some_and(|r| r.tenant.state == TState::Purged) {
                ensure!(rec.purge_started_at.is_some(), "purged ID cannot be reused");
                continue;
            }
            let r = this.apply_patch(Patch::Record(Box::new(rec.clone())))?;
            ensure!(matches!(r, Reply::Done), "tenant {tenant} rejected barrier");
            this.refresh_records();
            if rec.tenant.state.readable() {
                let (ver, rows) = this.wal.schema(tenant)?;
                if ver > 0 {
                    this.install_schema(tenant, ver, &rows)?;
                }
            }
        }
        if this.previous.is_none() {
            this.schedule_retirement();
        }
        this.refresh_records();
        this.report()?;
        Ok(this)
    }

    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    #[cfg(test)]
    pub(crate) fn test_set_cutting(&mut self, slot: Shard, cutting: bool) {
        self.cell_mut(slot).cutting = cutting;
        self.gc = true;
    }
    #[cfg(test)]
    pub(crate) fn test_gc_pending(&self) -> bool {
        self.gc
    }
    #[cfg(test)]
    pub(crate) fn test_cell_requested(&self, slot: Shard) -> bool {
        self.cell(slot).requested
    }
    #[cfg(test)]
    pub(crate) fn test_purge_pinned_wal(
        &mut self,
        target: Shard,
        peer: Shard,
        tenant: TenantId,
        other: TenantId,
    ) -> Result<(Reply, u64)> {
        let now = wall_ms();
        let mut rec = self.cell(target).tenants()[&tenant].record.clone();
        rec.auth_epoch += 1;
        rec.tenant.state = TState::PendingDeletion;
        rec.delete_after = Some(now - 10_000);
        rec.purge_started_at = Some(now - 10_000);
        let ep = rec.auth_epoch;
        ensure!(
            matches!(self.apply_patch(Patch::Record(Box::new(rec)))?, Reply::Done),
            "pending deletion barrier failed"
        );
        let _ = self.purge(tenant, ep)?;
        let extra = self.commit(vec![(
            peer,
            Command::Maintenance {
                tenant: other,
                at: now,
                expiry_limit: now + 60_000,
            },
        )])?;
        ensure!(
            matches!(extra.as_slice(), [Reply::Done]),
            "peer commit failed"
        );
        let imgs = self.handle.images.clone();
        for s in 0..self.cfg.shard_count {
            let cut = self.cell(s).tenants()[&tenant].cleared_at;
            let img = imgs.save(&mut self.cell_mut(s).machine, cut)?;
            self.wal.publish(&img)?;
            let c = self.cell_mut(s);
            c.image = Some(img);
            c.requested = false;
        }
        Ok((self.purge(tenant, ep)?, ep))
    }
    #[cfg(test)]
    pub(crate) fn test_checkpoint_and_purge(
        &mut self,
        slot: Shard,
        tenant: TenantId,
        epoch: u64,
    ) -> Result<Reply> {
        let (cut, imgs) = (self.cell(slot).applied, self.handle.images.clone());
        let img = imgs.save(&mut self.cell_mut(slot).machine, cut)?;
        self.wal.publish(&img)?;
        self.wal.trim_idle()?;
        let c = self.cell_mut(slot);
        c.image = Some(img);
        c.requested = false;
        self.gc = true;
        self.purge(tenant, epoch)
    }
    fn refresh_records(&self) {
        let healthy = self.cells().find(|c| !c.damaged).map(|c| {
            let ts = c.tenants();
            ts.iter().map(|(&id, p)| (id, p.record.clone())).collect()
        });
        let recs = healthy.or_else(|| self.wal.records().ok());
        let recs = recs.or_else(|| self.cfg.records().ok());
        *self.handle.view.records.write() = recs.unwrap_or_default();
    }
    fn report(&self) -> Result<Health> {
        let cache = self.cfg.resources.query_result_cache;
        let active = |c: &&Cell| {
            let s = c.machine.shard;
            let prev = self.previous.as_ref();
            self.route.owners(s).contains(&self.node)
                || prev.is_some_and(|o| o.owners(s).contains(&self.node))
                || c.damaged
                || !c.machine.live.is_empty()
        };
        let to_slot = |c: &Cell| (c.machine.shard, c.load(cache));
        let slots: BTreeMap<_, _> = self.cells().filter(active).map(to_slot).collect();
        let sz = |l: &Load| l.image_bytes + l.log_bytes + l.head_bytes;
        let used: u64 = slots.values().map(sz).sum();
        let avail = || used.saturating_add(fs2::available_space(&self.wal.root.path).unwrap_or(0));
        let cap = self.cfg.node(self.node)?.capacity_bytes;
        let capacity = cap.unwrap_or_else(avail);
        let head_mem: u64 = self.cells().map(|c| c.machine.head_estimate as u64).sum();
        let health = Health {
            clock_skewed: !self.handle.view.clock.valid(),
            volume: self.wal.volume,
            origin: self.wal.origin(),
            pending_deletes: self.wal.retired.lock().len() as u64,
            pending_purges: self.pending_purges.keys().copied().collect(),
            node: self.node,
            software: env!("CARGO_PKG_VERSION").into(),
            format: VERSION,
            revision: self.route.revision(),
            previous_revision: self.previous.as_ref().map(Route::revision),
            capacity,
            used,
            slots,
            checksums_failed: self.failures,
            checkpointing: self.cells().filter(|c| c.cutting).count(),
            memory: self.handle.images.shared_bytes() as u64 + head_mem,
        };
        *self.handle.view.health.write() = health.clone();
        Ok(health)
    }

    fn pin(&mut self, s: Shard, g: Grant, ep: u64, p: u64, now: i64, id: Id) -> Result<SlotLease> {
        ensure!(self.owner(s, ep), "stale placement");
        let c = self.cell_mut(s);
        let part = c.tenants().get(&g.tenant);
        let ok = !c.damaged && part.is_some_and(|t| t.record.policy_version == p);
        ensure!(ok, "slot unavailable");
        let lease = c.machine.lease(ep, c.applied, now, id, g)?;
        c.reads += 1;
        Ok(lease.map(Arc::new))
    }
    fn check_lease_cap(&self, add: usize) -> Result<()> {
        let max = self.cfg.shard_count as usize * (self.cfg.resources.query_concurrency + 2) * 8;
        let used = self.handle.view.lease_count() + add;
        ensure!(used <= max, "lease capacity");
        Ok(())
    }
    fn open_read(&mut self, req: Request) {
        if req.reply.is_closed() {
            return;
        }
        let res = if Instant::now() >= req.until {
            Err("operation deadline".into())
        } else {
            let Job::Request(c) = req.job else {
                unreachable!()
            };
            match *c {
                Call::OpenRead { parts, now } => self.read(parts, now),
                Call::OpenVector {
                    grant,
                    id,
                    epoch,
                    policy,
                    now,
                    slots,
                } => self.open_vec(grant, id, epoch, policy, now, &slots),
                Call::Status => self.report().map(|h| Reply::Status(Box::new(h))),
                _ => unreachable!(),
            }
            .map_err(|e| format!("{e:#}"))
        };
        match req.reply.send(res) {
            Err(Ok(Reply::Batch(rs))) => {
                for r in rs {
                    if let Reply::Ticket(t) = r {
                        self.handle.view.close(t.grant, &[t.id]);
                    }
                }
            }
            Err(Ok(Reply::VectorOpen { id, .. })) => {
                let _ = self
                    .handle
                    .view
                    .vectors
                    .lock()
                    .remove(&id)
                    .inspect(|v| v.close());
            }
            _ => {}
        }
    }
    fn read(&mut self, parts: Vec<Open>, now: i64) -> Result<Reply> {
        self.check_lease_cap(parts.len())?;
        let existing: BTreeSet<Id> = self.handle.view.leases.lock().keys().copied().collect();
        let (mut pinned, mut replies) = (Vec::new(), Vec::with_capacity(parts.len()));
        for p in parts {
            if existing.contains(&p.id) {
                replies.push(Reply::Error("ticket collision".into()));
                continue;
            }
            match self.pin(p.shard, p.grant, p.epoch, p.policy, now, p.id) {
                Ok(None) => replies.push(Reply::Empty {
                    id: p.id,
                    shard: p.shard,
                }),
                Ok(Some(l)) => {
                    replies.push(Reply::Ticket(l.ticket.clone()));
                    pinned.push((p.id, l));
                }
                Err(e) => replies.push(Reply::Error(e.to_string())),
            }
        }
        self.handle.view.leases.lock().extend(pinned);
        Ok(Reply::Batch(replies))
    }
    fn open_vec(&mut self, g: Grant, id: Id, e: u64, p: u64, at: i64, sl: &[u8]) -> Result<Reply> {
        self.check_lease_cap(wire::bitset_count(sl, self.cfg.shard_count))?;
        let exists = self.handle.view.vectors.lock().contains_key(&id);
        ensure!(!exists, "lease capacity");
        let blen = wire::slot_bitset_len(self.cfg.shard_count);
        let (mut live, mut empty) = (vec![0u8; blen], vec![0u8; blen]);
        let (mut pinned, mut error) = (Vec::new(), None);
        for s in wire::bitset_iter(sl, self.cfg.shard_count) {
            match self.pin(s, g, e, p, at, wire::vector_ticket_id(id, s)) {
                Ok(None) => wire::bitset_set(&mut empty, s),
                Ok(Some(l)) => {
                    wire::bitset_set(&mut live, s);
                    pinned.push(l);
                }
                Err(err) => _ = error.get_or_insert_with(|| format!("slot {s}: {err}")),
            }
        }
        if !pinned.is_empty() {
            let vl = Arc::new(VectorLease(g, e, p, pinned));
            self.handle.view.vectors.lock().insert(id, vl);
        }
        Ok(Reply::VectorOpen {
            id,
            live,
            empty,
            error,
        })
    }

    fn wait_worker<T>(&mut self, rx: Receiver<Result<T>>) -> Result<T> {
        loop {
            crossbeam_channel::select_biased! {
                recv(rx) -> res => return res.context("journal worker stopped")?,
                recv(self.opens) -> req => self.open_read(req?),
            }
        }
    }
    fn persist(&mut self, entries: Vec<Entry>) -> Result<Vec<Entry>> {
        if !entries.iter().all(|e| is_write(&e.command)) {
            return self.wal.append(entries);
        }
        let total = entries.len();
        let items = entries.into_iter().map(|e| (e.slot, e));
        let by_g = bucket(self.wal.group_count, items);
        let mut handles = Vec::new();
        for (gid, items) in by_g.into_iter().enumerate().filter(|(_, v)| !v.is_empty()) {
            let (idxs, mut sub): (Vec<_>, Vec<_>) = items.into_iter().unzip();
            let f = move |wal: &Wal| {
                wal.append_group(gid, &mut sub)?;
                Ok((idxs, sub))
            };
            handles.push(self.wal_workers[gid].run(f)?);
        }
        let mut flat = Vec::with_capacity(total);
        for rx in handles {
            let (idxs, sub) = self.wait_worker(rx)?;
            flat.extend(idxs.into_iter().zip(sub));
        }
        scatter(total, flat)
    }

    fn commit(&mut self, commands: Vec<(Shard, Command)>) -> Result<Vec<Reply>> {
        if commands.is_empty() {
            return Ok(vec![]);
        }
        let (mut entries, mut next) = (Vec::with_capacity(commands.len()), BTreeMap::new());
        for (slot, command) in commands {
            let n = next.entry(slot).or_insert(self.cell(slot).applied);
            *n += 1;
            entries.push(Entry {
                slot,
                index: *n,
                command,
                bytes: 0,
            });
        }
        self.poisoned = true;
        let start = Tick::now();
        let entries = self.persist(entries)?;
        let (persisted, gc, total) = (start.elapsed(), self.groups.len(), entries.len());
        let pure = entries.iter().all(|e| is_write(&e.command));
        let by_g = bucket(gc, entries.into_iter().map(|e| (e.slot, e)));
        let m = &*self.wal.metrics;
        let res = par_groups(&self.pool, &mut self.groups, by_g, pure, |g, work| {
            work.into_iter()
                .map(|(i, e)| {
                    let c = &mut g.cells[e.slot as usize / gc];
                    Ok((i, apply_entry(c, e, &mut g.labels, m)?))
                })
                .collect::<Result<Vec<_>>>()
        });
        let mut flat = Vec::with_capacity(total);
        for r in res {
            flat.extend(r?);
        }
        let out = scatter(total, flat)?;
        self.poisoned = false;
        if start.elapsed() >= Duration::from_millis(50) {
            let (n, p) = (out.len(), persisted.as_millis());
            let a = (start.elapsed() - persisted).as_millis();
            tracing::debug!(
                entries = n,
                persist_ms = p,
                apply_ms = a,
                "slow journal barrier"
            );
        }
        Ok(out)
    }

    fn write(&mut self, batch: Vec<Request>) -> Result<()> {
        let (gc, mut total) = (self.groups.len(), 0usize);
        let mut reqs = Vec::with_capacity(batch.len());
        let mut by_g: Vec<Vec<(usize, Write)>> = (0..gc).map(|_| vec![]).collect();
        for req in batch {
            let items = match req.job {
                Job::Request(c) => match *c {
                    Call::WriteBatch(v) => v,
                    _ => unreachable!(),
                },
                _ => unreachable!(),
            };
            if Instant::now() >= req.until {
                let _ = req.reply.send(Err("write expired before WAL".into()));
                continue;
            }
            reqs.push((req.reply, items.len(), req._permit));
            for w in items {
                by_g[w.chunk.shard as usize % gc].push((total, w));
                total += 1;
            }
        }
        if reqs.is_empty() {
            return Ok(());
        }
        let frozen = self.capture.as_ref().is_some_and(|c| c.stamp.frozen());
        let (cfg, node, route) = (&*self.cfg, self.node, &self.route);
        let (prev, metrics) = (self.previous.as_ref(), &*self.wal.metrics);
        let prep = |g: &mut Group, idx: usize, mut w: Write| -> PrepRes {
            let err = |m: &str| Err(Box::new(Reply::Error(m.into())));
            let (r, s, now) = (&cfg.resources, w.chunk.shard, wall_ms());
            if w.received.abs_diff(now) > r.request_timeout_ms + r.max_clock_skew_ms {
                return err("write admission deadline");
            }
            let rt = [Some(route), prev]
                .into_iter()
                .flatten()
                .find(|o| o.revision() == w.epoch);
            let ok = !frozen && s < cfg.shard_count;
            let rt = rt.filter(|rt| ok && rt.owners(s).contains(&node));
            let (Some(rt), Some(cell)) = (rt, g.cells.get_mut(idx)) else {
                return err(STALE_WRITE);
            };
            let hint = rt.hint(s, node);
            let stale = !w.grant.fresh(now)
                || cell.damaged
                || !cell.machine.state.accepts(&w)
                || hint != w.handoff.is_some()
                || w.handoff.as_ref().is_some_and(|o| *o != rt.origins(s));
            if stale {
                return err(STALE_WRITE);
            }
            if hint {
                metrics.handoff_received.fetch_add(1, Relaxed);
            }
            if let Err(e) = cell.machine.admit(&w) {
                if matches!(e, Quota) {
                    return Err(Box::new(Reply::Quota));
                }
                return err(&e.to_string());
            }
            let at = w.received;
            let ok_idx = cell.repairing.is_none() && cfg.indexed_log;
            let live = cell.machine.live.get(&w.chunk.tenant).filter(|_| ok_idx);
            if indexed::referenced(&w.chunk) {
                let sz = w.chunk.payload.len();
                if let Some(l) = live.filter(|_| cfg.grouped_log) {
                    let (chunk, cat) = (Arc::make_mut(&mut w.chunk), l.db.catalog());
                    let ci = l.db.catalog_instance();
                    match g.labels.resolve(ci, chunk, &cat, &mut g.enc) {
                        Err(e) => return err(&e.to_string()),
                        Ok(true) => {
                            metrics.label_hits.fetch_add(1, Relaxed);
                            let saved = (chunk.logical as usize).saturating_sub(sz) as u64;
                            metrics.label_bytes_saved.fetch_add(saved, Relaxed);
                            return Ok(Command::Indexed { write: w, at });
                        }
                        Ok(false) => {}
                    }
                }
                metrics.label_misses.fetch_add(1, Relaxed);
                return err(indexed::MISS);
            }
            if let Some(l) = live {
                let lim = usize::from(cfg.grouped_log) * ((r.working_set_mib / 8).min(128) << 20);
                let (chunk, cat) = (Arc::make_mut(&mut w.chunk), l.db.catalog());
                let enc = g
                    .labels
                    .encode(l.db.catalog_instance(), chunk, &cat, &mut g.enc, lim);
                if enc.unwrap_or(false) {
                    return Ok(Command::Indexed { write: w, at });
                }
            }
            let ha = cell.tenants().get(&w.grant.tenant);
            let ha = ha.and_then(|p| p.record.tenant.ha.as_ref());
            if let Err(e) = super::routing::decode_for(&w.chunk, cfg.shard_count, ha) {
                return err(&e.to_string());
            }
            Ok(Command::Write { write: w, at })
        };
        let prepared = par_groups(&self.pool, &mut self.groups, by_g, true, |g, work| {
            let map = |(k, w): (usize, Write)| {
                let s = w.chunk.shard;
                (k, (s, prep(g, s as usize / gc, w)))
            };
            work.into_iter().map(map).collect::<Vec<_>>()
        });
        let (mut commands, mut errs) = (Vec::with_capacity(total), Vec::with_capacity(total));
        for (s, res) in scatter(total, prepared.into_iter().flatten())? {
            match res {
                Ok(cmd) => {
                    commands.push((s, cmd));
                    errs.push(None);
                }
                Err(r) => errs.push(Some(*r)),
            }
        }
        let (mut applied, mut iter) = (self.commit(commands)?.into_iter(), errs.into_iter());
        for (sender, len, _permit) in reqs {
            let next = |v: Option<Reply>| {
                v.map_or_else(|| applied.next().context("missing write reply"), Ok)
            };
            let batch: Result<Vec<_>> = iter.by_ref().take(len).map(next).collect();
            let _ = sender.send(Ok(Reply::Batch(batch?)));
        }
        Ok(())
    }

    fn rotate(&mut self, next: Option<Arc<Deployment>>) -> Result<Reply> {
        if let Some(cfg) = next {
            if cfg.digest == self.cfg.digest {
                return Ok(Reply::Done);
            }
            let clean = self.previous.is_none()
                && self.capture.is_none()
                && self.cells().all(|c| c.repairing.is_none());
            ensure!(clean, "finish previous route, backup or repair");
            let valid = cfg.generation == self.cfg.generation + 1
                && cfg.parent_digest == snapshot::name(&self.cfg.digest)
                && cfg.layout() == self.cfg.layout();
            ensure!(valid, "invalid live route parent");
            let route = cfg.route()?;
            self.wal.guard(&cfg)?;
            self.wal.route(&route)?;
            self.cfg = cfg;
            self.previous = Some(std::mem::replace(&mut self.route, route));
            self.retiring.clear();
            all_cells(&mut self.groups).for_each(|c| c.handoff_verified = None);
        } else {
            self.previous = None;
            self.schedule_retirement();
        }
        self.report()?;
        Ok(Reply::Done)
    }
    fn schedule_retirement(&mut self) {
        if self.route.pending.is_some() {
            return;
        }
        let rev = self.route.revision();
        let ret = |c: &Cell| {
            let s = c.machine.shard;
            (!self.owner(s, rev) && !c.machine.live.is_empty()).then_some(s)
        };
        self.retiring = self.cells().filter_map(ret).collect();
    }
    fn retire_one(&mut self) -> Result<()> {
        let Some(s) = self.retiring.pop_front() else {
            return Ok(());
        };
        if self.previous.is_some() || self.owner(s, self.route.revision()) {
            return Ok(());
        }
        let c = self.cell(s);
        if c.busy() || c.damaged || self.handle.view.has_active_slot(s) {
            self.retiring.push_back(s);
            return Ok(());
        }
        self.retire(s)
    }

    fn schema(&mut self, call: Call) -> Result<Reply> {
        let (tenant, delta) = match call {
            Call::PutMetadata {
                grant,
                order,
                values,
            } => {
                let (now, r) = (wall_ms(), &self.cfg.resources);
                let recs = self.handle.view.records.read();
                let rec = recs.get(&grant.tenant);
                let rec_ok = rec.is_some_and(|r| grant.permits(r, Action::Write));
                let ok = rec_ok
                    && grant.fresh(now)
                    && order.id.bytes() == grant.request
                    && order.received.abs_diff(now) <= r.request_timeout_ms + r.max_clock_skew_ms;
                ensure!(ok, "invalid metadata request");
                let map = values.into_iter().map(|(k, v)| (k, (order, v))).collect();
                (grant.tenant, Some(map))
            }
            Call::Schema { tenant } => (tenant, None),
            Call::MergeSchema { tenant, values } => (tenant, Some(values)),
            _ => bail!("invalid metadata operation"),
        };
        let (ver, mut rows) = self.wal.schema(tenant)?;
        let Some(changes) = delta else {
            return Ok(Reply::Schema(Box::new(rows)));
        };
        let open = self.capture.as_ref().is_none_or(|c| !c.stamp.frozen());
        ensure!(open, "backup fence");
        let changed = changes
            .iter()
            .any(|(k, (o, v))| rows.get(k).is_none_or(|(p, cur)| o > p && v != cur));
        if metadata::merge(&mut rows, changes)? {
            wire::check_metadata(&metadata::plain(&rows))?;
            let next = ver.checked_add(u64::from(changed));
            let next = next.context("metadata gen exhausted")?;
            self.wal.set_schema(tenant, next, &rows)?;
            self.install_schema(tenant, next, &rows)?;
        } else if ver != 0 {
            self.install_schema(tenant, ver, &rows)?;
        }
        Ok(Reply::Done)
    }
    fn install_schema(&mut self, tenant: TenantId, version: u64, rows: &Values) -> Result<()> {
        let patch = Patch::Metadata {
            tenant,
            version,
            values: metadata::plain(rows),
        };
        let ok = matches!(self.apply_patch(patch)?, Reply::Done);
        ensure!(ok, "metadata install failed");
        let mut desc = self.handle.view.descriptions.write();
        desc.insert(tenant, Arc::new(rows.clone()));
        Ok(())
    }

    fn respond(&mut self, req: Request) -> Result<()> {
        if matches!(&req.job, Job::Request(c) if matches!(**c, Call::OpenRead { .. } | Call::OpenVector { .. }))
        {
            self.open_read(req);
            return Ok(());
        }
        if Instant::now() >= req.until {
            let _ = req.reply.send(Err("operation deadline".into()));
            return Ok(());
        }
        let res = match req.job {
            Job::Request(c) => match *c {
                Call::Deletion { grant, .. } => {
                    self.respond_deletion(grant, req.reply);
                    return Ok(());
                }
                call => self.dispatch(call),
            },
            Job::Routing(next) => self.rotate(next),
            Job::Vacate => self.vacate(),
            Job::Archive(s, inc, op) => {
                let c = self.cell(s);
                let busy = self.capture.as_ref().is_some_and(reconcile::Capture::busy);
                if c.incarnation != inc || c.damaged || c.busy() || busy {
                    Ok(Reply::Error("archive source changed".into()))
                } else {
                    Ok(self.commit(vec![(s, Command::Archive(op))])?.remove(0))
                }
            }
        };
        if self.poisoned {
            bail!("volume requires recovery: {:?}", res.err());
        }
        let _ = req.reply.send(res.map_err(|e| format!("{e:#}")));
        Ok(())
    }

    pub fn run(mut self) -> Result<()> {
        let (mut pending, mut last_write) = (None, Tick::now());
        let (opens, results) = (self.opens.clone(), self.results.clone());
        'worker: while !self.handle.work.stopping.load(Relaxed) {
            if self.wal.flush_due() {
                let rx = self.wal_workers[0].run(Wal::flush_pending)?;
                self.wait_worker(rx)?;
            }
            results.try_iter().try_for_each(|r| self.finish(r))?;
            self.maintain()?;
            let idle = pending.is_none() && self.rx.is_empty();
            if idle && last_write.elapsed() >= Duration::from_millis(25) {
                self.wal.trim_idle()?;
            }
            for turn in 0..16 {
                if self.handle.work.stopping.load(Relaxed) {
                    break 'worker;
                }
                let wait = turn == 0 && self.maintenance_queue.is_empty();
                let timeout = Duration::from_millis(20 * u64::from(wait));
                let r = match pending.take().map(Ok).unwrap_or_else(|| {
                    crossbeam_channel::select! {
                        recv(self.rx) -> r => r.map_err(|_| RecvTimeoutError::Disconnected),
                        recv(self.opens) -> r => r.map_err(|_| RecvTimeoutError::Disconnected),
                        default(timeout) => Err(RecvTimeoutError::Timeout),
                    }
                }) {
                    Ok(r) => r,
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(_) => break 'worker,
                };
                if !is_write_batch(&r) {
                    self.respond(r)?;
                    continue;
                }
                let end = r.queued + Duration::from_micros(self.cfg.resources.commit_batch_us);
                let mut batch = vec![r];
                while batch.len() < 128 {
                    let rem = end.saturating_duration_since(Tick::now());
                    let other = if rem.is_zero() {
                        self.rx.try_recv().ok()
                    } else {
                        crossbeam_channel::select_biased! {
                            recv(self.rx) -> r => r.ok(),
                            recv(self.opens) -> r => { self.open_read(r?); continue; },
                            default(rem) => None,
                        }
                    };
                    let Some(other) = other else { break };
                    if !is_write_batch(&other) {
                        pending = Some(other);
                        break;
                    }
                    batch.push(other);
                }
                self.write(batch)?;
                last_write = Tick::now();
                opens.try_iter().take(32).for_each(|r| self.open_read(r));
            }
        }
        let drain = (|| -> Result<()> {
            self.wal.flush_pending()?;
            while self.cells().any(|c| c.cutting) {
                let r = self.results.recv()?;
                self.finish(r)?;
            }
            Ok(())
        })();
        self.cells()
            .flat_map(|c| c.machine.live.values())
            .for_each(|l| l.db.revoke_archive());
        self.handle
            .view
            .leases
            .lock()
            .values()
            .for_each(|l| l.close());
        self.handle
            .view
            .vectors
            .lock()
            .values()
            .for_each(|v| v.close());
        drain
    }
}

pub(super) fn restore(
    net: &Network,
    root: &Path,
    node: NodeId,
    b: &super::archive::Restore<'_>,
) -> Result<()> {
    let (cfg, d) = (&net.cfg, &b.catalog);
    let gc = shard_groups(cfg.shard_count);
    let (wal, _) = Wal::open(root, net, node, Mount::Initialize, gc)?;
    let images = Images::new(root, cfg.clone(), &cfg.node(node)?.id)?;
    wal.commission(&d.route, &d.records, node, false)?;
    for (&t, m) in b.descriptions.iter().filter(|(_, m)| !m.is_empty()) {
        wal.set_schema(t, 1, m)?;
    }
    for slot in 0..d.route.ring.slots {
        let mut m = images.empty(slot)?;
        let mk = |(&t, r): (&TenantId, &Record)| {
            let mut p = Partition::new(r.clone());
            p.metadata_version = u64::from(!b.descriptions[&t].is_empty());
            p.pending_metadata = b.descriptions.get(&t).map(|v| Arc::new(metadata::plain(v)));
            (t, p)
        };
        m.state.tenants = d.records.iter().map(mk).collect();
        if d.route.ring.owners(slot).contains(&node) {
            use crate::storage::object::transfer::install_scoped;
            let idx = cfg.indexed_log;
            for (&t, piece) in &b.manifest.slots[slot as usize] {
                let out = super::machine::tenant_path(m.ensure_work()?.path(), t);
                std::fs::create_dir_all(&out)?;
                let plain = metadata::plain(&b.descriptions[&t]);
                let scope = (b.manifest.source.as_str(), plain);
                let (part, eng) = (super::archive::part(b.root, slot, t), m.engine(t)?);
                let data = install_scoped(&part, piece, &eng, &out, true, idx, Some(scope))?;
                let p = m.state.tenants.get_mut(&t);
                let p = p.context("unknown restored tenant")?;
                (p.sealed_before, p.pending_metadata) = (data.sealed, None);
                m.open_one(t, data.orders)?;
            }
        }
        if !m.live.is_empty() || !b.descriptions.is_empty() {
            wal.publish(&images.save(&mut m, 1)?)?;
        }
    }
    wal.mark_origin(b.digest)?;
    Ok(())
}

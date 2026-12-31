//! One owner of each node's mutable dictionaries and local WAL. Readers
//! hold immutable snapshots. No network client is needed by the worker.
mod archive;
mod collection;
mod maintenance;
mod reconcile;
mod routing_window;
mod schema;
mod wal;

use super::{
    Deployment, Metrics, Network,
    config::{NodeId, Shard, VERSION},
    machine::{Lease, Machine, Partition},
    ring::Route,
    snapshot::Images,
    wire::{
        Answer, Call, Command, Health, Id, Image, Load, Open, Patch, Reply, STALE_WRITE, Ticket,
        Write,
    },
};
use crate::tenant::{TenantId, auth::Grant};
use anyhow::{Context, Result, bail, ensure};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering::Relaxed},
    time::{Duration, Instant as Tick},
};
use tokio::{
    sync::{OwnedSemaphorePermit, oneshot},
    time::{Instant, timeout_at},
};
use wal::Wal;

pub(super) struct View {
    pub clock: Arc<super::rpc::Clock>,
    leases: Mutex<BTreeMap<Id, Arc<Lease>>>,
    pub health: RwLock<Health>,
    pub descriptions: RwLock<BTreeMap<TenantId, Arc<super::metadata::Values>>>,
    pub records: RwLock<BTreeMap<TenantId, crate::tenant::Record>>,
}
impl View {
    pub fn lease_count(&self) -> usize {
        self.leases.lock().len()
    }
    pub fn lease(&self, t: &Ticket) -> Result<Arc<Lease>> {
        self.leases
            .lock()
            .get(&t.id)
            .filter(|v| v.ticket == *t && v.valid())
            .cloned()
            .context("expired or revoked read ticket")
    }
    pub fn close(&self, grant: Grant, tickets: &[Id]) {
        let mut leases = self.leases.lock();
        for id in tickets {
            if leases.get(id).is_some_and(|l| l.ticket.grant == grant)
                && let Some(l) = leases.remove(id)
            {
                l.close();
            }
        }
    }
    fn expire(&self) {
        self.leases.lock().retain(|_, v| v.valid());
    }
}
pub(super) enum Job {
    Request(Call),
    Routing(Option<Arc<Deployment>>),
    Vacate,
    Archive(Shard, u64, Box<crate::storage::object::Operation>),
}
pub(super) struct Request {
    pub job: Job,
    pub queued: Tick,
    pub until: Instant,
    pub reply: oneshot::Sender<Answer>,
    pub _permit: Option<OwnedSemaphorePermit>,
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
    // Gateway liveness observes the current applied prefix, exactly like
    // ordinary reads. Administrative Status calls are fences and
    // must retain their position behind previously submitted mutations.
    pub(super) async fn gateway_probe(
        &self,
        until: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        Self::enqueue(&self.opens, Call::Status, until, permit).await
    }
    pub async fn ask(
        &self,
        call: Call,
        until: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        // Ordinary reads can pin the last published prefix while an
        // overlapping write syncs. Keep administrative reads, exports and
        // all state transitions ordered on the owner queue.
        let queue = match &call {
            Call::OpenRead { parts, .. }
                if parts
                    .iter()
                    .all(|p| p.grant.action == crate::tenant::auth::Action::Read) =>
            {
                &self.opens
            }
            _ => &self.tx,
        };
        Self::enqueue(queue, call, until, permit).await
    }
    async fn enqueue(
        queue: &Sender<Request>,
        call: Call,
        until: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        let (reply, rx) = oneshot::channel();
        queue
            .try_send(Request {
                job: Job::Request(call),
                queued: Tick::now(),
                until,
                reply,
                _permit: Some(permit),
            })
            .map_err(|_| anyhow::anyhow!("volume queue full"))?;
        timeout_at(until, rx)
            .await
            .context("local operation deadline")??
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
    // A repair cut pins the local suffix and disables ID-only encoding.
    repairing: Option<reconcile::Pin>,
    recheck_until: Option<Tick>,
    incarnation: u64,
}
impl Cell {
    fn checkpoint(&self) -> u64 {
        self.image.as_ref().map_or(0, |i| i.index)
    }
    fn busy(&self) -> bool {
        self.cutting || self.repairing.is_some()
    }
    fn defer_maintenance(&self) -> bool {
        self.repairing.is_some() || self.recheck_until.is_some_and(|until| Tick::now() < until)
    }
    fn load(&self) -> Load {
        Load {
            head_bytes: self.machine.head_estimate as u64,
            series: self
                .machine
                .live
                .values()
                .map(|l| l.db.series() as u64)
                .sum(),
            points: self.machine.live.values().map(|l| l.db.points()).sum(),
            writes: self.writes,
            reads: self.reads,
            log_bytes: self.bytes,
            image_bytes: self.image.as_ref().map_or(0, |i| i.size),
            applied: self.applied,
            checkpoint: self.checkpoint(),
            // A zero point count alone says nothing about archived history,
            // a Delta boundary, or a damaged image awaiting recovery.
            empty_inventory: self.image.is_none()
                && self.machine.live.is_empty()
                && self
                    .machine
                    .state
                    .tenants
                    .values()
                    .all(|p| p.record.restoring.is_none())
                && !self.busy()
                && !self.damaged,
            retention_waiting: self.retention_waiting,
            blocked: self.machine.state.tenants.values().any(|p| p.blocked),
            damaged: self.damaged,
            range_watermarks: {
                let now = super::wall_ms();
                self.machine
                    .live
                    .iter()
                    .filter_map(|(&id, l)| l.db.snapshot(now).range_boundary().map(|b| (id, b)))
                    .collect()
            },
        }
    }
}
struct Entry {
    slot: Shard,
    index: u64,
    bytes: u64,
    command: Command,
}

type WalTask = Box<dyn FnOnce(&Wal) + Send + 'static>;

/// Dedicated fixed OS thread for WAL commits on one ShardGroup so S3/cold reads,
/// queries, and repair tasks in Tokio's global `spawn_blocking` pool can never starve WAL fsyncs.
struct WalWorker {
    tx: crossbeam_channel::Sender<WalTask>,
    handle: Option<std::thread::JoinHandle<()>>,
}
impl WalWorker {
    fn spawn(wal: Arc<Wal>, node: NodeId, gid: usize) -> Result<Self> {
        let (tx, rx) = crossbeam_channel::bounded::<WalTask>(8);
        let handle = std::thread::Builder::new()
            .name(format!("zm-wal-{node}-g{gid}"))
            .spawn(move || {
                while let Ok(task) = rx.recv() {
                    task(&wal);
                }
            })?;
        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }
    fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Wal) -> Result<T> + Send + 'static,
    ) -> Result<crossbeam_channel::Receiver<Result<T>>> {
        let (send, done) = crossbeam_channel::bounded(1);
        self.tx
            .send(Box::new(move |wal| {
                let _ = send.send(work(wal));
            }))
            .map_err(|_| anyhow::anyhow!("WAL worker stopped"))?;
        Ok(done)
    }
}
impl Drop for WalWorker {
    fn drop(&mut self) {
        // Replace sender with closed dummy so the OS thread exits cleanly on Drop.
        let (closed_tx, _) = crossbeam_channel::bounded(0);
        self.tx = closed_tx;
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn shard_groups(shard_count: Shard) -> usize {
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    ((shard_count as usize) / 4).clamp(1, cpus.min(8))
}

pub(super) struct Volume {
    cfg: Arc<Deployment>,
    node: NodeId,
    route: Route,
    previous: Option<Route>,
    retiring: VecDeque<Shard>,
    cells: Vec<Cell>,
    wal: Arc<Wal>,
    wal_workers: Vec<WalWorker>,
    handle: Handle,
    rx: Receiver<Request>,
    opens: Receiver<Request>,
    completed: Sender<maintenance::Finished>,
    results: Receiver<maintenance::Finished>,
    group_encoders: Vec<super::indexed::Encoder>,
    group_labels: Vec<super::indexed::labels::Cache>,
    failures: u64,
    poisoned: bool,
    tick: Tick,
    maintenance_queue: VecDeque<(Shard, TenantId)>,
    pending_purges: BTreeMap<TenantId, u64>,
    gc: bool,
    capture: Option<archive::Capture>,
    collection: collection::Collection,
    preparing: Arc<tokio::sync::Semaphore>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mount {
    Existing,
    Initialize,
    Recover,
}
impl Volume {
    pub fn open(root: &Path, net: &Network, node: NodeId, init: Mount) -> Result<Self> {
        let cfg = net.cfg.clone();
        ensure!(
            init == Mount::Existing || cfg.restore_from.is_none(),
            "restore the pinned backup before booting this volume"
        );
        let (wal, route) = Wal::open(root, net, node, init, shard_groups(cfg.shard_count))?;
        if let Some(pin) = &cfg.restore_from {
            ensure!(
                wal.origin()
                    .is_some_and(|o| super::snapshot::name(&o) == *pin),
                "volume does not match signed recovery digest"
            );
        }
        let images = Images::new(root, cfg.clone(), &net.id)?;
        let records = wal.records()?;
        let unverified = wal.damaged()?;
        let mut cells = Vec::with_capacity(cfg.shard_count as usize);
        let mut failures = 0;
        for slot in 0..cfg.shard_count {
            let (image, last) = wal.recover(slot)?;
            let empty = || -> Result<Machine> {
                let mut m = images.empty(slot)?;
                m.state.tenants = records
                    .iter()
                    .map(|(&id, r)| (id, Partition::new(r.clone())))
                    .collect();
                Ok(m)
            };
            let recover = || -> Result<(Machine, u64)> {
                let mut machine = if let Some(i) = &image {
                    images.load(i)?
                } else {
                    empty()?
                };
                let bytes =
                    wal.replay(slot, image.as_ref().map_or(0, |i| i.index), last, |cmd| {
                        machine.apply(cmd)?;
                        Ok(())
                    })?;
                Ok((machine, bytes))
            };
            let (machine, bytes, damaged) = match recover() {
                Ok((machine, bytes)) => (machine, bytes, unverified.contains(&slot)),
                Err(e) => {
                    // Never advertise an empty replacement as a valid copy.
                    tracing::error!(slot,error=%e,"quarantining unreadable local slot");
                    if !unverified.contains(&slot) {
                        wal.quarantine(slot)?;
                    }
                    failures += 1;
                    (empty()?, 0, true)
                }
            };
            cells.push(Cell {
                machine,
                image,
                applied: last,
                bytes,
                writes: 0,
                reads: 0,
                cutting: false,
                damaged,
                requested: false,
                verified_at: i64::MIN,
                handoff_verified: None,
                retention_waiting: false,
                repairing: None,
                recheck_until: None,
                incarnation: 0,
            });
        }
        let (tx, rx) = crossbeam_channel::bounded(2048);
        let (open_tx, opens) = crossbeam_channel::bounded(2048);
        let (completed, results) = crossbeam_channel::unbounded();
        let view = Arc::new(View {
            clock: net.clock.clone(),
            records: Default::default(),
            descriptions: Default::default(),
            leases: Mutex::default(),
            health: RwLock::default(),
        });
        let work = reconcile::Transfers::open(root)?;
        let handle = Handle {
            tx,
            opens: open_tx,
            view,
            images,
            work,
        };
        let group_count = wal.group_count();
        let wal = Arc::new(wal);
        let mut wal_workers = Vec::with_capacity(group_count);
        let mut group_encoders = Vec::with_capacity(group_count);
        let mut group_labels = Vec::with_capacity(group_count);
        for gid in 0..group_count {
            wal_workers.push(WalWorker::spawn(wal.clone(), node, gid)?);
            group_encoders.push(Default::default());
            group_labels.push(Default::default());
        }
        let mut this = Self {
            cfg,
            node,
            route,
            previous: net
                .publication
                .get()
                .map(|p| p.previous_route())
                .transpose()?
                .flatten(),
            retiring: Default::default(),
            cells,
            wal,
            wal_workers,
            rx,
            opens,
            handle,
            completed,
            results,
            group_encoders,
            group_labels,
            failures,
            poisoned: false,
            tick: Tick::now(),
            maintenance_queue: VecDeque::new(),
            pending_purges: Default::default(),
            gc: true,
            capture: None,
            collection: Default::default(),
            preparing: Arc::new(tokio::sync::Semaphore::new(group_count.clamp(2, 4))),
        };
        this.refresh_records();
        this.wal.guard(&this.cfg)?;
        let next = net.catalog.route.clone();
        let advancing = this.route.revision() != next.revision();
        if advancing {
            this.apply_patch(Patch::Route(next))?;
        }
        for (&tenant, record) in &net.catalog.records {
            let actual = this.handle.view.records.read().get(&tenant).cloned();
            if record.purging() {
                this.pending_purges.insert(tenant, record.auth_epoch);
                this.wal.set_schema(tenant, 0, &Default::default())?;
            }
            if actual
                .as_ref()
                .is_some_and(|r| r.tenant.state == crate::tenant::State::Purged)
            {
                ensure!(
                    record.purge_started_at.is_some(),
                    "purged ID cannot be reused"
                );
                continue;
            }
            ensure!(
                matches!(
                    this.apply_patch(Patch::Record(Box::new(record.clone())))?,
                    Reply::Done
                ),
                "tenant {tenant} rejected configuration barrier"
            );
            this.refresh_records();
            if record.tenant.state.readable() {
                let (version, rows) = this.wal.schema(tenant)?;
                if version > 0 {
                    this.install_schema(tenant, version, &rows)?;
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
    fn refresh_records(&self) {
        *self.handle.view.records.write() = self
            .cells
            .iter()
            .find(|c| !c.damaged)
            .map(|c| {
                c.machine
                    .state
                    .tenants
                    .iter()
                    .map(|(&id, p)| (id, p.record.clone()))
                    .collect()
            })
            .unwrap_or_default();
    }
    fn report(&self) -> Result<Health> {
        let path = &self.wal.root.path;
        let slots = self
            .cells
            .iter()
            .filter(|c| {
                self.route.owners(c.machine.shard).contains(&self.node)
                    || self
                        .previous
                        .as_ref()
                        .is_some_and(|old| old.owners(c.machine.shard).contains(&self.node))
                    || c.damaged
                    || !c.machine.live.is_empty()
            })
            .map(|c| (c.machine.shard, c.load()))
            .collect::<BTreeMap<_, _>>();
        let used = slots
            .values()
            .map(|l| l.image_bytes + l.log_bytes + l.head_bytes)
            .sum::<u64>();
        let capacity = self
            .cfg
            .node(self.node)?
            .capacity_bytes
            .unwrap_or_else(|| used.saturating_add(fs2::available_space(path).unwrap_or(0)));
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
            checkpointing: self.cells.iter().filter(|c| c.cutting).count(),
            memory: self.handle.images.shared_bytes() as u64
                + self
                    .cells
                    .iter()
                    .map(|c| c.machine.head_estimate as u64)
                    .sum::<u64>(),
        };
        *self.handle.view.health.write() = health.clone();
        Ok(health)
    }
    fn owner(&self, s: Shard, revision: u64) -> bool {
        s < self.cfg.shard_count
            && self
                .window(revision)
                .is_some_and(|route| route.owners(s).contains(&self.node))
    }
    fn open_read(&mut self, request: Request) {
        let Request {
            job,
            reply,
            until,
            _permit,
            ..
        } = request;
        if reply.is_closed() {
            return;
        }
        let result = if Instant::now() >= until {
            Err("operation deadline".into())
        } else {
            match job {
                Job::Request(Call::OpenRead { parts, now }) => self.read(parts, now),
                Job::Request(Call::Status) => self.report().map(|h| Reply::Status(Box::new(h))),
                _ => unreachable!(),
            }
            .map_err(|e| format!("{e:#}"))
        };
        // Cancellation may have run the RPC guard before the owner inserted
        // these leases. Only remove tickets that this open actually created.
        if let Err(Ok(Reply::Batch(records))) = reply.send(result) {
            for record in records {
                if let Reply::Ticket(ticket) = record {
                    self.handle.view.close(ticket.grant, &[ticket.id]);
                }
            }
        }
    }
    fn read(&mut self, parts: Vec<Open>, now: i64) -> Result<Reply> {
        let max = self.cells.len() * (self.cfg.resources.query_concurrency + 2) * 8;
        let mut leases = self.handle.view.leases.lock();
        ensure!(leases.len() + parts.len() <= max, "snapshot lease capacity");
        let mut replies = Vec::with_capacity(parts.len());
        for part in parts {
            if !self.owner(part.shard, part.epoch) || leases.contains_key(&part.id) {
                replies.push(Reply::Error("stale placement or ticket collision".into()));
                continue;
            }
            let c = &mut self.cells[part.shard as usize];
            if c.damaged
                || c.machine
                    .state
                    .tenants
                    .get(&part.grant.tenant)
                    .is_none_or(|p| p.record.policy_version != part.policy)
            {
                replies.push(Reply::Error(
                    "slot unavailable or metadata version changed".into(),
                ));
                continue;
            }
            match c
                .machine
                .lease(part.epoch, c.applied, now, part.id, part.grant)
            {
                Ok(None) => {
                    c.reads += 1;
                    replies.push(Reply::Empty {
                        id: part.id,
                        shard: part.shard,
                    });
                }
                Ok(Some(lease)) => {
                    c.reads += 1;
                    replies.push(Reply::Ticket(lease.ticket.clone()));
                    leases.insert(part.id, Arc::new(lease));
                }
                Err(e) => replies.push(Reply::Error(e.to_string())),
            }
        }
        Ok(Reply::Batch(replies))
    }
    #[allow(clippy::too_many_arguments)]
    fn prepare_in(
        cfg: &Deployment,
        node: NodeId,
        route: &Route,
        previous: Option<&Route>,
        frozen: bool,
        metrics: &Metrics,
        cell: &mut Cell,
        encoder: &mut super::indexed::Encoder,
        labels: &mut super::indexed::labels::Cache,
        mut write: Write,
    ) -> std::result::Result<Command, Box<Reply>> {
        // Recheck after the writer queue. Repair's retention horizon assumes
        // this bound at application, not just at RPC admission.
        let r = &cfg.resources;
        if write.received.abs_diff(super::wall_ms()) > r.request_timeout_ms + r.max_clock_skew_ms {
            return Err(Box::new(Reply::Error("write admission deadline".into())));
        }
        if frozen {
            return Err(Box::new(Reply::Error(STALE_WRITE.into())));
        }
        let s = write.chunk.shard;
        let window = if route.revision() == write.epoch {
            Some(route)
        } else {
            previous.filter(|old| old.revision() == write.epoch)
        };
        let Some(routing) = window.filter(|rt| s < cfg.shard_count && rt.owners(s).contains(&node))
        else {
            return Err(Box::new(Reply::Error(STALE_WRITE.into())));
        };
        if !write.grant.fresh(super::wall_ms()) {
            return Err(Box::new(Reply::Error(STALE_WRITE.into())));
        }
        let hint = routing.hint(s, node);
        if hint != write.handoff.is_some()
            || write
                .handoff
                .as_ref()
                .is_some_and(|owners| *owners != routing.origins(s))
        {
            return Err(Box::new(Reply::Error(STALE_WRITE.into())));
        }
        if hint {
            metrics.handoff_received.fetch_add(1, Relaxed);
        }
        if cell.damaged || !cell.machine.state.accepts(&write) {
            return Err(Box::new(Reply::Error(STALE_WRITE.into())));
        }
        if let Err(e) = cell.machine.admit(&write) {
            return Err(Box::new(match e {
                crate::storage::WriteError::Quota => Reply::Quota,
                _ => Reply::Error(e.to_string()),
            }));
        }
        let at = write.received;
        let live = cell
            .machine
            .live
            .get(&write.chunk.tenant)
            .filter(|_| cell.repairing.is_none() && cfg.indexed_log);
        if super::indexed::labels::referenced(&write.chunk) {
            let size = write.chunk.payload.len();
            if cfg.grouped_log
                && let Some(l) = live
            {
                match labels.resolve(
                    l.db.catalog_instance(),
                    &mut write.chunk,
                    &l.db.catalog(),
                    encoder,
                ) {
                    Err(e) => return Err(Box::new(Reply::Error(e.to_string()))),
                    Ok(true) => {
                        metrics.label_hits.fetch_add(1, Relaxed);
                        metrics.label_bytes_saved.fetch_add(
                            (write.chunk.logical as usize).saturating_sub(size) as u64,
                            Relaxed,
                        );
                        return Ok(Command::Indexed { write, at });
                    }
                    Ok(false) => {}
                }
            }
            metrics.label_misses.fetch_add(1, Relaxed);
            return Err(Box::new(Reply::Error(super::indexed::labels::MISS.into())));
        }
        if let Some(l) = live {
            let limit = if cfg.grouped_log {
                (r.working_set_mib / 8).min(128) << 20
            } else {
                0
            };
            if labels
                .encode(
                    l.db.catalog_instance(),
                    &mut write.chunk,
                    &l.db.catalog(),
                    encoder,
                    limit,
                )
                .unwrap_or(false)
            {
                return Ok(Command::Indexed { write, at });
            }
        }
        if let Err(e) = super::routing::decode_for(
            &write.chunk,
            cfg.shard_count,
            cell.machine
                .state
                .tenants
                .get(&write.grant.tenant)
                .and_then(|p| p.record.tenant.ha.as_ref()),
        ) {
            return Err(Box::new(Reply::Error(e.to_string())));
        }
        Ok(Command::Write { write, at })
    }
    fn persist(&mut self, mut entries: Vec<Entry>) -> Result<Vec<Entry>> {
        if !entries
            .iter()
            .all(|e| matches!(&e.command, Command::Write { .. } | Command::Indexed { .. }))
        {
            self.wal.append(&mut entries)?;
            return Ok(entries);
        }
        let first_gid = self.wal.group_of(entries[0].slot);
        if entries
            .iter()
            .all(|e| self.wal.group_of(e.slot) == first_gid)
        {
            return self.journal_group(first_gid, move |wal| {
                wal.append_group(first_gid, &mut entries)?;
                Ok(entries)
            });
        }
        // Multi-group sample write: persist each ShardGroup in parallel on its own
        // dedicated WalWorker OS thread while concurrently servicing `self.opens`!
        let mut by_group: BTreeMap<usize, Vec<(usize, Entry)>> = BTreeMap::new();
        for (idx, e) in entries.into_iter().enumerate() {
            by_group
                .entry(self.wal.group_of(e.slot))
                .or_default()
                .push((idx, e));
        }
        let total = by_group.values().map(Vec::len).sum();
        let mut handles = Vec::with_capacity(by_group.len());
        for (gid, items) in by_group {
            let (idxs, mut sub): (Vec<usize>, Vec<Entry>) = items.into_iter().unzip();
            let rx = self.wal_workers[gid].run(move |wal| {
                wal.append_group(gid, &mut sub)?;
                Ok((idxs, sub))
            })?;
            handles.push(rx);
        }
        let mut out: Vec<Option<Entry>> = (0..total).map(|_| None).collect();
        for rx in handles {
            let (idxs, sub) = loop {
                crossbeam_channel::select_biased! {
                    recv(rx) -> result => break result.context("journal worker stopped")??,
                    recv(self.opens) -> request => self.open_read(request?),
                }
            };
            for (idx, e) in idxs.into_iter().zip(sub) {
                out[idx] = Some(e);
            }
        }
        Ok(out.into_iter().map(Option::unwrap).collect())
    }
    fn journal_group<T: Send + 'static>(
        &mut self,
        gid: usize,
        work: impl FnOnce(&Wal) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let done = self.wal_workers[gid].run(work)?;
        loop {
            crossbeam_channel::select_biased! {
                recv(done) -> result => return result.context("journal worker stopped")?,
                recv(self.opens) -> request => self.open_read(request?),
            }
        }
    }
    // Keep the last applied prefix available to ordinary reads and probes
    // during either type of WAL barrier. Runs on a dedicated OS writer thread
    // (isolated from Tokio's global blocking pool). No second mutation starts
    // until the WAL worker completes. Only the owner advances applied.
    fn journal<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&Wal) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.journal_group(0, work)
    }
    fn commit(&mut self, commands: Vec<(Shard, Command)>) -> Result<Vec<Reply>> {
        if commands.is_empty() {
            return Ok(vec![]);
        }
        let mut entries = Vec::with_capacity(commands.len());
        let mut next = BTreeMap::new();
        for (slot, command) in commands {
            let n = next
                .entry(slot)
                .or_insert(self.cells[slot as usize].applied);
            *n += 1;
            entries.push(Entry {
                slot,
                index: *n,
                command,
                bytes: 0,
            });
        }
        // After any uncertain I/O error the process must recover its own
        // durable prefix before admitting another operation.
        self.poisoned = true;
        let start = Tick::now();
        let entries = self.persist(entries)?;
        let persisted = start.elapsed();

        // Check whether entries span multiple ShardGroups (only pure sample writes
        // run parallel multi-core `machine.apply` across disjoint groups).
        let group_count = self.wal.group_count();
        let mut touched_groups = 0u64;
        let mut pure_samples = true;
        for e in &entries {
            let gid = self.wal.group_of(e.slot);
            if gid < 64 {
                touched_groups |= 1u64 << gid;
            }
            if !matches!(&e.command, Command::Write { .. } | Command::Indexed { .. }) {
                pure_samples = false;
            }
        }
        let out = if group_count > 1 && pure_samples && touched_groups.count_ones() > 1 {
            let mut by_group: Vec<Vec<(usize, Entry)>> =
                (0..group_count).map(|_| Vec::new()).collect();
            let total = entries.len();
            for (idx, e) in entries.into_iter().enumerate() {
                by_group[self.wal.group_of(e.slot)].push((idx, e));
            }
            let mut cell_buckets: Vec<Vec<(Shard, &mut Cell)>> =
                (0..group_count).map(|_| Vec::new()).collect();
            for (slot, cell) in self.cells.iter_mut().enumerate() {
                cell_buckets[slot % group_count].push((slot as Shard, cell));
            }
            let metrics = &self.wal.metrics;
            let results: Vec<Result<Vec<(usize, Reply)>>> = std::thread::scope(|scope| {
                let mut threads = Vec::new();
                for (bucket, work) in cell_buckets.into_iter().zip(by_group) {
                    if work.is_empty() {
                        continue;
                    }
                    threads.push(scope.spawn(move || -> Result<Vec<(usize, Reply)>> {
                        let mut map: hashbrown::HashMap<Shard, &mut Cell> =
                            bucket.into_iter().collect();
                        let mut local_out = Vec::with_capacity(work.len());
                        for (idx, e) in work {
                            let c = map.get_mut(&e.slot).expect("slot in group");
                            let handoff = matches!(
                                &e.command,
                                Command::Write { write, .. } | Command::Indexed { write, .. }
                                    if write.handoff.is_some()
                            );
                            let r = c.machine.apply(e.command)?;
                            if let Reply::Written(v) = &r {
                                c.writes += v.inserted as u64;
                                if handoff && v.inserted + v.duplicate > 0 {
                                    metrics.handoff_committed.fetch_add(1, Relaxed);
                                }
                            }
                            c.applied = e.index;
                            c.bytes += e.bytes;
                            local_out.push((idx, r));
                        }
                        Ok(local_out)
                    }));
                }
                threads
                    .into_iter()
                    .map(|t| {
                        t.join()
                            .map_err(|_| anyhow::anyhow!("ShardGroup apply panicked"))?
                    })
                    .collect()
            });
            let mut merged: Vec<Option<Reply>> = (0..total).map(|_| None).collect();
            for res in results {
                for (idx, r) in res? {
                    merged[idx] = Some(r);
                }
            }
            merged.into_iter().map(Option::unwrap).collect()
        } else {
            let mut out = Vec::with_capacity(entries.len());
            for e in entries {
                let gid = self.wal.group_of(e.slot);
                let c = &mut self.cells[e.slot as usize];
                match &e.command {
                    Command::ClearTenant { tenant, .. } => self.group_labels[gid].clear(*tenant),
                    Command::Barrier(next) => self.group_labels[gid].clear(next.id()),
                    _ => {}
                }
                if matches!(
                    &e.command,
                    Command::Barrier(_) | Command::ClearTenant { .. }
                ) {
                    c.verified_at = i64::MIN;
                }
                let maintenance = match &e.command {
                    Command::Maintenance { tenant, .. } => Some(*tenant),
                    _ => None,
                };
                let handoff = matches!(&e.command,
                    Command::Write { write, .. } | Command::Indexed { write, .. }
                        if write.handoff.is_some());
                let r = c.machine.apply(e.command)?;
                if let Some(id) = maintenance
                    && c.machine.state.tenants.get(&id).is_some_and(|t| t.blocked)
                {
                    self.wal.metrics.rollups_blocked.fetch_add(1, Relaxed);
                }
                if let Reply::Written(v) = &r {
                    c.writes += v.inserted as u64;
                    if handoff && v.inserted + v.duplicate > 0 {
                        self.wal.metrics.handoff_committed.fetch_add(1, Relaxed);
                    }
                }
                out.push(r);
                c.applied = e.index;
                c.bytes += e.bytes;
            }
            out
        };
        self.poisoned = false;
        let elapsed = start.elapsed();
        if elapsed >= Duration::from_millis(50) {
            tracing::debug!(
                entries = out.len(),
                persist_ms = persisted.as_millis(),
                apply_ms = (elapsed - persisted).as_millis(),
                "slow journal barrier"
            );
        }
        Ok(out)
    }
    fn write(&mut self, batch: Vec<Request>) -> Result<()> {
        let group_count = self.wal.group_count();
        let mut live_reqs = Vec::with_capacity(batch.len());
        let mut total_items = 0usize;
        let mut touched_groups = 0u64;
        for request in batch {
            let Request {
                job,
                until,
                reply,
                _permit,
                ..
            } = request;
            let Job::Request(Call::WriteBatch(items)) = job else {
                unreachable!()
            };
            if Instant::now() >= until {
                let _ = reply.send(Err("write expired before WAL".into()));
                continue;
            }
            for w in &items {
                let gid = self.wal.group_of(w.chunk.shard);
                if gid < 64 {
                    touched_groups |= 1u64 << gid;
                }
            }
            total_items += items.len();
            live_reqs.push((reply, items, _permit));
        }
        if live_reqs.is_empty() {
            return Ok(());
        }
        let frozen = self.capture.as_ref().is_some_and(|c| c.stamp.frozen());
        let mut commands = Vec::with_capacity(total_items);
        let mut results = Vec::with_capacity(live_reqs.len());

        if group_count > 1 && touched_groups.count_ones() > 1 {
            // Multi-core parallel ShardGroup prepare (label encoding, decoding, admission)!
            let mut by_group: Vec<Vec<(usize, usize, Write)>> =
                (0..group_count).map(|_| Vec::new()).collect();
            let mut slots_per_req = Vec::with_capacity(live_reqs.len());
            for (r_idx, (reply, items, permit)) in live_reqs.into_iter().enumerate() {
                let len = items.len();
                for (i_idx, w) in items.into_iter().enumerate() {
                    let gid = self.wal.group_of(w.chunk.shard);
                    by_group[gid].push((r_idx, i_idx, w));
                }
                slots_per_req.push((reply, (0..len).map(|_| None).collect::<Vec<_>>(), permit));
            }
            let mut cell_buckets: Vec<Vec<(Shard, &mut Cell)>> =
                (0..group_count).map(|_| Vec::new()).collect();
            for (slot, cell) in self.cells.iter_mut().enumerate() {
                cell_buckets[slot % group_count].push((slot as Shard, cell));
            }
            let cfg = &*self.cfg;
            let node = self.node;
            let route = &self.route;
            let previous = self.previous.as_ref();
            let metrics = &*self.wal.metrics;
            type PrepResult = std::result::Result<Command, Box<Reply>>;
            type PrepRow = (usize, usize, Shard, PrepResult);
            type OrderedRow = Option<(Shard, PrepResult)>;
            let prepared: Vec<Vec<PrepRow>> = std::thread::scope(|scope| {
                let mut threads = Vec::new();
                for (((bucket, encoder), labels), work) in cell_buckets
                    .into_iter()
                    .zip(self.group_encoders.iter_mut())
                    .zip(self.group_labels.iter_mut())
                    .zip(by_group)
                {
                    if work.is_empty() {
                        continue;
                    }
                    threads.push(scope.spawn(move || {
                        let mut map: hashbrown::HashMap<Shard, &mut Cell> =
                            bucket.into_iter().collect();
                        let mut out = Vec::with_capacity(work.len());
                        for (r_idx, i_idx, w) in work {
                            let s = w.chunk.shard;
                            let res = if let Some(cell) = map.get_mut(&s) {
                                Self::prepare_in(
                                    cfg, node, route, previous, frozen, metrics, cell, encoder,
                                    labels, w,
                                )
                            } else {
                                Err(Box::new(Reply::Error(STALE_WRITE.into())))
                            };
                            out.push((r_idx, i_idx, s, res));
                        }
                        out
                    }));
                }
                threads
                    .into_iter()
                    .map(|t| t.join().expect("ShardGroup prepare panicked"))
                    .collect()
            });
            let mut ordered: Vec<Vec<OrderedRow>> = slots_per_req
                .iter()
                .map(|(_, r, _)| (0..r.len()).map(|_| None).collect())
                .collect();
            for group_res in prepared {
                for (r_idx, i_idx, s, res) in group_res {
                    ordered[r_idx][i_idx] = Some((s, res));
                }
            }
            for ((reply, mut replies, permit), items) in slots_per_req.into_iter().zip(ordered) {
                for (i_idx, item) in items.into_iter().enumerate() {
                    let (s, res) = item.unwrap();
                    match res {
                        Ok(cmd) => commands.push((s, cmd)),
                        Err(r) => replies[i_idx] = Some(*r),
                    }
                }
                results.push((reply, replies, permit));
            }
        } else {
            for (reply, items, _permit) in live_reqs {
                let mut replies = Vec::with_capacity(items.len());
                for w in items {
                    let s = w.chunk.shard;
                    let gid = self.wal.group_of(s);
                    let res = if let Some(cell) = self.cells.get_mut(s as usize) {
                        Self::prepare_in(
                            &self.cfg,
                            self.node,
                            &self.route,
                            self.previous.as_ref(),
                            frozen,
                            &self.wal.metrics,
                            cell,
                            &mut self.group_encoders[gid],
                            &mut self.group_labels[gid],
                            w,
                        )
                    } else {
                        Err(Box::new(Reply::Error(STALE_WRITE.into())))
                    };
                    match res {
                        Ok(cmd) => {
                            commands.push((s, cmd));
                            replies.push(None);
                        }
                        Err(r) => replies.push(Some(*r)),
                    }
                }
                results.push((reply, replies, _permit));
            }
        }
        let mut applied = self.commit(commands)?.into_iter();
        for (sender, results, _permit) in results {
            let reply = results
                .into_iter()
                .map(|v| v.unwrap_or_else(|| applied.next().unwrap()))
                .collect();
            let _ = sender.send(Ok(Reply::Batch(reply)));
        }
        Ok(())
    }
    fn respond(&mut self, request: Request) -> Result<()> {
        if matches!(request.job, Job::Request(Call::OpenRead { .. })) {
            self.open_read(request);
            return Ok(());
        }
        let Request {
            job,
            until,
            reply,
            _permit,
            ..
        } = request;
        if Instant::now() >= until {
            let _ = reply.send(Err("operation deadline".into()));
            return Ok(());
        }
        let result = match job {
            Job::Request(call) => self.dispatch(call),
            Job::Routing(next) => self.rotate(next),
            Job::Vacate => self.vacate(),
            Job::Archive(s, generation, op) => {
                let c = &self.cells[s as usize];
                if c.incarnation != generation
                    || c.damaged
                    || c.busy()
                    || self.capture.as_ref().is_some_and(archive::Capture::busy)
                {
                    Ok(Reply::Error("archive source changed".into()))
                } else {
                    self.commit(vec![(s, Command::Archive(op))])
                        .map(|mut v| v.remove(0))
                }
            }
        };
        if self.poisoned {
            bail!("volume requires recovery: {:?}", result.err());
        }
        let _ = reply.send(result.map_err(|e| format!("{e:#}")));
        Ok(())
    }
    pub fn run(mut self) -> Result<()> {
        let mut pending = None;
        let mut last_write = Tick::now();
        'worker: while !self.handle.work.stopping.load(Relaxed) {
            if self.wal.flush_due() {
                self.journal(Wal::flush_pending)?;
            }
            while let Ok(result) = self.results.try_recv() {
                self.finish(result)?;
            }
            self.maintain()?;
            if pending.is_none()
                && self.rx.is_empty()
                && last_write.elapsed() >= Duration::from_millis(25)
            {
                self.wal.trim_idle()?;
            }
            // Give queued reads and writes a turn between maintenance
            // commands. Drain a bounded burst to keep checkpoints moving.
            for turn in 0..16 {
                if self.handle.work.stopping.load(Relaxed) {
                    break 'worker;
                }
                let timeout = if turn == 0 && self.maintenance_queue.is_empty() {
                    Duration::from_millis(20)
                } else {
                    Duration::ZERO
                };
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
                if !matches!(r.job, Job::Request(Call::WriteBatch(_))) {
                    self.respond(r)?;
                    continue;
                }
                // Waiting behind the previous fsync already coalesces writes.
                // Charge that time to the oldest request's batching budget.
                let end = r.queued + Duration::from_micros(self.cfg.resources.commit_batch_us);
                let mut batch = vec![r];
                while batch.len() < 128 {
                    let remaining = end.saturating_duration_since(Tick::now());
                    let other = if remaining.is_zero() {
                        self.rx.try_recv().ok()
                    } else {
                        crossbeam_channel::select_biased! {
                            recv(self.rx) -> r => r.ok(),
                            recv(self.opens) -> r => {
                                self.open_read(r?);
                                continue;
                            },
                            default(remaining) => None,
                        }
                    };
                    let Some(other) = other else { break };
                    if !matches!(other.job, Job::Request(Call::WriteBatch(_))) {
                        pending = Some(other);
                        break;
                    }
                    batch.push(other);
                }
                self.write(batch)?;
                last_write = Tick::now();
                // Don't force already queued probes to win a random select
                // against another full burst of new series registrations.
                for _ in 0..32 {
                    let Ok(request) = self.opens.try_recv() else {
                        break;
                    };
                    self.open_read(request);
                }
            }
        }
        self.wal.flush_pending()?;
        while self.cells.iter().any(|c| c.cutting) {
            let result = self.results.recv()?;
            self.finish(result)?;
        }
        for c in &self.cells {
            for l in c.machine.live.values() {
                l.db.revoke_archive();
            }
        }
        for lease in self.handle.view.leases.lock().values() {
            lease.close();
        }
        Ok(())
    }
}

pub(super) fn restore(
    net: &Network,
    root: &Path,
    node: NodeId,
    backup: &super::archive::Restore<'_>,
) -> Result<()> {
    use super::machine::tenant_path;
    let cfg = &net.cfg;
    let d = &backup.catalog;
    let (wal, _) = Wal::open(
        root,
        net,
        node,
        Mount::Initialize,
        shard_groups(cfg.shard_count),
    )?;
    let images = Images::new(root, cfg.clone(), &cfg.node(node)?.id)?;
    wal.commission(&d.route, &d.records, node, false)?;
    for (&t, m) in &backup.descriptions {
        if !m.is_empty() {
            wal.set_schema(t, 1, m)?;
        }
    }
    for slot in 0..d.route.ring.slots {
        let mut machine = images.empty(slot)?;
        machine.state.tenants.clear();
        for (&t, r) in &d.records {
            let mut p = Partition::new(r.clone());
            p.metadata_version = u64::from(!backup.descriptions[&t].is_empty());
            p.pending_metadata = backup
                .descriptions
                .get(&t)
                .map(|v| Arc::new(super::metadata::plain(v)));
            machine.state.tenants.insert(t, p);
        }
        if d.route.ring.owners(slot).contains(&node) {
            for (&t, piece) in &backup.manifest.slots[slot as usize] {
                let src = super::archive::part(backup.root, slot, t);
                let out = tenant_path(machine.ensure_work()?.path(), t);
                std::fs::create_dir_all(&out)?;
                let cfg = machine.engine(t)?;
                let metadata = super::metadata::plain(&backup.descriptions[&t]);
                let data = crate::storage::object::transfer::install_scoped(
                    &src,
                    piece,
                    &cfg,
                    &out,
                    true,
                    net.cfg.indexed_log,
                    Some((&backup.manifest.source, metadata)),
                )?;
                let partition = machine.state.tenants.get_mut(&t).unwrap();
                partition.sealed_before = data.sealed;
                partition.pending_metadata = None;
                machine.open_one(t, data.orders)?;
            }
        }
        // Even unowned slots need the current dictionaries and epochs on
        // subsequent addition to an independently rebalanced ring.
        if !machine.live.is_empty() || !backup.descriptions.is_empty() {
            let image = images.save(&mut machine, 1)?;
            wal.publish(&image)?;
        }
    }
    wal.mark_origin(backup.digest)?;
    Ok(())
}

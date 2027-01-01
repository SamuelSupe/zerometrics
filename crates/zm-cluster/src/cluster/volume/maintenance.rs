//! Checkpoints, non-starving snapshot GC (Bugs #3 & #5), async GDPR purge & detached GC (Bugs #4 & #15a).
use super::*;
use crate::cluster::wire::Digest;
use crate::storage::object::{Operation, Publisher};
use crate::tenant::State;
use std::ops::Bound;
use tokio::time::timeout;

struct LocalPublisher(Sender<Request>, Shard, u64);
impl Publisher for LocalPublisher {
    fn submit(&self, op: Operation) -> Result<bool> {
        let (reply, rx) = oneshot::channel();
        let until = Instant::now() + Duration::from_secs(10);
        let req = Request::new(
            Job::Archive(self.1, self.2, Box::new(op)),
            until,
            reply,
            None,
        );
        ensure!(self.0.try_send(req).is_ok(), "local publication queue full");
        match tokio::runtime::Handle::current().block_on(timeout_at(until, rx))?? {
            Ok(Reply::Done) => Ok(true),
            Ok(Reply::Error(_)) => Ok(false),
            _ => bail!("local archive commit unavailable"),
        }
    }
}

pub(super) struct Finished(Shard, u64, Result<Image>, snapshot::PinGuard);
pub(crate) enum PurgeCheck {
    InFlight(Receiver<Result<BTreeSet<String>>>),
    Done {
        at: Tick,
        blockers: BTreeSet<String>,
    },
}
#[derive(Default)]
pub(super) struct Collection {
    in_flight: Option<Receiver<Vec<Digest>>>,
    after: Option<Digest>,
}
type ReaperTask = (crate::storage::Snapshot, crate::tenant::Record);
type PurgeScan = (BTreeSet<String>, Vec<(Shard, Command)>, Vec<ReaperTask>);
type CheckMap = BTreeMap<(TenantId, u64), PurgeCheck>;

pub(crate) fn poll_purge_check(
    checks: &mut CheckMap,
    key: (TenantId, u64),
    blockers: &mut BTreeSet<String>,
    spawn: impl FnOnce(Sender<Result<BTreeSet<String>>>),
) -> Result<()> {
    use PurgeCheck::*;
    use crossbeam_channel::TryRecvError::*;
    if let Some(Done { at, blockers: b }) = checks.get(&key)
        && at.elapsed() < Duration::from_secs(2)
    {
        blockers.extend(b.iter().cloned());
        return Ok(());
    }
    if let Some(InFlight(rx)) = checks.remove(&key) {
        match rx.try_recv() {
            Ok(Ok(b)) => {
                if b.is_empty() {
                    let done = Done {
                        at: Tick::now(),
                        blockers: BTreeSet::new(),
                    };
                    checks.insert(key, done);
                }
                blockers.extend(b);
                return Ok(());
            }
            Ok(Err(e)) => return Err(e),
            Err(Empty) => {
                checks.insert(key, InFlight(rx));
                blockers.insert("remote_reclamation".into());
                return Ok(());
            }
            Err(Disconnected) => {}
        }
    }
    let (tx, rx) = crossbeam_channel::bounded(1);
    checks.insert(key, InFlight(rx));
    spawn(tx);
    blockers.insert("remote_reclamation".into());
    Ok(())
}

async fn run_reapers(reapers: Vec<ReaperTask>, delete: bool) -> Result<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    for (snap, rec) in reapers {
        if let Some(r) = snap.reaper().check(&rec, delete).await? {
            out.insert(r.into());
        }
    }
    Ok(out)
}
fn blockers_reply(b: BTreeSet<String>) -> Reply {
    Reply::Blockers(b.into_iter().collect())
}

impl Volume {
    fn expiry_margin(&self) -> i64 {
        let r = &self.cfg.resources;
        (r.request_timeout_ms + 2 * r.max_clock_skew_ms) as i64
    }
    fn checkpoint(&mut self, slot: Shard) -> Result<()> {
        let (store, tx) = (self.handle.images.clone(), self.completed.clone());
        let rate = self.cfg.resources.checkpoint_mib_per_sec;
        let c = self.cell_mut(slot);
        if c.busy() || c.damaged {
            return Ok(());
        }
        c.requested = false;
        if c.applied == c.checkpoint() {
            return Ok(());
        }
        let cut = store.freeze(&mut c.machine, c.applied)?;
        (c.machine.head_estimate, c.cutting) = (0, true);
        let (bytes, pin) = (c.bytes, store.begin_pin());
        tokio::task::spawn_blocking(move || {
            let run = std::panic::AssertUnwindSafe(|| store.write_cut(cut, rate, Some(&pin)));
            let err = |_| Err(anyhow::anyhow!("checkpoint worker stopped"));
            let image = std::panic::catch_unwind(run).unwrap_or_else(err);
            let _ = tx.send(Finished(slot, bytes, image, pin));
        });
        Ok(())
    }
    pub(super) fn finish(&mut self, Finished(slot, bytes, image, pin): Finished) -> Result<()> {
        self.cell_mut(slot).cutting = false;
        let image = image?;
        let start = Tick::now();
        self.wal.publish(&image)?;
        let c = self.cell_mut(slot);
        let (n, ms) = (image.index - c.checkpoint(), start.elapsed().as_millis());
        tracing::debug!(
            slot,
            entries = n,
            retired_bytes = bytes,
            elapsed_ms = ms,
            "advanced checkpoint"
        );
        (c.image, c.bytes) = (Some(image), c.bytes.saturating_sub(bytes));
        drop(pin);
        self.gc = true;
        Ok(())
    }
    pub(crate) fn reclaim(&mut self) -> Result<()> {
        if self.gc {
            let hash = |c: &Cell| c.image.as_ref().filter(|_| !c.damaged).map(|i| i.hash);
            self.handle
                .images
                .reclaim(self.cells().filter_map(hash).collect())?;
            self.gc = false;
        }
        Ok(())
    }
    fn collect_detached(&mut self) -> Result<()> {
        if let Some(rx) = &self.collection.in_flight {
            match rx.try_recv() {
                Ok(done) if !done.is_empty() => self.wal.forget(&done)?,
                Err(crossbeam_channel::TryRecvError::Empty) => return Ok(()),
                _ => {}
            }
            self.collection.in_flight = None;
        }
        let grace = self.cfg.platform.node_resources.gc_grace.as_millis() as i64;
        let (now, mut work) = (wall_ms(), vec![]);
        let pending = self.wal.retired.lock();
        let after = self.collection.after.take();
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        for (i, (&hash, (at, r))) in pending.range((start, Bound::Unbounded)).enumerate() {
            if i == 128 || work.len() == 16 {
                break;
            }
            self.collection.after = Some(hash);
            let id = &r.header.identity;
            if at.saturating_add(grace) > now || id.shard >= self.cfg.shard_count {
                continue;
            }
            let c = self.cell(id.shard);
            if c.damaged || c.repairing.is_some() {
                continue;
            }
            if let Ok(Some(b)) = c.machine.engine(id.tenant).map(|e| e.archive) {
                work.push((b, r.clone()));
            }
        }
        drop(pending);
        if !work.is_empty() {
            let (tx, rx) = crossbeam_channel::bounded(1);
            self.collection.in_flight = Some(rx);
            tokio::spawn(async move {
                let mut done = vec![];
                for (b, r) in work {
                    let ok = timeout(Duration::from_secs(15), b.collect_detached(&r)).await;
                    if matches!(ok, Ok(Ok(true))) {
                        done.push(r.digest);
                    }
                }
                let _ = tx.send(done);
            });
        }
        Ok(())
    }
    fn tick_periodic(&mut self) -> Result<()> {
        self.tick = Tick::now();
        self.handle.view.expire();
        self.expire_repairs();
        let valid_time = self.handle.view.clock.valid() && self.cfg.current();
        if valid_time {
            self.collect_detached()?;
            if !self.pending_purges.is_empty() && !self.cells().any(|v| v.damaged) {
                for (tenant, epoch) in self.pending_purges.clone() {
                    match self.apply_patch(Patch::Purge { tenant, epoch }) {
                        Ok(Reply::Done) => {
                            self.pending_purges.remove(&tenant);
                            self.purge_checks.remove(&(tenant, epoch));
                        }
                        Ok(Reply::Blockers(_)) => {}
                        Ok(_) => bail!("unexpected reclamation result"),
                        Err(e) if self.poisoned => return Err(e),
                        Err(e) => tracing::warn!(%tenant, %e, "reclamation will retry"),
                    }
                }
            }
        }
        self.reclaim()?;
        self.report()?;
        if !valid_time {
            return Ok(());
        }
        let (refill, now) = (self.maintenance_queue.is_empty(), wall_ms());
        let rate = self.cfg.resources.checkpoint_mib_per_sec;
        let margin = self.expiry_margin();
        let (node, route, tx, prep) = (self.node, &self.route, &self.handle.tx, &self.preparing);
        let mq = &mut self.maintenance_queue;
        for c in all_cells(&mut self.groups) {
            let slot = c.machine.shard;
            if c.damaged || c.defer_maintenance() || !route.owners(slot).contains(&node) {
                continue;
            }
            c.retention_waiting = false;
            for (&id, l) in &mut c.machine.live {
                let p = &c.machine.state.tenants[&id];
                if !p.record.tenant.state.maintenance() {
                    continue;
                }
                if !c.cutting {
                    c.requested |= l.db.archive_due(now) || l.db.needs_preview_cut(now);
                    if let Some(h) = l.db.archive_handle(l.orders.clone()) {
                        h.schedule(LocalPublisher(tx.clone(), slot, c.incarnation));
                    }
                }
                if !p.needs_maintenance() {
                    continue;
                }
                if !c.cutting {
                    l.db.prepare_window(now, prep, rate);
                }
                let lim = l.db.expiry_limit(c.verified_at, margin);
                c.retention_waiting |= l.db.waiting_for_repair(now, lim);
                if refill {
                    mq.push_back((slot, id));
                }
            }
        }
        Ok(())
    }
    pub(super) fn maintain(&mut self) -> Result<()> {
        self.capture.take_if(|c| c.stamp.expired());
        if self.capture.as_ref().is_some_and(reconcile::Capture::busy) {
            self.maintenance_queue.clear();
            self.handle.view.expire();
            return Ok(());
        }
        self.retire_one()?;
        if self.tick.elapsed() >= Duration::from_millis(250) {
            self.tick_periodic()?;
        }
        self.maintain_one()?;
        let (r, max_cuts) = (&self.cfg.resources, self.wal.group_count.clamp(2, 4));
        let n = self.cells().filter(|c| c.cutting).count();
        if n >= max_cuts {
            return Ok(());
        }
        let (mut heads, mut largest, mut queue) = (0usize, None, vec![]);
        for c in self.cells().filter(|c| !c.busy() && !c.damaged) {
            let (slot, head) = (c.machine.shard, c.machine.head_estimate);
            heads += head;
            let due = c.requested
                || c.bytes >= r.snapshot_bytes as u64
                || c.applied - c.checkpoint() >= r.snapshot_entries;
            if due {
                queue.push(slot);
                if queue.len() + n == max_cuts {
                    break;
                }
            } else if head != 0 && largest.is_none_or(|(sz, _)| head > sz) {
                largest = Some((head, slot));
            }
        }
        let over = queue.len() + n < max_cuts && heads >= r.working_set_mib << 20;
        if let Some((_, s)) = largest.filter(|_| over) {
            queue.push(s);
        }
        queue.into_iter().try_for_each(|s| self.checkpoint(s))
    }
    fn maintain_one(&mut self) -> Result<()> {
        if self.maintenance_queue.is_empty() {
            return Ok(());
        }
        if !self.handle.view.clock.valid() {
            self.maintenance_queue.clear();
            return Ok(());
        }
        let (now, margin) = (wall_ms(), self.expiry_margin());
        while let Some((slot, tenant)) = self.maintenance_queue.pop_front() {
            let c = self.cell(slot);
            if c.damaged || c.defer_maintenance() || !self.route.owners(slot).contains(&self.node) {
                continue;
            }
            let Some(l) = c.machine.live.get(&tenant) else {
                continue;
            };
            let p = &c.machine.state.tenants[&tenant];
            let skip = !p.record.tenant.state.maintenance()
                || !p.needs_maintenance()
                || now <= p.maintenance_at
                || (p.blocked && now.saturating_sub(p.maintenance_at) < 5000)
                || (c.cutting && l.db.maintenance_conflicts(now));
            if skip {
                continue;
            }
            let expiry_limit = l.db.expiry_limit(c.verified_at, margin);
            if l.db.maintenance_due(now, expiry_limit) {
                let cmd = Command::Maintenance {
                    tenant,
                    at: now,
                    expiry_limit,
                };
                self.commit(vec![(slot, cmd)])?;
                break;
            }
        }
        Ok(())
    }
    pub(super) fn vacate(&mut self) -> Result<Reply> {
        let ok = self.previous.is_none()
            && !self.route.nodes().contains(&self.node)
            && self.capture.is_none()
            && self.pending_purges.is_empty();
        ensure!(ok, "cannot retire serving volume");
        self.handle.view.expire();
        let live = self
            .cells()
            .any(|c| c.busy() || c.damaged || !c.machine.live.is_empty());
        if !self.wal.retired.lock().is_empty() || self.handle.view.lease_count() != 0 || live {
            return Ok(Reply::Blockers(vec!["awaiting_local_reclamation".into()]));
        }
        self.handle.work.clear_staging()?;
        if let Some(c) = self.cells().next() {
            c.tenants()
                .keys()
                .try_for_each(|&t| self.handle.images.clear_cache(t))?;
        }
        let records = self.cfg.records()?;
        self.wal.vacate(&records)?;
        for c in all_cells(&mut self.groups) {
            c.machine.state.tenants = partitions(&records);
            (c.applied, c.image, c.bytes) = (0, None, 0);
            (c.requested, c.reads, c.writes) = (false, 0, 0);
            c.incarnation += 1;
        }
        self.handle.images.reclaim(vec![])?;
        self.refresh_records();
        self.report()?;
        Ok(Reply::Done)
    }
    pub(super) fn apply_patch(&mut self, patch: Patch) -> Result<Reply> {
        use Patch::*;
        let mut commands = vec![];
        match patch {
            Route(route) => {
                route.validate(&self.cfg)?;
                let rev = self.route.revision();
                ensure!(route.revision() >= rev, "expired routing version");
                if route.revision() == rev {
                    ensure!(self.route == route, "ring fork");
                    return Ok(Reply::Done);
                }
                let idle = !self.cells().any(|c| c.repairing.is_some());
                ensure!(idle, "repair cut in progress");
                self.wal.route(&route)?;
                self.route = route;
                self.report()?;
            }
            Record(rec) => {
                let id = rec.id();
                for c in self.cells() {
                    if c.damaged {
                        ensure!(!c.busy(), "quarantined slot repairing");
                        continue;
                    }
                    let p = c.tenants().get(&id);
                    if p.is_some_and(|p| p.record == *rec) {
                        continue;
                    }
                    let ok = c.repairing.is_none() && (p.is_none() || !c.cutting);
                    ensure!(ok, "tenant cut in progress");
                    let seq = p.is_none_or(|p| p.record.auth_epoch + 1 == rec.auth_epoch);
                    ensure!(seq, "unexpected auth epoch");
                    commands.push((c.machine.shard, Command::Barrier(rec.clone())));
                }
                if !commands.is_empty() {
                    self.handle.view.close_tenant(id);
                }
            }
            Metadata {
                tenant,
                version,
                values,
            } => {
                wire::check_metadata(&values)?;
                let meta = Arc::new(values);
                for c in self.cells().filter(|c| !c.damaged) {
                    let p = c.tenants().get(&tenant);
                    let p = p.context("missing metadata tenant")?;
                    if p.metadata_version >= version {
                        continue;
                    }
                    let st = p.record.tenant.state;
                    let ok = !matches!(st, State::Purged | State::PendingDeletion);
                    ensure!(ok, "tenant unavailable");
                    let cmd = Command::Install {
                        tenant,
                        version,
                        metadata: meta.clone(),
                    };
                    commands.push((c.machine.shard, cmd));
                }
            }
            Purge { tenant, epoch } => return self.purge(tenant, epoch),
        }
        if !commands.is_empty() {
            for r in self.commit(commands)? {
                if !matches!(r, Reply::Done) {
                    return Ok(r);
                }
            }
            self.refresh_records();
        }
        Ok(Reply::Done)
    }
    fn scan_purge(&self, tenant: TenantId, epoch: u64, collect_clear: bool) -> Result<PurgeScan> {
        let (mut blockers, mut clear, mut reapers) = (BTreeSet::new(), Vec::new(), Vec::new());
        let ret = self.wal.retired.lock();
        if ret
            .values()
            .any(|(_, r)| r.header.identity.tenant == tenant)
        {
            blockers.insert("retired_archive_objects".into());
            return Ok((blockers, clear, reapers));
        }
        drop(ret);
        self.handle.view.expire();
        for c in self.cells() {
            ensure!(!c.damaged, "unverified slot during purge");
            let s = c.machine.shard;
            let p = c.tenants().get(&tenant).context("unknown purge tenant")?;
            ensure!(p.record.auth_epoch == epoch, "stale purge");
            if p.record.tenant.state == State::Purged {
                let at = p.cleared_at;
                if !collect_clear && (c.checkpoint() < at || self.wal.has_prefix(s, at)) {
                    blockers.insert("wal_reclamation".into());
                }
                continue;
            }
            ensure!(p.record.purging(), "deletion not committed");
            if c.busy() {
                blockers.insert("snapshot_busy".into());
                continue;
            }
            if let Some(l) = c.machine.live.get(&tenant) {
                reapers.push((l.db.snapshot(0), p.record.clone()));
            }
            if collect_clear {
                let cmd = Command::ClearTenant {
                    tenant,
                    epoch,
                    through: c.applied + 1,
                };
                clear.push((s, cmd));
            } else {
                blockers.insert("local_reclamation".into());
            }
        }
        Ok((blockers, clear, reapers))
    }
    pub(super) fn respond_deletion(&mut self, grant: Grant, reply: AnswerTx) {
        let prep = (|| -> Result<_> {
            let (mut b, _, rs) = self.scan_purge(grant.tenant, grant.auth_epoch, false)?;
            if !b.contains("retired_archive_objects") {
                self.reclaim()?;
                if self.handle.images.retained(grant.tenant)? {
                    b.insert("retained_snapshots".into());
                }
            }
            Ok((b, rs))
        })();
        let (mut b, rs) = match prep {
            Ok(v) => v,
            Err(e) => {
                let _ = reply.send(Err(format!("{e:#}")));
                return;
            }
        };
        let pending = self.pending_purges.contains_key(&grant.tenant);
        let finish = move |mut b: BTreeSet<String>| {
            if pending && b.is_empty() {
                b.insert("local_reclamation".into());
            }
            blockers_reply(b)
        };
        if rs.is_empty() {
            let _ = reply.send(Ok(finish(b)));
            return;
        }
        tokio::spawn(async move {
            let res = run_reapers(rs, false).await.map(|x| {
                b.extend(x);
                finish(b)
            });
            let _ = reply.send(res.map_err(|e| format!("{e:#}")));
        });
    }
    pub(super) fn purge(&mut self, tenant: TenantId, epoch: u64) -> Result<Reply> {
        let (mut b, clear, reapers) = self.scan_purge(tenant, epoch, true)?;
        if b.contains("retired_archive_objects") {
            return Ok(blockers_reply(b));
        }
        let key = (tenant, epoch);
        if !reapers.is_empty() {
            let spawn = |tx: Sender<_>| {
                tokio::spawn(async move {
                    let _ = tx.send(run_reapers(reapers, true).await);
                });
            };
            poll_purge_check(&mut self.purge_checks, key, &mut b, spawn)?;
        }
        if b.is_empty() && !clear.is_empty() {
            for r in self.commit(clear)? {
                ensure!(matches!(r, Reply::Done), "reclamation pending");
            }
            self.purge_checks.remove(&key);
            self.refresh_records();
        }
        let mut pin_targets = Vec::new();
        for c in all_cells(&mut self.groups) {
            let p = &c.tenants()[&tenant];
            if p.record.tenant.state == State::Purged {
                if c.checkpoint() < p.cleared_at {
                    c.requested = true;
                    b.insert("wal_reclamation".into());
                } else if self.wal.has_prefix(c.machine.shard, p.cleared_at) {
                    pin_targets.extend(self.wal.pinning_slots(c.machine.shard, p.cleared_at)?);
                    b.insert("wal_reclamation".into());
                }
            }
        }
        for s in pin_targets {
            if let Some(c) = self.get_cell_mut(s).filter(|c| !c.damaged) {
                c.requested = true;
            }
        }
        self.reclaim()?;
        if b.is_empty() {
            self.handle.work.purge(tenant)?;
        }
        if self.handle.images.retained(tenant)? {
            b.insert("retained_snapshots".into());
        }
        if b.is_empty() {
            return Ok(Reply::Done);
        }
        Ok(blockers_reply(b))
    }
    pub(super) fn dispatch(&mut self, call: Call) -> Result<Reply> {
        use Call::*;
        match call {
            PutMetadata { .. } | Schema { .. } | MergeSchema { .. } => self.schema(call),
            Capture { stamp, revision } => self.capture(stamp, revision),
            Thaw { id } => {
                let c = self.archive(id)?;
                ensure!(c.stamp.frozen() || c.stamp.ready, "backup fence expired");
                c.stamp.ready = true;
                Ok(Reply::Done)
            }
            DropCapture { id } => {
                self.capture.take_if(|c| c.stamp.id == id);
                Ok(Reply::Done)
            }
            Inventory { id, slot } => self.archive(id)?.inventory(slot),
            BackupData {
                id,
                slot,
                tenant,
                offset,
            } => self.archive(id)?.fetch(slot, tenant, offset),
            Status => Ok(Reply::Status(Box::new(self.report()?))),
            Checkpoint { shards } => {
                for s in shards {
                    let c = self.get_cell_mut(s).context("invalid slot")?;
                    ensure!(!c.damaged, "cannot checkpoint quarantined slot");
                    c.requested = true;
                }
                Ok(Reply::Done)
            }
            Inspect {
                revision,
                shard,
                id,
            } => self.inspect(revision, shard, id),
            Replace {
                revision,
                shard,
                id,
                parts,
            } => self.replace(revision, shard, id, parts),
            Release {
                id,
                verified_at,
                handoff,
                recheck,
            } => {
                self.release(id, verified_at, handoff, recheck)?;
                Ok(Reply::Done)
            }
            _ => bail!("unsupported local operation"),
        }
    }
}

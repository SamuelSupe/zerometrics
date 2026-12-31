use super::*;
use crate::{cluster::objects::Local, tenant::State};

pub(super) struct Finished {
    slot: Shard,
    bytes: u64,
    image: Result<Image>,
}
impl Volume {
    fn checkpoint(&mut self, slot: Shard) -> Result<()> {
        let c = &mut self.cells[slot as usize];
        if c.busy() || c.damaged {
            return Ok(());
        }
        c.requested = false;
        if c.applied == c.checkpoint() {
            return Ok(());
        }
        let store = self.handle.images.clone();
        let cut = store.freeze(&mut c.machine, c.applied)?;
        c.machine.head_estimate = 0;
        c.cutting = true;
        let bytes = c.bytes;
        let tx = self.completed.clone();
        let rate = self.cfg.resources.checkpoint_mib_per_sec;
        tokio::task::spawn_blocking(move || {
            let image = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.write_cut(cut, rate)
            }))
            .unwrap_or_else(|_| Err(anyhow::anyhow!("checkpoint worker stopped")));
            let _ = tx.send(Finished { slot, bytes, image });
        });
        Ok(())
    }
    pub(super) fn finish(&mut self, done: Finished) -> Result<()> {
        let c = &mut self.cells[done.slot as usize];
        c.cutting = false;
        let image = done.image?;
        let start = Tick::now();
        self.wal.publish(&image)?;
        tracing::debug!(
            slot = done.slot,
            entries = image.index - c.checkpoint(),
            retired_bytes = done.bytes,
            elapsed_ms = start.elapsed().as_millis(),
            "advanced local checkpoint"
        );
        c.image = Some(image);
        c.bytes = c.bytes.saturating_sub(done.bytes);
        self.gc = true;
        Ok(())
    }
    fn reclaim(&mut self) -> Result<()> {
        if self.gc && self.cells.iter().all(|c| !c.busy()) {
            self.handle.images.reclaim(
                self.cells
                    .iter()
                    .filter_map(|c| c.image.as_ref().map(|i| i.hash))
                    .collect(),
            )?;
            self.gc = false;
        }
        Ok(())
    }
    pub(super) fn maintain(&mut self) -> Result<()> {
        if self.capture.as_ref().is_some_and(|c| c.stamp.expired()) {
            self.capture = None;
        }
        if self.capture.as_ref().is_some_and(archive::Capture::busy) {
            self.maintenance_queue.clear();
            self.handle.view.expire();
            return Ok(());
        }
        self.retire_one()?;
        let periodic = self.tick.elapsed() >= Duration::from_millis(250);
        if periodic {
            self.tick = Tick::now();
            self.handle.view.expire();
            self.expire_repairs();
            let valid_time = self.handle.view.clock.valid() && self.cfg.current();
            if valid_time {
                self.collect_detached()?;
                // A committed tombstone remains fenced across restarts.
                // Checkpoints, retired objects and active readers may all
                // outlive its first reclamation attempt.
                if !self.pending_purges.is_empty() && !self.cells.iter().any(|v| v.damaged) {
                    for (tenant, epoch) in self.pending_purges.clone() {
                        match self.apply_patch(Patch::Purge { tenant, epoch }) {
                            Ok(Reply::Done) => {
                                self.pending_purges.remove(&tenant);
                            }
                            Ok(Reply::Blockers(_)) => {}
                            Ok(_) => bail!("unexpected reclamation result"),
                            Err(e) if self.poisoned => return Err(e),
                            Err(e) => {
                                tracing::warn!(%tenant,error=%e,"tenant reclamation will retry")
                            }
                        }
                    }
                }
            }
            self.reclaim()?;
            self.report()?;
            let refill = self.maintenance_queue.is_empty();
            let now = crate::cluster::wall_ms();
            for c in &mut self.cells {
                let slot = c.machine.shard;
                if !valid_time
                    || c.damaged
                    || c.defer_maintenance()
                    || !self.route.owners(slot).contains(&self.node)
                {
                    continue;
                }
                c.retention_waiting = false;
                let m = &mut c.machine;
                for (&id, l) in &mut m.live {
                    let p = &m.state.tenants[&id];
                    if !p.record.tenant.state.maintenance() {
                        continue;
                    }
                    if !c.cutting && (l.db.archive_due(now) || l.db.needs_preview_cut(now)) {
                        c.requested = true;
                    }
                    if !c.cutting
                        && let Some(h) = l.db.archive_handle(l.orders.clone())
                    {
                        h.schedule(Local {
                            tx: self.handle.tx.clone(),
                            shard: slot,
                            incarnation: c.incarnation,
                        });
                    }
                    if !p.needs_maintenance() {
                        continue;
                    }
                    if !c.cutting {
                        l.db.prepare_window(
                            now,
                            &self.preparing,
                            self.cfg.resources.checkpoint_mib_per_sec,
                        );
                    }
                    // An in-flight write can have been received a request
                    // timeout earlier. Include both ends' allowed clock skew.
                    let r = &self.cfg.resources;
                    let margin = (r.request_timeout_ms + 2 * r.max_clock_skew_ms) as i64;
                    let expiry_limit = l.db.expiry_limit(c.verified_at, margin);
                    c.retention_waiting |= l.db.waiting_for_repair(now, expiry_limit);
                    if refill {
                        self.maintenance_queue.push_back((slot, id));
                    }
                }
            }
        }
        self.maintain_one()?;
        let r = &self.cfg.resources;
        let max_cuts = self.wal.group_count().clamp(2, 4);
        let n = self.cells.iter().filter(|c| c.cutting).count();
        let mut heads = 0;
        let mut largest = None;
        let mut queue = vec![];
        if n < max_cuts {
            for c in &self.cells {
                if c.busy() || c.damaged {
                    continue;
                }
                let slot = c.machine.shard;
                let head = c.machine.head_estimate;
                heads += head;
                if c.requested
                    || c.applied - c.checkpoint() >= r.snapshot_entries
                    || c.bytes >= r.snapshot_bytes as u64
                {
                    queue.push(slot);
                    if queue.len() + n == max_cuts {
                        break;
                    }
                } else if head != 0 && largest.is_none_or(|(sz, _)| head > sz) {
                    largest = Some((head, slot));
                }
            }
            if queue.len() + n < max_cuts
                && heads >= r.working_set_mib << 20
                && let Some((_, slot)) = largest
            {
                queue.push(slot);
            }
            for slot in queue {
                self.checkpoint(slot)?;
            }
        }
        Ok(())
    }
    // A rollup may synchronously seal several windows. Re-evaluate time,
    // placement and tenant state at execution, since a checkpoint, repair
    // or policy change can intervene while the slot is queued.
    fn maintain_one(&mut self) -> Result<()> {
        if self.maintenance_queue.is_empty() {
            return Ok(());
        }
        if !self.handle.view.clock.valid() {
            self.maintenance_queue.clear();
            return Ok(());
        }
        let now = crate::cluster::wall_ms();
        while let Some((slot, tenant)) = self.maintenance_queue.pop_front() {
            let c = &self.cells[slot as usize];
            if c.damaged || c.defer_maintenance() || !self.route.owners(slot).contains(&self.node) {
                continue;
            }
            let Some(l) = c.machine.live.get(&tenant) else {
                continue;
            };
            let p = &c.machine.state.tenants[&tenant];
            if !p.record.tenant.state.maintenance()
                || !p.needs_maintenance()
                || now <= p.maintenance_at
                || (p.blocked && now.saturating_sub(p.maintenance_at) < 5000)
                || (c.cutting && l.db.maintenance_conflicts(now))
            {
                continue;
            }
            let r = &self.cfg.resources;
            let margin = (r.request_timeout_ms + 2 * r.max_clock_skew_ms) as i64;
            let expiry_limit = l.db.expiry_limit(c.verified_at, margin);
            if l.db.maintenance_due(now, expiry_limit) {
                self.commit(vec![(
                    slot,
                    Command::Maintenance {
                        tenant,
                        at: now,
                        expiry_limit,
                    },
                )])?;
                break;
            }
        }
        Ok(())
    }
    // A drain acknowledgement lets the operator power off the old node.
    // Keep it on the deletion roster until it has no remaining obligations.
    pub(super) fn vacate(&mut self) -> Result<Reply> {
        ensure!(
            self.previous.is_none()
                && !self.route.nodes().contains(&self.node)
                && self.capture.is_none()
                && self.pending_purges.is_empty(),
            "cannot retire a serving or unreclaimed volume"
        );
        self.handle.view.expire();
        if !self.wal.retired.lock().is_empty()
            || self.handle.view.lease_count() != 0
            || self
                .cells
                .iter()
                .any(|c| c.busy() || c.damaged || !c.machine.live.is_empty())
        {
            return Ok(Reply::Blockers(vec!["awaiting_local_reclamation".into()]));
        }
        self.handle.work.clear_staging()?;
        if let Some(cell) = self.cells.first() {
            for &t in cell.machine.state.tenants.keys() {
                self.handle.images.clear_cache(t)?;
            }
        }
        self.wal.vacate(&self.cfg.records()?)?;
        for c in &mut self.cells {
            c.machine.state.tenants = self
                .cfg
                .records()?
                .into_iter()
                .map(|(t, r)| (t, Partition::new(r)))
                .collect();
            c.applied = 0;
            c.image = None;
            c.bytes = 0;
            c.requested = false;
            c.reads = 0;
            c.writes = 0;
            c.incarnation += 1;
        }
        self.handle.images.reclaim(vec![])?;
        self.refresh_records();
        self.report()?;
        Ok(Reply::Done)
    }
    pub(super) fn apply_patch(&mut self, patch: Patch) -> Result<Reply> {
        let mut commands = vec![];
        match patch {
            Patch::Route(route) => {
                route.validate(&self.cfg)?;
                ensure!(
                    route.revision() >= self.route.revision(),
                    "expired routing version"
                );
                if route.revision() == self.route.revision() {
                    ensure!(self.route == route, "ring fork");
                    return Ok(Reply::Done);
                }
                ensure!(
                    !self.cells.iter().any(|c| c.repairing.is_some()),
                    "repair cut in progress"
                );
                self.wal.route(&route)?;
                self.route = route;
                self.report()?;
            }
            Patch::Record(record) => {
                let id = record.id();
                for c in &self.cells {
                    if c.damaged {
                        // The persistent quarantine excludes this slot from
                        // reads and writes. Replacement installs current policy.
                        ensure!(!c.busy(), "quarantined slot is being repaired");
                        continue;
                    }
                    let p = c.machine.state.tenants.get(&id);
                    if p.is_some_and(|p| p.record == *record) {
                        continue;
                    }
                    // A new tenant has no files in the frozen checkpoint.
                    // Its first catalog record is a normal WAL suffix entry.
                    // Existing records can reopen files, and a repair only
                    // replays data and metadata, so keep both fences there.
                    ensure!(
                        c.repairing.is_none() && (p.is_none() || !c.cutting),
                        "tenant cut in progress"
                    );
                    ensure!(
                        p.is_none_or(|p| p.record.auth_epoch + 1 == record.auth_epoch),
                        "unexpected authorization epoch"
                    );
                    commands.push((c.machine.shard, Command::Barrier(record.clone())));
                }
                if !commands.is_empty() {
                    self.handle.view.leases.lock().retain(|_, lease| {
                        if lease.ticket.grant.tenant == id {
                            lease.close();
                            false
                        } else {
                            true
                        }
                    });
                }
            }
            Patch::Metadata {
                tenant,
                version,
                values,
            } => {
                crate::cluster::wire::check_metadata(&values)?;
                let metadata = Arc::new(values);
                for c in &self.cells {
                    if c.damaged {
                        continue;
                    }
                    let Some(p) = c.machine.state.tenants.get(&tenant) else {
                        bail!("missing metadata tenant")
                    };
                    if p.metadata_version >= version {
                        continue;
                    }
                    ensure!(
                        !matches!(
                            p.record.tenant.state,
                            State::Purged | State::PendingDeletion
                        ),
                        "metadata tenant unavailable"
                    );
                    commands.push((
                        c.machine.shard,
                        Command::Install {
                            tenant,
                            version,
                            metadata: metadata.clone(),
                        },
                    ));
                }
            }
            Patch::Purge { tenant, epoch } => return self.purge(tenant, epoch, true),
        }
        if !commands.is_empty() {
            let result = self.commit(commands)?;
            self.refresh_records();
            for r in result {
                if !matches!(r, Reply::Done) {
                    return Ok(r);
                }
            }
        }
        Ok(Reply::Done)
    }
    fn purge(&mut self, tenant: TenantId, epoch: u64, execute: bool) -> Result<Reply> {
        let mut blockers = BTreeSet::new();
        let mut clear = Vec::new();
        if self
            .wal
            .retired
            .lock()
            .values()
            .any(|(_, r)| r.header.identity.tenant == tenant)
        {
            return Ok(Reply::Blockers(vec!["retired_archive_objects".into()]));
        }
        self.handle.view.expire();
        for c in &self.cells {
            let m = &c.machine;
            ensure!(!c.damaged, "unverified slot during purge");
            let p = m
                .state
                .tenants
                .get(&tenant)
                .context("unknown purge tenant")?;
            ensure!(p.record.auth_epoch == epoch, "stale purge");
            if p.record.tenant.state == State::Purged {
                continue;
            }
            ensure!(p.record.purging(), "deletion not committed");
            if c.busy() {
                blockers.insert("snapshot_busy".into());
                continue;
            }
            if let Some(l) = m.live.get(&tenant) {
                let reaper = l.db.snapshot(0).reaper();
                if let Some(reason) =
                    tokio::runtime::Handle::current().block_on(reaper.check(&p.record, execute))?
                {
                    blockers.insert(reason.into());
                }
            }
            clear.push((
                m.shard,
                Command::ClearTenant {
                    tenant,
                    epoch,
                    through: c.applied + 1,
                },
            ));
        }
        if !execute && !clear.is_empty() {
            blockers.insert("local_reclamation".into());
        }
        if execute && blockers.is_empty() && !clear.is_empty() {
            for r in self.commit(clear)? {
                ensure!(matches!(r, Reply::Done), "tenant reclamation pending");
            }
            self.refresh_records();
        }
        for c in &mut self.cells {
            if c.machine.state.tenants[&tenant].record.tenant.state == State::Purged {
                let through = c.machine.state.tenants[&tenant].cleared_at;
                if c.checkpoint() < through {
                    if execute {
                        c.requested = true;
                    }
                    blockers.insert("wal_reclamation".into());
                } else if self.wal.has_prefix(c.machine.shard, through) {
                    // A published cut makes replay safe. Physical tenant
                    // deletion must additionally wait for the old log rows.
                    blockers.insert("wal_reclamation".into());
                }
            }
        }
        self.reclaim()?;
        if execute && blockers.is_empty() {
            self.handle.work.purge(tenant)?;
        }
        if self.handle.images.retained(tenant)? {
            blockers.insert("retained_snapshots".into());
        }
        if execute && blockers.is_empty() {
            return Ok(Reply::Done);
        }
        Ok(Reply::Blockers(blockers.into_iter().collect()))
    }
    pub(super) fn dispatch(&mut self, call: Call) -> Result<Reply> {
        match call {
            Call::PutMetadata { .. } | Call::Schema { .. } | Call::MergeSchema { .. } => {
                self.schema(call)
            }
            Call::Capture { stamp, revision } => self.capture(stamp, revision),
            Call::Thaw { id } => {
                let c = self.archive(id)?;
                ensure!(c.stamp.frozen() || c.stamp.ready, "backup fence expired");
                c.stamp.ready = true;
                Ok(Reply::Done)
            }
            Call::DropCapture { id } => {
                if self.capture.as_ref().is_some_and(|c| c.stamp.id == id) {
                    self.capture = None;
                }
                Ok(Reply::Done)
            }
            Call::Inventory { id, slot } => self.archive(id)?.inventory(slot),
            Call::BackupData {
                id,
                slot,
                tenant,
                offset,
            } => self.archive(id)?.fetch(slot, tenant, offset),
            Call::Status => Ok(Reply::Status(Box::new(self.report()?))),
            Call::Checkpoint { shards } => {
                for s in shards {
                    let c = self.cells.get_mut(s as usize).context("invalid slot")?;
                    ensure!(!c.damaged, "cannot checkpoint quarantined slot");
                    c.requested = true;
                }
                Ok(Reply::Done)
            }
            Call::Deletion { grant, .. } => {
                let mut result = self.purge(grant.tenant, grant.auth_epoch, false)?;
                if self.pending_purges.contains_key(&grant.tenant)
                    && let Reply::Blockers(ref mut blockers) = result
                    && blockers.is_empty()
                {
                    blockers.push("local_reclamation".into());
                }
                Ok(result)
            }
            Call::Inspect {
                revision,
                shard,
                id,
            } => self.inspect(revision, shard, id),
            Call::Replace {
                revision,
                shard,
                id,
                parts,
            } => self.replace(revision, shard, id, parts),
            Call::Release {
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

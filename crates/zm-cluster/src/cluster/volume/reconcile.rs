//! A repair pin holds back local compaction, never ordinary ingestion.
//! Publish a verified base at the pin's WAL index and preserve its suffix.
mod source;
use super::*;
use crate::{
    cluster::{
        machine::{State, tenant_path},
        snapshot::{self, PIECE},
        wire::{self, Digest, RepairBlock},
    },
    storage::object::{
        Damaged,
        transfer::{self, Piece},
    },
};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    sync::{Weak, atomic::AtomicBool},
};

type Inventory = BTreeMap<TenantId, Piece>;
type Build = Result<(Machine, Image)>;
pub(super) struct Pin {
    at: i64,
    id: Id,
    position: u64,
    state: Vec<u8>,
    tenants: Vec<TenantId>,
    session: Arc<Session>,
    applied: bool,
}
struct Session {
    shard: Shard,
    root: tempfile::TempDir,
    at: Mutex<Tick>,
    open: AtomicBool,
    source: Mutex<Option<Result<Inventory>>>,
    exports: Mutex<BTreeMap<TenantId, source::Part>>,
    metrics: Arc<Metrics>,
    target: Mutex<Option<Inventory>>,
    built: Mutex<Option<Build>>,
    incoming: Mutex<BTreeMap<TenantId, (Piece, PathBuf)>>,
}
impl Session {
    fn touch(&self) {
        *self.at.lock() = Tick::now();
    }
    fn outgoing(&self, t: TenantId) -> PathBuf {
        self.root.path().join(format!("{t}.zmt"))
    }
}
pub(in crate::cluster) struct Transfers {
    root: PathBuf,
    sessions: Mutex<BTreeMap<Id, Weak<Session>>>,
    pub(super) stopping: AtomicBool,
}
impl Transfers {
    pub(super) fn open(root: &Path) -> Result<Arc<Self>> {
        let root = root.join("repair");
        fs::create_dir_all(&root)?;
        // Outgoing snapshots have no authority after a restart. Verified
        // incoming prefixes are keyed by digest and can resume.
        for e in fs::read_dir(&root)? {
            let e = e?;
            if e.file_type()?.is_dir() && e.file_name().to_string_lossy().starts_with("out-") {
                fs::remove_dir_all(e.path())?;
            }
        }
        Ok(Arc::new(Self {
            root,
            sessions: Mutex::default(),
            stopping: false.into(),
        }))
    }
    pub(super) fn clear_staging(&self) -> Result<()> {
        ensure!(self.sessions.lock().is_empty(), "active transfer");
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            if e.file_type()?.is_file() && e.file_name().to_string_lossy().starts_with("incoming-")
            {
                fs::remove_file(e.path())?;
            }
        }
        snapshot::sync_dir(&self.root)
    }
    pub(super) fn purge(&self, tenant: TenantId) -> Result<()> {
        ensure!(self.sessions.lock().is_empty(), "in-flight repair");
        let prefix = format!("incoming-{tenant}-");
        for e in fs::read_dir(&self.root)? {
            let e = e?;
            if e.file_type()?.is_file() && e.file_name().to_string_lossy().starts_with(&prefix) {
                fs::remove_file(e.path())?;
            }
        }
        snapshot::sync_dir(&self.root)
    }
    fn begin(&self, id: Id, shard: Shard, metrics: Arc<Metrics>) -> Result<Arc<Session>> {
        let mut sessions = self.sessions.lock();
        ensure!(
            !sessions.contains_key(&id) && sessions.len() < 64,
            "repair already active or busy"
        );
        let session = Arc::new(Session {
            shard,
            root: tempfile::Builder::new()
                .prefix("out-")
                .tempdir_in(&self.root)?,
            at: Mutex::new(Tick::now()),
            open: true.into(),
            source: Default::default(),
            exports: Default::default(),
            metrics,
            target: Default::default(),
            built: Default::default(),
            incoming: Default::default(),
        });
        sessions.insert(id, Arc::downgrade(&session));
        Ok(session)
    }
    fn lookup(&self, id: Id) -> Result<Arc<Session>> {
        let s = self
            .sessions
            .lock()
            .get(&id)
            .and_then(Weak::upgrade)
            .filter(|s| s.open.load(Relaxed))
            .context("repair session expired")?;
        s.touch();
        Ok(s)
    }
    pub(in crate::cluster) fn retain(&self, id: Id) -> Result<Reply> {
        self.lookup(id)?;
        Ok(Reply::Done)
    }
    fn block(s: &Arc<Session>, tenant: TenantId, offset: u64) -> Result<Option<Vec<u8>>> {
        if !s.readable(tenant)? {
            return Ok(None);
        }
        let mut file = File::open(s.outgoing(tenant))?;
        let n = file.metadata()?.len();
        ensure!(offset <= n, "invalid download offset");
        file.seek(SeekFrom::Start(offset))?;
        let mut data = vec![0; (n - offset).min(PIECE as u64) as usize];
        file.read_exact(&mut data)?;
        Ok(Some(data))
    }
    pub(in crate::cluster) fn fetch(
        &self,
        id: Id,
        tenant: TenantId,
        offset: u64,
        known: Option<Digest>,
    ) -> Result<Reply> {
        let Some(data) = Self::block(&self.lookup(id)?, tenant, offset)? else {
            return Ok(Reply::Pending);
        };
        if data.len() == PIECE && known.is_some_and(|d| d == wire::sha256(&data)) {
            return Ok(Reply::Unchanged);
        }
        Ok(Reply::Data(data))
    }
    pub(in crate::cluster) fn upload(
        &self,
        id: Id,
        tenant: TenantId,
        part: Piece,
        offset: u64,
        block: RepairBlock,
    ) -> Result<Reply> {
        let s = self.lookup(id)?;
        let block = match block {
            RepairBlock::Data(data) => data,
            RepairBlock::CopyLocal(expected) => {
                // The coordinator may reference this tenant's exact frozen
                // bytes only. Check the block before advancing the synced
                // prefix, then verify the entire part before installing it.
                let Some(data) = Self::block(&s, tenant, offset)? else {
                    return Ok(Reply::Pending);
                };
                ensure!(
                    data.len() == PIECE && wire::sha256(&data) == expected,
                    "local repair block mismatch"
                );
                data
            }
        };
        ensure!(
            part.size > 0
                && block.len() <= PIECE
                && offset
                    .checked_add(block.len() as u64)
                    .is_some_and(|n| n <= part.size),
            "invalid repair chunk"
        );
        let mut incoming = s.incoming.lock();
        ensure!(s.open.load(Relaxed), "repair session expired");
        ensure!(
            s.target.lock().is_none(),
            "repair is already being installed"
        );
        let (wanted, path) = match incoming.entry(tenant) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                // There can only be one cut per slot. If writes changed this
                // tenant since a failed attempt, its old prefix cannot resume.
                // Keep other slots and tenants intact, even across a restart.
                let prefix = format!("incoming-{tenant}-{}-", s.shard);
                let next = self
                    .root
                    .join(format!("{prefix}{}", snapshot::name(&part.digest)));
                for file in fs::read_dir(&self.root)? {
                    let file = file?;
                    if file.file_name().to_string_lossy().starts_with(&prefix)
                        && file.path() != next
                        && file.file_type()?.is_file()
                    {
                        fs::remove_file(file.path())?;
                    }
                }
                e.insert((part.clone(), next))
            }
        };
        ensure!(*wanted == part, "different staged piece");
        let mut f = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&*path)?;
        let mut n = f.metadata()?.len();
        if n > part.size || n == part.size && part.verify(path).is_err() {
            f.set_len(0)?;
            n = 0;
        }
        if offset == n && !block.is_empty() {
            f.seek(SeekFrom::Start(n))?;
            // A returned offset is a durable resume point. Link write + fdatasync
            // in one io_uring_enter; full SHA-256 is still verified before install.
            zm_core::io_uring::write_all_and_sync(&f, &block, true)?;
            n += block.len() as u64;
            if offset == 0 {
                snapshot::sync_dir(&self.root)?;
            }
            if n == part.size {
                part.verify(path)?;
            }
            #[cfg(feature = "fault-injection")]
            crate::cluster::pause_before(
                self.root.parent().unwrap_or(Path::new(".")),
                "REPAIR_ACK",
                n,
            )?;
        }
        Ok(Reply::Offset(n))
    }
    fn close(&self, pin: &Pin) -> bool {
        let s = &pin.session;
        let mut sessions = self.sessions.lock();
        s.open.store(false, Relaxed);
        // Lookup takes this lock. Once the pin is the sole owner no reader,
        // sync or image builder can outlive the cut. Until then keep the
        // slot pinned and let the writer proceed without waiting on I/O.
        if Arc::strong_count(s) != 1 {
            return false;
        }
        sessions.remove(&pin.id);
        drop(sessions);
        // Builders can be outstanding on several nodes. Losing a later
        // transfer must not discard already synced but unpublished inputs.
        if pin.applied {
            for (_, path) in s.incoming.lock().values() {
                let _ = fs::remove_file(path);
            }
        }
        true
    }
}
impl Volume {
    pub(super) fn expire_repairs(&mut self) {
        let work = &self.handle.work;
        for c in &mut self.cells {
            if let Some(pin) = &c.repairing
                && (!pin.session.open.load(Relaxed)
                    || pin.session.at.lock().elapsed() > Duration::from_secs(45))
                && work.close(pin)
            {
                c.repairing = None;
                self.gc = true;
            }
        }
    }
    pub(super) fn release(
        &mut self,
        id: Id,
        verified_at: Option<i64>,
        handoff: bool,
        recheck: bool,
    ) -> Result<()> {
        let mut retire = None;
        for c in &mut self.cells {
            let Some(pin) = &c.repairing else { continue };
            if pin.id != id {
                continue;
            }
            if let Some(at) = verified_at {
                c.verified_at = at.min(pin.at);
            }
            let unchanged = c.applied == pin.position;
            if self.handle.work.close(pin) {
                c.repairing = None;
                // Do not materialize a new local rollup between publishing
                // the common image and pinning its independent verification.
                // Reads and writes continue. A lost coordinator cannot leave
                // maintenance disabled beyond the release RPC budget.
                c.recheck_until = recheck.then(|| Tick::now() + Duration::from_secs(2));
                let slot = c.machine.shard;
                // Two complete proofs, separated by a full grace period,
                // must describe the very same local prefix. Restart or a
                // concurrent commit starts a fresh retention interval.
                if handoff
                    && verified_at.is_some()
                    && unchanged
                    && self.previous.is_none()
                    && self.route.pending.is_none()
                    && self.route.hint(slot, self.node)
                    && !c.machine.live.is_empty()
                    && !c.damaged
                {
                    match c.handoff_verified {
                        Some((at, since)) if at == c.applied => {
                            if since.elapsed().as_secs() >= self.cfg.resources.handoff_grace_secs {
                                retire = Some(slot);
                            }
                        }
                        _ => c.handoff_verified = Some((c.applied, Tick::now())),
                    }
                }
            }
            break;
        }
        if let Some(slot) = retire {
            self.retire(slot)?;
            self.wal.metrics.handoff_retired.fetch_add(1, Relaxed);
        }
        self.gc = true;
        Ok(())
    }
    pub(super) fn inspect(&mut self, revision: u64, shard: Shard, id: Id) -> Result<Reply> {
        ensure!(
            self.capture.is_none() && self.owner(shard, revision),
            "slot not available for repair"
        );
        let c = &mut self.cells[shard as usize];
        if let Some(pin) = &c.repairing {
            ensure!(
                pin.id == id && pin.session.open.load(Relaxed),
                "slot already pinned"
            );
            pin.session.touch();
            let source = pin.session.source.lock();
            return Ok(match source.as_ref() {
                None => Reply::Pending,
                Some(Ok(v)) => Reply::Inventory(v.clone()),
                Some(Err(e)) if e.is::<Damaged>() => Reply::Corrupt,
                Some(Err(_)) => Reply::Error("repair inspection unavailable".into()),
            });
        }
        if c.cutting {
            return Ok(Reply::Pending);
        }
        ensure!(
            c.machine
                .state
                .tenants
                .values()
                .all(|p| p.record.restoring.is_none()),
            "tenant operation in progress"
        );
        // Deletion is now irrevocable. Some peers may have already
        // reclaimed this tenant. Never re-export its rows during repair.
        let tenants: Vec<_> = c
            .machine
            .live
            .keys()
            .copied()
            .filter(|t| !c.machine.state.tenants[t].record.purging())
            .collect();
        let state = c.machine.encode_state()?;
        let session = self
            .handle
            .work
            .begin(id, shard, self.wal.metrics.clone())?;
        c.repairing = Some(Pin {
            at: crate::cluster::wall_ms(),
            id,
            position: c.applied,
            // Retry entries must be frozen with the data, otherwise writes
            // accepted after the cut would be skipped during suffix replay.
            state,
            tenants: tenants.clone(),
            session: session.clone(),
            applied: false,
        });
        let corrupt = c.damaged;
        let image = c.image.clone();
        let images = self.handle.images.clone();
        let views = tenants
            .into_iter()
            .map(|t| {
                let l = &c.machine.live[&t];
                (
                    t,
                    l.db.snapshot(crate::cluster::wall_ms()),
                    l.orders.clone(),
                )
            })
            .collect::<Vec<_>>();
        tokio::task::spawn_blocking(move || {
            let result = (|| -> Result<Inventory> {
                ensure!(!corrupt, Damaged("quarantined storage"));
                if let Some(i) = image {
                    images
                        .verify(&i)
                        .map_err(|_| anyhow::Error::new(Damaged("damaged image")))?;
                }
                let mut parts = Inventory::new();
                for (t, snapshot, orders) in views {
                    let view = source::Frozen { snapshot, orders };
                    parts.insert(t, session.inspect(t, view)?);
                }
                Ok(parts)
            })();
            if let Err(e) = &result {
                tracing::warn!(
                    shard,
                    damaged = e.is::<Damaged>(),
                    "unable to verify slot inventory"
                );
            }
            *session.source.lock() = Some(result);
        });
        Ok(Reply::Pending)
    }
    pub(super) fn replace(
        &mut self,
        revision: u64,
        shard: Shard,
        id: Id,
        parts: Inventory,
    ) -> Result<Reply> {
        ensure!(self.owner(shard, revision), "stale replacement route");
        let c = &mut self.cells[shard as usize];
        let pin = c
            .repairing
            .as_mut()
            .filter(|p| p.id == id && p.session.open.load(Relaxed))
            .context("no active cut")?;
        if pin.applied {
            return Ok(Reply::Done);
        }
        let session = pin.session.clone();
        session.touch();
        let mut target = session.target.lock();
        if let Some(prior) = &*target {
            ensure!(prior == &parts, "replacement digest changed");
            drop(target);
            let Some(built) = session.built.lock().take() else {
                return Ok(Reply::Pending);
            };
            let (mut machine, image) = built?;
            // Tail entries keep full keys, even when the usual WAL uses
            // local dictionary IDs. Old maintenance was suspended at the cut.
            let bytes = self.wal.replay(shard, pin.position, c.applied, |cmd| {
                ensure!(
                    matches!(&cmd, Command::Write { .. } | Command::Install { .. }),
                    "unreplayable suffix"
                );
                let result = machine.apply(cmd)?;
                ensure!(
                    !matches!(result, Reply::Error(_)),
                    "suffix crossed a changed generation"
                );
                Ok(())
            })?;
            self.wal.replace(&image)?;
            c.machine.retire();
            c.machine = machine;
            c.incarnation += 1;
            c.image = Some(image);
            c.bytes = bytes;
            c.damaged = false;
            pin.applied = true;
            self.gc = true;
            self.refresh_records();
            self.report()?;
            return Ok(Reply::Done);
        }
        let mut state: State = wire::decode(&pin.state)?;
        if c.damaged {
            // Repair clients transfer portable data only. Rebuild a lost
            // partition with this node's signed bindings and metadata WAL.
            state.tenants.clear();
            for (tenant, record) in self.cfg.records()? {
                if record.purge_started_at.is_some() {
                    state.tenants.insert(tenant, Partition::new(record));
                    continue;
                }
                let (epoch, rows) = self.wal.schema(tenant)?;
                let metadata = crate::cluster::metadata::plain(&rows);
                let mut p = Partition::new(record);
                p.metadata_version = epoch;
                if !metadata.is_empty() {
                    p.pending_metadata = Some(Arc::new(metadata));
                }
                state.tenants.insert(tenant, p);
            }
        }
        // Install must exclude both a late retried frame and a slow sync.
        let Some(incoming) = session.incoming.try_lock() else {
            return Ok(Reply::Pending);
        };
        let inputs = incoming.clone();
        {
            let source = session.source.lock();
            let local = source.as_ref().and_then(|v| v.as_ref().ok());
            for (t, p) in &parts {
                let available = match inputs.get(t) {
                    Some((wanted, _)) => Some(wanted),
                    None => local.and_then(|src| src.get(t)),
                };
                ensure!(
                    available == Some(p),
                    "missing staged or verified local part"
                );
            }
        }
        ensure!(
            c.damaged || pin.tenants.iter().all(|t| parts.contains_key(t)),
            "replacement would omit a tenant"
        );
        *target = Some(parts.clone());
        drop(incoming);
        drop(target);
        let position = pin.position;
        let images = self.handle.images.clone();
        let indexed = self.cfg.indexed_log;
        tokio::task::spawn_blocking(move || {
            let built = (|| -> Build {
                let mut next = images.empty(shard)?;
                next.state = state;
                for (&t, part) in &parts {
                    ensure!(session.open.load(Relaxed), "replacement expired");
                    let cfg = next.engine(t)?;
                    let dest = tenant_path(next.ensure_work()?.path(), t);
                    fs::create_dir_all(&dest)?;
                    let install =
                        |path: &Path| transfer::install(path, part, &cfg, &dest, true, indexed);
                    let data = match inputs.get(&t) {
                        Some((_, path)) => install(path)?,
                        None => session.with_local(t, part, install)?,
                    };
                    let p = next
                        .state
                        .tenants
                        .get_mut(&t)
                        .context("unknown replacement tenant")?;
                    p.pending_metadata = None;
                    p.sealed_before = data.sealed;
                    next.open_one(t, data.orders)?;
                }
                let image = images.save(&mut next, position)?;
                // Re-read the saved image before acknowledging a coverage
                // proof. This is independent of the live suffix replay.
                let restored = images.load(&image)?;
                for (t, expected) in parts {
                    let live = restored.live.get(&t).context("missing restored tenant")?;
                    let frozen = source::Frozen {
                        snapshot: live.db.snapshot(crate::cluster::wall_ms()),
                        orders: live.orders.clone(),
                    };
                    ensure!(
                        frozen.stream(std::io::sink(), &session.open)? == expected,
                        "replacement readback differs from verified prefix"
                    );
                }
                Ok((restored, image))
            })();
            *session.built.lock() = Some(built);
        });
        Ok(Reply::Pending)
    }
    pub(super) fn retire(&mut self, slot: Shard) -> Result<()> {
        let c = &mut self.cells[slot as usize];
        ensure!(!c.busy() && !c.damaged, "slot not ready for retirement");
        if c.machine.live.is_empty() {
            return Ok(());
        }
        let mut next = self.handle.images.empty(slot)?;
        next.state.tenants.clear();
        for (&t, old) in &c.machine.state.tenants {
            let mut p = Partition::new(old.record.clone());
            p.metadata_version = old.metadata_version;
            p.pending_metadata = c
                .machine
                .live
                .get(&t)
                .map(|l| l.db.snapshot(0).metadata())
                .or_else(|| old.pending_metadata.clone());
            next.state.tenants.insert(t, p);
        }
        let image = self.handle.images.save(&mut next, c.applied)?;
        self.wal.replace(&image)?;
        c.machine.retire();
        c.machine = next;
        c.handoff_verified = None;
        c.incarnation += 1;
        c.image = Some(image);
        c.bytes = 0;
        self.gc = true;
        Ok(())
    }
}

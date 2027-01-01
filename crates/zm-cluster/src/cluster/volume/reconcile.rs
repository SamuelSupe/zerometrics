//! Repair pin, portable stream hashing, block serving, atomic slot replacement, and backup captures.
use super::*;
use crate::cluster::Orders;
use crate::cluster::archive::Backup;
use crate::cluster::machine::{State, tenant_path};
use crate::cluster::snapshot::{self, PIECE, PinGuard};
use crate::cluster::wire::{self, Digest, RepairBlock};
use crate::storage::Snapshot;
use crate::storage::object::{
    Damaged,
    transfer::{self, Piece},
};
use ring::digest::{Context as Sha256, SHA256};
use std::collections::btree_map::Entry;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::{Weak, atomic::AtomicBool};

type Inventory = BTreeMap<TenantId, Piece>;
type Build = Result<(Machine, Image, PinGuard)>;

struct Measure<W>(W, Sha256, u64);
impl<W: Write> Write for Measure<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = self.0.write(data)?;
        self.1.update(&data[..n]);
        self.2 += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

struct Frozen(Snapshot, Arc<RwLock<Orders>>);
impl Frozen {
    fn stream(&self, out: impl Write, open: impl Fn() -> bool) -> Result<Piece> {
        let mut m = Measure(out, Sha256::new(&SHA256), 0);
        self.0.stream_tenant(&mut m, Some(&self.1), open)?;
        Ok(Piece {
            digest: m.1.finish().as_ref().try_into()?,
            size: m.2,
        })
    }
}

fn prune_entries(dir: &Path, pfx: &str, dirs: bool, keep: Option<&Path>) -> Result<()> {
    for e in fs::read_dir(dir)? {
        let e = e?;
        let (ft, p) = (e.file_type()?, e.path());
        let ok = if dirs { ft.is_dir() } else { ft.is_file() };
        if ok && e.file_name().to_string_lossy().starts_with(pfx) && keep != Some(p.as_path()) {
            if dirs {
                fs::remove_dir_all(p)?;
            } else {
                fs::remove_file(p)?;
            }
        }
    }
    Ok(())
}
fn read_piece_block(path: &Path, offset: u64, exact: Option<u64>) -> Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let n = exact.unwrap_or(file.metadata()?.len());
    let ok = offset < n || (exact.is_none() && offset == n);
    ensure!(ok, "invalid download offset");
    file.seek(SeekFrom::Start(offset))?;
    let mut data = vec![0; (n - offset).min(PIECE as u64) as usize];
    file.read_exact(&mut data)?;
    Ok(data)
}

enum Part {
    Pinned(Arc<Frozen>, Piece),
    Preparing,
    Ready,
    Failed,
}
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
    exports: Mutex<BTreeMap<TenantId, Part>>,
    metrics: Arc<Metrics>,
    target: Mutex<Option<Inventory>>,
    built: Mutex<Option<Build>>,
    incoming: Mutex<BTreeMap<TenantId, (Piece, PathBuf)>>,
}
impl Session {
    fn is_open(&self) -> bool {
        self.open.load(Relaxed)
    }
    fn touch(&self) {
        *self.at.lock() = Tick::now();
    }
    fn outgoing(&self, t: TenantId) -> PathBuf {
        self.root.path().join(format!("{t}.zmt"))
    }
    fn inspect(&self, tenant: TenantId, view: Frozen) -> Result<Piece> {
        let piece = view.stream(io::sink(), || self.is_open())?;
        self.metrics
            .repair_inventory_bytes
            .fetch_add(piece.size, Relaxed);
        let entry = Part::Pinned(Arc::new(view), piece.clone());
        self.exports.lock().insert(tenant, entry);
        Ok(piece)
    }
    fn with_local<T>(
        &self,
        t: TenantId,
        p: &Piece,
        f: impl FnOnce(&Path) -> Result<T>,
    ) -> Result<T> {
        let view = match self.exports.lock().get(&t) {
            Some(Part::Pinned(v, d)) if d == p => Some(v.clone()),
            Some(Part::Ready) => None,
            _ => bail!("local cut unavailable"),
        };
        if let Some(v) = view {
            let tmp = tempfile::NamedTempFile::new_in(&self.root)?;
            let got = v.stream(BufWriter::new(tmp.as_file()), || self.is_open())?;
            ensure!(&got == p, "local contents changed");
            f(tmp.path())
        } else {
            f(&self.outgoing(t))
        }
    }
    fn readable(self: &Arc<Self>, tenant: TenantId) -> Result<bool> {
        let mut parts = self.exports.lock();
        let part = parts.get_mut(&tenant).context("no repair snapshot")?;
        match part {
            Part::Preparing => return Ok(false),
            Part::Ready => return Ok(true),
            Part::Failed => bail!("unable to reconstruct repair snapshot"),
            Part::Pinned(..) => {}
        }
        let Part::Pinned(view, exp) = std::mem::replace(part, Part::Preparing) else {
            unreachable!()
        };
        drop(parts);
        let s = self.clone();
        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<()> {
                let out = BufWriter::new(File::create_new(s.outgoing(tenant))?);
                let act = view.stream(out, || s.is_open())?;
                ensure!(act == exp, "pinned repair contents changed");
                s.metrics.repair_staged_bytes.fetch_add(act.size, Relaxed);
                Ok(())
            })();
            let st = match res {
                Ok(()) => Part::Ready,
                Err(e) => {
                    tracing::warn!(%tenant, slot = s.shard, %e, "stage failed");
                    Part::Failed
                }
            };
            s.exports.lock().insert(tenant, st);
        });
        Ok(false)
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
        prune_entries(&root, "out-", true, None)?;
        Ok(Arc::new(Self {
            root,
            sessions: Mutex::default(),
            stopping: false.into(),
        }))
    }
    fn remove_matching(&self, pfx: &str) -> Result<()> {
        ensure!(self.sessions.lock().is_empty(), "active transfer");
        prune_entries(&self.root, pfx, false, None)?;
        snapshot::sync_dir(&self.root)
    }
    pub(super) fn clear_staging(&self) -> Result<()> {
        self.remove_matching("incoming-")
    }
    pub(super) fn purge(&self, t: TenantId) -> Result<()> {
        self.remove_matching(&format!("incoming-{t}-"))
    }
    fn begin(&self, id: Id, shard: Shard, metrics: Arc<Metrics>) -> Result<Arc<Session>> {
        let mut ss = self.sessions.lock();
        ensure!(!ss.contains_key(&id) && ss.len() < 64, "repair busy");
        let mut b = tempfile::Builder::new();
        let root = b.prefix("out-").tempdir_in(&self.root)?;
        let s = Arc::new(Session {
            shard,
            root,
            at: Mutex::new(Tick::now()),
            open: true.into(),
            metrics,
            source: Default::default(),
            exports: Default::default(),
            target: Default::default(),
            built: Default::default(),
            incoming: Default::default(),
        });
        ss.insert(id, Arc::downgrade(&s));
        Ok(s)
    }
    fn lookup(&self, id: Id) -> Result<Arc<Session>> {
        let s = self.sessions.lock().get(&id).and_then(Weak::upgrade);
        let s = s.filter(|s| s.is_open()).context("repair expired")?;
        s.touch();
        Ok(s)
    }
    pub(in crate::cluster) fn retain(&self, id: Id) -> Result<Reply> {
        self.lookup(id)?;
        Ok(Reply::Done)
    }
    fn block(s: &Arc<Session>, t: TenantId, off: u64) -> Result<Option<Vec<u8>>> {
        s.readable(t)?
            .then(|| read_piece_block(&s.outgoing(t), off, None))
            .transpose()
    }
    pub(in crate::cluster) fn fetch(
        &self,
        id: Id,
        t: TenantId,
        off: u64,
        known: Option<Digest>,
    ) -> Result<Reply> {
        let Some(d) = Self::block(&self.lookup(id)?, t, off)? else {
            return Ok(Reply::Pending);
        };
        if d.len() == PIECE && known.is_some_and(|k| k == wire::sha256(&d)) {
            return Ok(Reply::Unchanged);
        }
        Ok(Reply::Data(d))
    }
    pub(in crate::cluster) fn upload(
        &self,
        id: Id,
        t: TenantId,
        part: Piece,
        off: u64,
        block: RepairBlock,
    ) -> Result<Reply> {
        let s = self.lookup(id)?;
        let blk = match block {
            RepairBlock::Data(d) => d,
            RepairBlock::CopyLocal(exp) => {
                let Some(d) = Self::block(&s, t, off)? else {
                    return Ok(Reply::Pending);
                };
                let ok = d.len() == PIECE && wire::sha256(&d) == exp;
                ensure!(ok, "local block mismatch");
                d
            }
        };
        let end = off.checked_add(blk.len() as u64);
        let ok = part.size > 0 && blk.len() <= PIECE && end.is_some_and(|n| n <= part.size);
        ensure!(ok, "bad chunk");
        let mut inc = s.incoming.lock();
        let active = s.is_open() && s.target.lock().is_none();
        ensure!(active, "repair expired or installing");
        let (wanted, path) = match inc.entry(t) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let pfx = format!("incoming-{t}-{}-", s.shard);
                let name = format!("{pfx}{}", snapshot::name(&part.digest));
                let next = self.root.join(name);
                prune_entries(&self.root, &pfx, false, Some(&next))?;
                e.insert((part.clone(), next))
            }
        };
        ensure!(*wanted == part, "different staged piece");
        let mut opt = File::options();
        opt.create(true).read(true).write(true);
        let mut f = opt.open(&*path)?;
        let mut n = f.metadata()?.len();
        if n > part.size || (n == part.size && part.verify(path).is_err()) {
            f.set_len(0)?;
            n = 0;
        }
        if off == n && !blk.is_empty() {
            f.seek(SeekFrom::Start(n))?;
            zm_core::io_uring::write_all_and_sync(&f, &blk, true)?;
            n += blk.len() as u64;
            if off == 0 {
                snapshot::sync_dir(&self.root)?;
            }
            if n == part.size {
                part.verify(path)?;
            }
            #[cfg(feature = "fault-injection")]
            {
                let dir = self.root.parent().unwrap_or(Path::new("."));
                crate::cluster::pause_before(dir, "REPAIR_ACK", n)?;
            }
        }
        Ok(Reply::Offset(n))
    }
    fn close(&self, pin: &Pin) -> bool {
        let (s, mut ss) = (&pin.session, self.sessions.lock());
        s.open.store(false, Relaxed);
        if Arc::strong_count(s) != 1 {
            return false;
        }
        ss.remove(&pin.id);
        drop(ss);
        if pin.applied {
            s.incoming
                .lock()
                .values()
                .for_each(|(_, p)| _ = fs::remove_file(p));
        }
        true
    }
}

struct BackupFiles {
    root: tempfile::TempDir,
    parts: Mutex<BTreeMap<Shard, Inventory>>,
    error: AtomicBool,
    copying: AtomicBool,
    open: AtomicBool,
}
impl BackupFiles {
    fn path(&self, s: Shard, t: TenantId) -> PathBuf {
        self.root.path().join(format!("{s}-{t}.zmt"))
    }
}
pub(super) struct Capture {
    pub stamp: Backup,
    files: Arc<BackupFiles>,
}
impl Drop for Capture {
    fn drop(&mut self) {
        self.files.open.store(false, Relaxed);
    }
}
impl Capture {
    pub(super) fn busy(&self) -> bool {
        self.files.copying.load(Relaxed)
    }
    pub(super) fn inventory(&self, s: Shard) -> Result<Reply> {
        ensure!(!self.files.error.load(Relaxed), "backup encoding failed");
        let p = self.files.parts.lock().get(&s).cloned();
        Ok(p.map_or(Reply::Pending, Reply::Inventory))
    }
    pub(super) fn fetch(&self, s: Shard, t: TenantId, off: u64) -> Result<Reply> {
        let parts = self.files.parts.lock();
        let sz = parts.get(&s).and_then(|m| m.get(&t)).map(|p| p.size);
        drop(parts);
        let sz = sz.context("unavailable backup part")?;
        let path = self.files.path(s, t);
        Ok(Reply::Data(read_piece_block(&path, off, Some(sz))?))
    }
}

impl Volume {
    pub(super) fn expire_repairs(&mut self) {
        let work = &self.handle.work;
        for c in all_cells(&mut self.groups) {
            if let Some(pin) = &c.repairing
                && (!pin.session.is_open()
                    || pin.session.at.lock().elapsed() > Duration::from_secs(45))
                && work.close(pin)
            {
                c.repairing = None;
                self.gc = true;
            }
        }
    }
    pub(super) fn release(&mut self, id: Id, at: Option<i64>, ho: bool, rc: bool) -> Result<()> {
        let mut retire = None;
        let steady = self.previous.is_none() && self.route.pending.is_none();
        let (work, route, node) = (&self.handle.work, &self.route, self.node);
        let grace = self.cfg.resources.handoff_grace_secs;
        for c in all_cells(&mut self.groups) {
            let Some(pin) = &c.repairing else { continue };
            if pin.id != id {
                continue;
            }
            if let Some(v) = at {
                c.verified_at = v.min(pin.at);
            }
            let unchanged = c.applied == pin.position;
            if work.close(pin) {
                c.repairing = None;
                c.recheck_until = rc.then(|| Tick::now() + Duration::from_secs(2));
                let s = c.machine.shard;
                let ok = ho
                    && at.is_some()
                    && unchanged
                    && steady
                    && route.hint(s, node)
                    && !c.machine.live.is_empty()
                    && !c.damaged;
                if ok {
                    let prev = c.handoff_verified.filter(|(p, _)| *p == c.applied);
                    match prev {
                        Some((_, t)) if t.elapsed().as_secs() >= grace => retire = Some(s),
                        Some(_) => {}
                        None => c.handoff_verified = Some((c.applied, Tick::now())),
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
    pub(super) fn inspect(&mut self, rev: u64, shard: Shard, id: Id) -> Result<Reply> {
        let avail = self.capture.is_none() && self.owner(shard, rev);
        ensure!(avail, "slot unavailable for repair");
        let (work, images) = (self.handle.work.clone(), self.handle.images.clone());
        let metrics = self.wal.metrics.clone();
        let c = self.cell_mut(shard);
        if let Some(pin) = &c.repairing {
            ensure!(pin.id == id && pin.session.is_open(), "slot already pinned");
            pin.session.touch();
            return Ok(match pin.session.source.lock().as_ref() {
                None => Reply::Pending,
                Some(Ok(v)) => Reply::Inventory(v.clone()),
                Some(Err(e)) if e.is::<Damaged>() => Reply::Corrupt,
                Some(Err(_)) => Reply::Error("repair inspection unavailable".into()),
            });
        }
        if c.cutting {
            return Ok(Reply::Pending);
        }
        let ts = c.tenants();
        let idle = ts.values().all(|p| p.record.restoring.is_none());
        ensure!(idle, "tenant op in progress");
        let keep = |t: &&TenantId| !ts[t].record.purging();
        let tenants: Vec<_> = c.machine.live.keys().filter(keep).copied().collect();
        let (state, now) = (c.machine.encode_state()?, wall_ms());
        let session = work.begin(id, shard, metrics)?;
        let (corrupt, img) = (c.damaged, c.image.clone());
        let snap = |&t: &TenantId| {
            let l = &c.machine.live[&t];
            (t, Frozen(l.db.snapshot(now), l.orders.clone()))
        };
        let views: Vec<_> = tenants.iter().map(snap).collect();
        let pin = Pin {
            at: now,
            id,
            position: c.applied,
            state,
            tenants,
            session: session.clone(),
            applied: false,
        };
        c.repairing = Some(pin);
        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<Inventory> {
                ensure!(!corrupt, Damaged("quarantined storage"));
                if let Some(i) = img {
                    let bad = |_| anyhow::Error::new(Damaged("damaged image"));
                    images.verify(&i).map_err(bad)?;
                }
                let run = |(t, f)| Ok((t, session.inspect(t, f)?));
                views.into_iter().map(run).collect()
            })();
            if let Err(e) = &res {
                let damaged = e.is::<Damaged>();
                tracing::warn!(shard, damaged, "verify inventory failed");
            }
            *session.source.lock() = Some(res);
        });
        Ok(Reply::Pending)
    }
    pub(super) fn replace(
        &mut self,
        rev: u64,
        s: Shard,
        id: Id,
        parts: Inventory,
    ) -> Result<Reply> {
        ensure!(self.owner(s, rev), "stale replacement route");
        let (wal, cfg) = (self.wal.clone(), self.cfg.clone());
        let images = self.handle.images.clone();
        let c = self.cell_mut(s);
        let pin = c.repairing.as_mut();
        let pin = pin
            .filter(|p| p.id == id && p.session.is_open())
            .context("no active cut")?;
        if pin.applied {
            return Ok(Reply::Done);
        }
        let (session, pos) = (pin.session.clone(), pin.position);
        session.touch();
        let mut target = session.target.lock();
        if let Some(prior) = &*target {
            ensure!(prior == &parts, "replacement digest changed");
            drop(target);
            let Some(built) = session.built.lock().take() else {
                return Ok(Reply::Pending);
            };
            let (mut machine, image, _guard) = built?;
            let bytes = wal.replay(s, pos, c.applied, |cmd| {
                let ok = matches!(&cmd, Command::Write { .. } | Command::Install { .. });
                ensure!(ok, "unreplayable suffix");
                let applied = !matches!(machine.apply(cmd)?, Reply::Error(_));
                ensure!(applied, "suffix crossed gen");
                Ok(())
            })?;
            wal.replace(&image)?;
            pin.applied = true;
            c.install_machine(machine, image, bytes);
            c.damaged = false;
            drop(_guard);
            self.gc = true;
            self.refresh_records();
            self.report()?;
            return Ok(Reply::Done);
        }
        let mut state: State = wire::decode(&pin.state)?;
        if c.damaged {
            state.tenants.clear();
            for (t, rec) in cfg.records()? {
                let mut p = Partition::new(rec);
                if p.record.purge_started_at.is_none() {
                    let (ep, rows) = wal.schema(t)?;
                    let meta = crate::cluster::metadata::plain(&rows);
                    p.metadata_version = ep;
                    p.pending_metadata = (!meta.is_empty()).then(|| Arc::new(meta));
                }
                state.tenants.insert(t, p);
            }
        }
        let Some(inc) = session.incoming.try_lock() else {
            return Ok(Reply::Pending);
        };
        let inputs = inc.clone();
        {
            let src = session.source.lock();
            let local = src.as_ref().and_then(|v| v.as_ref().ok());
            for (t, p) in &parts {
                let inc_p = inputs.get(t).map(|(w, _)| w);
                let got = inc_p.or_else(|| local.and_then(|m| m.get(t)));
                ensure!(got == Some(p), "missing part");
            }
        }
        let all = pin.tenants.iter().all(|t| parts.contains_key(t));
        ensure!(c.damaged || all, "replacement omits tenant");
        *target = Some(parts.clone());
        drop((inc, target));
        let indexed = cfg.indexed_log;
        tokio::task::spawn_blocking(move || {
            let built = (|| -> Build {
                let mut next = images.empty(s)?;
                next.state = state;
                for (&t, part) in &parts {
                    ensure!(session.is_open(), "replacement expired");
                    let eng = next.engine(t)?;
                    let dest = tenant_path(next.ensure_work()?.path(), t);
                    fs::create_dir_all(&dest)?;
                    let install = |p: &Path| transfer::install(p, part, &eng, &dest, true, indexed);
                    let data = match inputs.get(&t) {
                        Some((_, p)) => install(p)?,
                        None => session.with_local(t, part, install)?,
                    };
                    let p = next.state.tenants.get_mut(&t).context("unknown tenant")?;
                    (p.pending_metadata, p.sealed_before) = (None, data.sealed);
                    next.open_one(t, data.orders)?;
                }
                let (img, pin_guard) = images.save_pin(&mut next, pos)?;
                let restored = images.load(&img)?;
                for (t, exp) in parts {
                    let l = restored.live.get(&t).context("missing restored tenant")?;
                    let f = Frozen(l.db.snapshot(wall_ms()), l.orders.clone());
                    let got = f.stream(io::sink(), || session.is_open())?;
                    ensure!(got == exp, "readback mismatch");
                }
                Ok((restored, img, pin_guard))
            })();
            *session.built.lock() = Some(built);
        });
        Ok(Reply::Pending)
    }
    pub(super) fn retire(&mut self, slot: Shard) -> Result<()> {
        let (images, wal) = (self.handle.images.clone(), self.wal.clone());
        let c = self.cell_mut(slot);
        ensure!(!c.busy() && !c.damaged, "slot not ready for retirement");
        if c.machine.live.is_empty() {
            return Ok(());
        }
        let mut next = images.empty(slot)?;
        let mk = |(&t, old): (&TenantId, &Partition)| {
            let mut p = Partition::new(old.record.clone());
            p.metadata_version = old.metadata_version;
            let meta = c.machine.live.get(&t).map(|l| l.db.snapshot(0).metadata());
            p.pending_metadata = meta.or_else(|| old.pending_metadata.clone());
            (t, p)
        };
        next.state.tenants = c.tenants().iter().map(mk).collect();
        let (img, pin) = images.save_pin(&mut next, c.applied)?;
        wal.replace(&img)?;
        c.install_machine(next, img, 0);
        c.handoff_verified = None;
        drop(pin);
        self.gc = true;
        Ok(())
    }
    pub(super) fn capture(&mut self, stamp: Backup, rev: u64) -> Result<Reply> {
        let ok = self.route.pending.is_none()
            && rev == self.route.revision()
            && !stamp.ready
            && stamp.valid();
        ensure!(ok, "obsolete backup cut");
        if let Some(a) = &self.capture {
            ensure!(a.stamp.id == stamp.id, "backup in progress");
            return Ok(Reply::Done);
        }
        if self.cells().any(Cell::busy) {
            return Ok(Reply::Pending);
        }
        let (node, route, mut views) = (self.node, &self.route, Vec::new());
        for c in all_cells(&mut self.groups) {
            let slot = c.machine.shard;
            if !route.owners(slot).contains(&node) {
                continue;
            }
            let ts = &c.machine.state.tenants;
            let idle = ts
                .values()
                .all(|p| p.record.restoring.is_none() && !p.record.purging());
            ensure!(!c.damaged && idle, "unclean source");
            let mut cut = vec![];
            for (&t, l) in &mut c.machine.live {
                if !ts[&t].record.tenant.policy.tiers.is_empty()
                    && !l.db.prepare_backup(stamp.at)?
                {
                    return Ok(Reply::Pending);
                }
                let s = l.db.snapshot(stamp.at);
                if s.series_count() > 0 {
                    cut.push((t, Frozen(s, l.orders.clone())));
                }
            }
            views.push((slot, cut));
        }
        let dir = self.wal.root.path.join("repair");
        let mut b = tempfile::Builder::new();
        let root = b.prefix("out-backup-").tempdir_in(dir)?;
        let files = Arc::new(BackupFiles {
            root,
            error: false.into(),
            copying: true.into(),
            open: true.into(),
            parts: Default::default(),
        });
        self.capture = Some(Capture {
            stamp: stamp.clone(),
            files: files.clone(),
        });
        #[cfg(feature = "fault-injection")]
        let wal_root = self.wal.root.path.clone();
        tokio::task::spawn_blocking(move || {
            let res = (|| -> Result<()> {
                #[cfg(feature = "fault-injection")]
                crate::cluster::pause_before(&wal_root, "BACKUP_ENCODE", rev)?;
                let valid = || files.open.load(Relaxed) && stamp.valid();
                for (slot, cut) in views {
                    ensure!(valid(), "snapshot released");
                    let mut parts = BTreeMap::new();
                    for (t, f) in cut {
                        let out = BufWriter::new(File::create_new(files.path(slot, t))?);
                        parts.insert(t, f.stream(out, valid)?);
                    }
                    files.parts.lock().insert(slot, parts);
                }
                Ok(())
            })();
            if let Err(e) = res {
                files.error.store(true, Relaxed);
                tracing::warn!(%e, "backup cut failed");
            }
            files.copying.store(false, Relaxed);
        });
        Ok(Reply::Done)
    }
    pub(super) fn archive(&mut self, id: Id) -> Result<&mut Capture> {
        let cap = self
            .capture
            .as_mut()
            .filter(|v| v.stamp.id == id && v.stamp.valid());
        cap.context("backup cut unavailable")
    }
}

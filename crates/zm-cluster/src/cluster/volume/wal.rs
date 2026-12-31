//! v6 Control/Data Split WAL:
//! - Control-plane state (`NODE`, `CUT`, `END`, `DESCRIPTIONS`, `OWNED`, `RETIRED`,
//!   `RECOVER`) stays ACID in `WAL.redb` (tables `*_06`).
//! - Sample data writes bypass `WAL.redb` completely and append directly to per-group
//!   CRC32-framed segmented logs `root/wal/g{gid:02}-seg-{seq:08}.log`, with O(1)
//!   segment `unlink()` reclamation after checkpoints advance.
mod segments;
use super::*;
use crate::cluster::{snapshot, wire};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use segments::{MAX_BUNDLE, RecordLoc, SegGroup, WalRecordRef, encode_frame};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use crate::cluster::config::{ASYNC_FLUSH_BYTES, ASYNC_FLUSH_MS};
use crate::cluster::wire::Digest;
use crate::storage::object::Reference;

const DESCRIPTIONS: TableDefinition<u64, &[u8]> = TableDefinition::new("descriptions_06");
const OWNED: TableDefinition<(u32, u64, &[u8]), &[u8]> = TableDefinition::new("objects_06");
const RETIRED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("retired_objects_06");
const CUT: TableDefinition<u32, &[u8]> = TableDefinition::new("cuts_06");
const NODE: TableDefinition<u32, &[u8]> = TableDefinition::new("identity_06");
const RECOVER: TableDefinition<u32, u8> = TableDefinition::new("unverified_06");
const END: TableDefinition<u32, u64> = TableDefinition::new("last_06");

pub(in crate::cluster) struct Root {
    _lock: File,
    pub path: PathBuf,
    identity: Vec<u8>,
}
impl Root {
    pub fn open(root: &Path, cfg: &Deployment, id: NodeId, init: bool, kind: &str) -> Result<Self> {
        if init {
            fs::create_dir_all(root)?;
            if let Some(p) = root.parent().filter(|p| !p.as_os_str().is_empty()) {
                snapshot::sync_dir(p)?;
            }
        }
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("LOCK"))?;
        fs2::FileExt::try_lock_exclusive(&lock).context("volume already in use")?;
        let identity = wire::encode(&(kind, id, cfg.layout(), cfg.indexed_log))?;
        if init {
            ensure!(
                fs::read_dir(root)?.all(|e| e.is_ok_and(|v| v.file_name() == "LOCK")),
                "bootstrap requires an empty volume"
            );
        } else {
            ensure!(
                fs::read(root.join("IDENTITY"))
                    .context("uninitialized volume, use explicit bootstrap")?
                    == identity,
                "node identity, storage format or deployment changed"
            );
        }
        Ok(Self {
            _lock: lock,
            path: root.into(),
            identity,
        })
    }
    pub fn publish(&self) -> Result<()> {
        snapshot::atomic(&self.path.join("IDENTITY"), &self.identity)
    }
}

fn pack<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    let raw = wire::encode(value)?;
    let mut out = Vec::with_capacity(32 + raw.len());
    out.extend_from_slice(&wire::sha256(&raw));
    out.extend_from_slice(&lz4_flex::compress_prepend_size(&raw));
    Ok(out)
}
fn unpack<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T> {
    ensure!(
        data.len() >= 36 && u32::from_le_bytes(data[32..36].try_into()?) <= 512 << 20,
        "invalid WAL length"
    );
    let raw = lz4_flex::decompress_size_prepended(&data[32..])?;
    ensure!(wire::sha256(&raw) == data[..32], "WAL checksum mismatch");
    wire::decode(&raw)
}

pub(super) struct Wal {
    db: Database,
    grouped: bool,
    asynchronous: bool,
    group_count: usize,
    groups: Vec<Mutex<SegGroup>>,
    cut_indices: Mutex<BTreeMap<Shard, u64>>,
    // CUT is authoritative. This bounded work list is rebuilt from CUT and
    // segmented WAL on open, so a crash can only leave an already-covered prefix.
    trimming: Mutex<BTreeMap<Shard, u64>>,
    pub root: Root,
    pub volume: Id,
    origin: Mutex<Option<Digest>>,
    pub retired: Mutex<BTreeMap<Digest, (i64, Reference)>>,
    pub(super) metrics: Arc<Metrics>,
}

impl Wal {
    pub fn open(
        path: &Path,
        net: &Network,
        id: NodeId,
        mount: super::Mount,
        group_count: usize,
    ) -> Result<(Self, Route)> {
        let init = mount != super::Mount::Existing;
        let cfg = &net.cfg;
        let group_count = group_count.max(1);
        let root = Root::open(path, cfg, id, init, "storage")?;
        let wal_dir = path.join("wal");
        fs::create_dir_all(&wal_dir)?;
        let file = path.join("WAL.redb");
        let mut builder = Database::builder();
        builder.set_cache_size((cfg.resources.working_set_mib / 32).clamp(8, 32) << 20);
        let db = if init {
            builder.create(file)?
        } else {
            builder.open(file)?
        };
        let mut format = root.identity.clone();
        if cfg.grouped_log {
            format.extend_from_slice(b"/grouped-wal/2");
        } else {
            format.extend_from_slice(b"/seg-wal/2");
        }
        let (route, group_count) = if init {
            let route = cfg.route()?;
            let mut tx = db.begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            {
                let mut info = tx.open_table(NODE)?;
                info.insert(0, format.as_slice())?;
                info.insert(1, pack(&route)?.as_slice())?;
                info.insert(2, pack(&cfg.records()?)?.as_slice())?;
                info.insert(3, pack(&cfg.node(id)?.volume()?)?.as_slice())?;
                info.insert(5, pack(&(cfg.generation, cfg.digest))?.as_slice())?;
                info.insert(6, pack(&(group_count as u32))?.as_slice())?;
                tx.open_table(DESCRIPTIONS)?;
                let mut pending = tx.open_table(RECOVER)?;
                if mount == super::Mount::Recover {
                    for slot in 0..route.ring.slots {
                        if route.owners(slot).contains(&id) {
                            pending.insert(slot, 1)?;
                        }
                    }
                }
                tx.open_table(OWNED)?;
                tx.open_table(RETIRED)?;
                tx.open_table(CUT)?;
                tx.open_table(END)?;
            }
            tx.commit()?;
            snapshot::sync_dir(&wal_dir)?;
            root.publish()?;
            (route, group_count)
        } else {
            let tx = db.begin_read()?;
            let table = tx.open_table(NODE)?;
            let id = table.get(0)?.context("missing WAL identity")?;
            ensure!(id.value() == format, "WAL format changed");
            let (generation, digest): (u64, Digest) =
                unpack(table.get(5)?.context("missing generation guard")?.value())?;
            ensure!(
                (generation == cfg.generation && digest == cfg.digest)
                    || (generation + 1 == cfg.generation
                        && snapshot::name(&digest) == cfg.parent_digest),
                "storage rejected configuration rollback, gap or fork"
            );
            let stored_groups = table
                .get(6)?
                .map(|v| unpack::<u32>(v.value()))
                .transpose()?
                .map_or(group_count, |n| (n as usize).max(1));
            (
                unpack(table.get(1)?.context("missing route")?.value())?,
                stored_groups,
            )
        };
        if route.ring.version == cfg.generation {
            route.validate(cfg)?;
        }
        let volume = unpack::<Id>(
            db.begin_read()?
                .open_table(NODE)?
                .get(3)?
                .context("missing device id")?
                .value(),
        )?;
        ensure!(volume == cfg.node(id)?.volume()?, "wrong volume identity");
        ensure!(
            net.local_volume.set(volume).is_ok(),
            "volume already mounted"
        );
        let origin = db
            .begin_read()?
            .open_table(NODE)?
            .get(4)?
            .map(|v| unpack(v.value()))
            .transpose()?;
        let mut retired = BTreeMap::new();
        let mut cut_indices = BTreeMap::new();
        let mut end_hints = BTreeMap::new();
        {
            let rtx = db.begin_read()?;
            for item in rtx.open_table(RETIRED)?.iter()? {
                let (_, v) = item?;
                let (at, r): (i64, Reference) = unpack(v.value())?;
                retired.insert(r.digest, (at, r));
            }
            for item in rtx.open_table(CUT)?.iter()? {
                let (k, v) = item?;
                let img: Image = unpack(v.value())?;
                cut_indices.insert(k.value(), img.index);
            }
            for item in rtx.open_table(END)?.iter()? {
                let (k, v) = item?;
                end_hints.insert(k.value(), v.value());
            }
        }
        let mut groups = Vec::with_capacity(group_count);
        for gid in 0..group_count {
            let group_ends: BTreeMap<Shard, u64> = end_hints
                .iter()
                .filter(|&(&s, _)| (s as usize) % group_count == gid)
                .map(|(&s, &e)| (s, e))
                .collect();
            groups.push(Mutex::new(SegGroup::open(
                wal_dir.clone(),
                gid,
                &group_ends,
            )?));
        }
        Ok((
            Self {
                retired: Mutex::new(retired),
                root,
                db,
                volume,
                origin: Mutex::new(origin),
                metrics: net.metrics.clone(),
                grouped: cfg.grouped_log,
                asynchronous: cfg.write_mode.asynchronous(),
                group_count,
                groups,
                cut_indices: Mutex::new(cut_indices),
                trimming: Mutex::default(),
            },
            route,
        ))
    }

    pub(super) fn group_count(&self) -> usize {
        self.group_count
    }

    pub(super) fn group_of(&self, slot: Shard) -> usize {
        (slot as usize) % self.group_count
    }

    pub(super) fn origin(&self) -> Option<Digest> {
        *self.origin.lock()
    }

    pub(super) fn schema(&self, id: TenantId) -> Result<(u64, crate::cluster::metadata::Values)> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(DESCRIPTIONS)?;
        Ok(table
            .get(id.get())?
            .map(|b| unpack(b.value()))
            .transpose()?
            .unwrap_or_default())
    }
    pub(super) fn set_schema(
        &self,
        id: TenantId,
        version: u64,
        rows: &crate::cluster::metadata::Values,
    ) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        if rows.is_empty() {
            tx.open_table(DESCRIPTIONS)?.remove(id.get())?;
        } else {
            tx.open_table(DESCRIPTIONS)?
                .insert(id.get(), pack(&(version, rows))?.as_slice())?;
        }
        tx.commit()?;
        Ok(())
    }
    pub(super) fn guard(&self, cfg: &Deployment) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.open_table(NODE)?
            .insert(5, pack(&(cfg.generation, cfg.digest))?.as_slice())?;
        tx.commit()?;
        Ok(())
    }
    pub fn commission(
        &self,
        route: &Route,
        records: &BTreeMap<TenantId, crate::tenant::Record>,
        node: NodeId,
        recovering: bool,
    ) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            let mut info = tx.open_table(NODE)?;
            info.insert(1, pack(route)?.as_slice())?;
            info.insert(2, pack(records)?.as_slice())?;
            let mut pending = tx.open_table(RECOVER)?;
            if recovering {
                for s in 0..route.ring.slots {
                    if route.owners(s).contains(&node) {
                        pending.insert(s, 1)?;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(())
    }
    pub fn quarantine(&self, slot: Shard) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.open_table(RECOVER)?.insert(slot, 1)?;
        tx.commit()?;
        Ok(())
    }
    pub(super) fn vacate(&self, records: &BTreeMap<TenantId, crate::tenant::Record>) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            use redb::ReadableTableMetadata;
            ensure!(
                tx.open_table(OWNED)?.is_empty()?
                    && tx.open_table(RETIRED)?.is_empty()?
                    && tx.open_table(RECOVER)?.is_empty()?,
                "unfinished object cleanup or damaged slot"
            );
            let mut info = tx.open_table(NODE)?;
            info.insert(2, pack(records)?.as_slice())?;
            info.remove(4)?;
            tx.open_table(END)?.retain(|_, _| false)?;
            tx.open_table(CUT)?.retain(|_, _| false)?;
            tx.open_table(DESCRIPTIONS)?.retain(|_, _| false)?;
        }
        tx.commit()?;
        for group in &self.groups {
            group.lock().clear_all()?;
        }
        *self.origin.lock() = None;
        self.cut_indices.lock().clear();
        self.trimming.lock().clear();
        self.metrics.journal_retiring_slots.store(0, Relaxed);
        Ok(())
    }
    pub fn damaged(&self) -> Result<BTreeSet<Shard>> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(RECOVER)?;
        let mut slots = BTreeSet::new();
        for e in table.iter()? {
            slots.insert(e?.0.value());
        }
        for group in &self.groups {
            slots.extend(&group.lock().corrupt_slots);
        }
        Ok(slots)
    }
    pub fn mark_origin(&self, digest: Digest) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.open_table(NODE)?.insert(4, pack(&digest)?.as_slice())?;
        tx.commit()?;
        *self.origin.lock() = Some(digest);
        Ok(())
    }
    pub fn records(&self) -> Result<BTreeMap<TenantId, crate::tenant::Record>> {
        unpack(
            self.db
                .begin_read()?
                .open_table(NODE)?
                .get(2)?
                .context("missing tenant bootstrap")?
                .value(),
        )
    }
    pub fn route(&self, route: &Route) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.open_table(NODE)?.insert(1, pack(route)?.as_slice())?;
        tx.commit()?;
        Ok(())
    }
    pub fn recover(&self, slot: Shard) -> Result<(Option<Image>, u64)> {
        let tx = self.db.begin_read()?;
        let end_db = tx.open_table(END)?.get(slot)?.map_or(0, |v| v.value());
        let image = tx
            .open_table(CUT)?
            .get(slot)?
            .map(|v| unpack::<Image>(v.value()))
            .transpose()?;
        let gid = self.group_of(slot);
        let seg_end = self.groups[gid]
            .lock()
            .slot_ends
            .get(&slot)
            .copied()
            .unwrap_or(0);
        let last = end_db.max(seg_end);
        ensure!(
            image
                .as_ref()
                .is_none_or(|i| i.shard == slot && i.index <= last),
            "invalid checkpoint reference"
        );
        if let Some(i) = &image
            && self.has_prefix(slot, i.index)
        {
            self.track_prefix(slot, Some(i.index));
        }
        Ok((image, last))
    }
    pub(super) fn has_prefix(&self, slot: Shard, through: u64) -> bool {
        self.groups[self.group_of(slot)]
            .lock()
            .has_prefix(slot, through)
    }
    fn track_prefix(&self, slot: Shard, through: Option<u64>) {
        let mut pending = self.trimming.lock();
        if let Some(index) = through {
            pending.insert(slot, index);
        } else {
            pending.remove(&slot);
        }
        self.metrics
            .journal_retiring_slots
            .store(pending.len() as u64, Relaxed);
    }
    pub(super) fn trim_idle_group(&self, gid: usize) -> Result<()> {
        let target = {
            self.trimming
                .lock()
                .iter()
                .find(|&(&s, _)| self.group_of(s) == gid)
                .map(|(&s, &idx)| (s, idx))
        };
        let Some((slot, through)) = target else {
            return Ok(());
        };
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(
            &self.root.path,
            "WAL_TRIM_SYNC",
            self.metrics.journal_retiring_slots.load(Relaxed),
        )?;
        let cuts = self.cut_indices.lock().clone();
        self.groups[gid]
            .lock()
            .reclaim_covered(&cuts, Some((slot, through)))?;
        self.track_prefix(slot, None);
        Ok(())
    }
    pub(super) fn trim_idle(&self) -> Result<()> {
        for gid in 0..self.group_count {
            self.trim_idle_group(gid)?;
        }
        Ok(())
    }
    pub fn replay(
        &self,
        slot: Shard,
        from: u64,
        to: u64,
        apply: impl FnMut(Command) -> Result<()>,
    ) -> Result<u64> {
        self.groups[self.group_of(slot)]
            .lock()
            .replay(slot, from, to, apply)
    }
    pub(super) fn flush_due_group(&self, gid: usize) -> bool {
        self.asynchronous
            && self.groups[gid]
                .lock()
                .pending_since
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(ASYNC_FLUSH_MS))
    }
    pub(super) fn flush_due(&self) -> bool {
        self.asynchronous && (0..self.group_count).any(|gid| self.flush_due_group(gid))
    }
    fn record_fdatasync(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos() as u64;
        let m = &self.metrics;
        m.journal_fdatasync.observe(ns);
        m.journal_fdatasync_ns.fetch_add(ns, Relaxed);
    }
    fn clear_pending_group(&self, g: &mut SegGroup) {
        if self.asynchronous {
            let m = &self.metrics;
            g.pending_since = None;
            let count = std::mem::take(&mut g.pending_count);
            let bytes = std::mem::take(&mut g.pending_bytes);
            if count > 0 {
                let prev = m.journal_pending.fetch_sub(count, Relaxed);
                if prev <= count {
                    m.journal_pending_since.store(0, Relaxed);
                }
                m.journal_flushed.fetch_add(count, Relaxed);
            }
            if bytes > 0 {
                m.journal_pending_bytes.fetch_sub(bytes, Relaxed);
            }
        }
    }
    fn synced_group(&self, g: &mut SegGroup, elapsed: Duration) {
        self.record_fdatasync(elapsed);
        self.clear_pending_group(g);
    }
    pub(super) fn flush_pending_group(&self, gid: usize) -> Result<()> {
        if !self.asynchronous {
            return Ok(());
        }
        let mut guard = self.groups[gid].lock();
        let g = &mut *guard;
        if g.pending_count == 0 {
            return Ok(());
        }
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(&self.root.path, "ASYNC_FLUSH", 0)?;
        let sync = Tick::now();
        if let Some(active) = &mut g.active {
            zm_core::io_uring::fdatasync_batch(&[&active.file])?;
            if active.needs_dir_sync {
                snapshot::sync_dir(&g.dir)?;
                active.needs_dir_sync = false;
            }
        }
        self.synced_group(g, sync.elapsed());
        Ok(())
    }
    pub(super) fn flush_pending(&self) -> Result<()> {
        if !self.asynchronous {
            return Ok(());
        }
        if self.group_count == 1 {
            return self.flush_pending_group(0);
        }
        // Acquire group locks strictly in ascending `gid` order to prevent any lock-order
        // inversion; retain only groups with pending buffered writes so clean groups stay
        // unblocked and concurrent `append_group`s cannot slip unsynced writes past the batch.
        let mut dirty = Vec::new();
        for group in &self.groups {
            let guard = group.lock();
            if guard.pending_count > 0 {
                dirty.push(guard);
            }
        }
        if dirty.is_empty() {
            return Ok(());
        }
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(&self.root.path, "ASYNC_FLUSH", 0)?;

        let sync = Tick::now();
        {
            let files: Vec<&File> = dirty
                .iter()
                .filter_map(|g| g.active.as_ref().map(|a| &a.file))
                .collect();
            if !files.is_empty() {
                zm_core::io_uring::fdatasync_batch(&files)?;
            }
        }
        // Deduplicate directory fsyncs across groups (all ShardGroups share `root/wal`).
        let mut synced_dirs: Vec<PathBuf> = Vec::new();
        for guard in &mut dirty {
            let g = &mut **guard;
            if let Some(active) = &mut g.active
                && active.needs_dir_sync
            {
                if !synced_dirs.iter().any(|dir| dir == &g.dir) {
                    snapshot::sync_dir(&g.dir)?;
                    synced_dirs.push(g.dir.clone());
                }
                active.needs_dir_sync = false;
            }
        }
        self.record_fdatasync(sync.elapsed());
        for g in &mut dirty {
            self.clear_pending_group(g);
        }
        Ok(())
    }

    pub fn append(&self, entries: Vec<Entry>) -> Result<Vec<Entry>> {
        if entries.is_empty() {
            return Ok(entries);
        }
        // Partition entries by group (usually all belong to a single group in ShardGroup mode).
        let first_gid = self.group_of(entries[0].slot);
        if entries.iter().all(|e| self.group_of(e.slot) == first_gid) {
            let mut entries = entries;
            self.append_group(first_gid, &mut entries)?;
            return Ok(entries);
        }
        // Cross-group barrier batch: commit group-by-group deterministically without cloning.
        let total = entries.len();
        let mut by_group: BTreeMap<usize, Vec<(usize, Entry)>> = BTreeMap::new();
        for (i, e) in entries.into_iter().enumerate() {
            by_group
                .entry(self.group_of(e.slot))
                .or_default()
                .push((i, e));
        }
        let mut out: Vec<Option<Entry>> = (0..total).map(|_| None).collect();
        for (gid, items) in by_group {
            let (indices, mut sub): (Vec<usize>, Vec<Entry>) = items.into_iter().unzip();
            self.append_group(gid, &mut sub)?;
            for (idx, item) in indices.into_iter().zip(sub) {
                out[idx] = Some(item);
            }
        }
        out.into_iter()
            .collect::<Option<Vec<_>>>()
            .context("missing persisted WAL entry")
    }

    pub(super) fn append_group(&self, gid: usize, entries: &mut [Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let start = std::time::Instant::now();
        let mut guard = self.groups[gid].lock();
        let g = &mut *guard;

        // Build per-slot bundled WalRecords zero-copy and verify strict index contiguity.
        let mut slots = BTreeMap::<Shard, Vec<usize>>::new();
        let limit = if self.grouped { MAX_BUNDLE } else { 1 };
        for (idx, e) in entries.iter_mut().enumerate() {
            e.bytes = 0;
            slots.entry(e.slot).or_default().push(idx);
        }
        let mut records = Vec::new();
        let mut record_metas: Vec<(Shard, u64, u64)> = Vec::new();
        for (slot, idxs) in &slots {
            let mut last = g.slot_ends.get(slot).copied().unwrap_or(0);
            let mut pos = 0usize;
            while pos < idxs.len() {
                let mut size = 0usize;
                let count = idxs[pos..]
                    .iter()
                    .take(limit)
                    .take_while(|&&idx| match &entries[idx].command {
                        Command::Write { write, .. } | Command::Indexed { write, .. } => {
                            size += write.chunk.payload.len();
                            size <= 512 << 10
                        }
                        _ => false,
                    })
                    .count()
                    .max(1);
                let bundle = &idxs[pos..pos + count];
                pos += count;
                let first_index = entries[bundle[0]].index;
                let mut cmds = Vec::with_capacity(count);
                for &idx in bundle {
                    let e = &entries[idx];
                    ensure!(
                        last.checked_add(1) == Some(e.index),
                        "noncontiguous WAL append"
                    );
                    last = e.index;
                    cmds.push(&e.command);
                }
                records.push(WalRecordRef {
                    slot: *slot,
                    first_index,
                    last_index: last,
                    commands: cmds,
                });
                record_metas.push((*slot, first_index, last));
            }
        }

        let frame = encode_frame(&records)?;
        drop(records);
        let bytes = frame.len() as u64;

        let needs_redb = entries
            .iter()
            .any(|e| matches!(e.command, Command::Archive(_) | Command::ClearTenant { .. }));
        let pure_samples = entries
            .iter()
            .all(|e| matches!(e.command, Command::Write { .. } | Command::Indexed { .. }));

        let m = &self.metrics;
        let flush_due = self.asynchronous
            && g.pending_since
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(ASYNC_FLUSH_MS));
        let buffered = self.asynchronous
            && pure_samples
            && m.journal_pending_bytes.load(Relaxed).saturating_add(bytes) < ASYNC_FLUSH_BYTES
            && !flush_due;

        m.journal_append_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(
            &self.root.path,
            if buffered { "WAL_BUFFER" } else { "WAL_SYNC" },
            entries[0].index,
        )?;

        let sync_start = std::time::Instant::now();
        let (seg_seq, offset) = {
            let dir = g.dir.clone();
            let active = g.ensure_active()?;
            let seg_seq = active.seq;
            let offset = active.len;
            if !buffered {
                zm_core::io_uring::write_all_and_sync(&active.file, &frame, true)?;
                active.len += bytes;
                if active.needs_dir_sync {
                    snapshot::sync_dir(&dir)?;
                    active.needs_dir_sync = false;
                }
            } else {
                active.file.write_all(&frame)?;
                active.len += bytes;
            }
            (seg_seq, offset)
        };

        // Control-plane object table mutations still commit ACID in WAL.redb.
        if needs_redb {
            let mut tx = self.db.begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            for e in entries.iter() {
                match &e.command {
                    Command::Archive(op) => {
                        if let Some(r) = op.registering() {
                            tx.open_table(OWNED)?.insert(
                                (e.slot, op.tenant.get(), r.digest.as_slice()),
                                pack(r)?.as_slice(),
                            )?;
                        }
                        if let Some(hash) = op.forgetting() {
                            tx.open_table(OWNED)?.remove((
                                e.slot,
                                op.tenant.get(),
                                hash.as_slice(),
                            ))?;
                        }
                    }
                    Command::ClearTenant { tenant, .. } => {
                        let lo = (e.slot, tenant.get(), &[][..]);
                        let hi = (e.slot, tenant.get(), &[255u8; 32][..]);
                        tx.open_table(OWNED)?.retain_in(lo..=hi, |_, _| false)?;
                    }
                    _ => {}
                }
            }
            tx.commit()?;
        }

        // Update in-memory segment metadata & per-slot index after durable write.
        let loc_len = frame.len() as u32;
        for &(slot, first_index, last_index) in &record_metas {
            let end = g.slot_ends.entry(slot).or_insert(0);
            if last_index > *end {
                *end = last_index;
            }
            if let Some(meta) = g.segments.get_mut(&seg_seq) {
                let smax = meta.max_by_slot.entry(slot).or_insert(0);
                if last_index > *smax {
                    *smax = last_index;
                }
            }
            g.slot_index.entry(slot).or_default().insert(
                last_index,
                RecordLoc {
                    seg_seq,
                    offset,
                    frame_len: loc_len,
                    first_index,
                    last_index,
                },
            );
        }

        // Attribute frame bytes across all touched slots so every active slot
        // advances its checkpoint trigger fairly (sum equals `bytes`).
        let slot_count = slots.len() as u64;
        let base_share = bytes / slot_count;
        let mut rem = bytes % slot_count;
        for idxs in slots.values() {
            if let Some(&tail_idx) = idxs.last() {
                let extra = u64::from(rem > 0);
                rem = rem.saturating_sub(1);
                entries[tail_idx].bytes = base_share + extra;
            }
        }

        if buffered {
            g.pending_since.get_or_insert(start);
            g.pending_count += entries.len() as u64;
            g.pending_bytes += bytes;
            if m.journal_pending.fetch_add(entries.len() as u64, Relaxed) == 0 {
                m.journal_pending_since
                    .store(crate::cluster::wall_ms().max(1) as u64, Relaxed);
            }
            m.journal_pending_bytes.fetch_add(bytes, Relaxed);
            m.journal_buffered.fetch_add(entries.len() as u64, Relaxed);
        } else {
            self.synced_group(g, sync_start.elapsed());
        }

        // Piggyback O(1) sealed segment reclamation on writes when safe.
        let trim_slot = {
            self.trimming
                .lock()
                .iter()
                .find(|&(&s, _)| self.group_of(s) == gid)
                .map(|(&s, &idx)| (s, idx))
        };
        if let Some((tslot, through)) = trim_slot {
            let cuts = self.cut_indices.lock().clone();
            match g.reclaim_covered(&cuts, Some((tslot, through))) {
                Ok(_) => self.track_prefix(tslot, None),
                Err(error) => {
                    tracing::warn!(slot = tslot, %error, "WAL segment reclamation deferred");
                }
            }
        }
        drop(guard);

        m.journal_entries.fetch_add(entries.len() as u64, Relaxed);
        m.journal_bytes.fetch_add(bytes, Relaxed);
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(&self.root.path, "WAL_APPLY", entries[0].index)?;
        Ok(())
    }

    pub fn forget(&self, digests: &[Digest]) -> Result<()> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            let mut table = tx.open_table(RETIRED)?;
            for hash in digests {
                table.remove(hash.as_slice())?;
            }
        }
        tx.commit()?;
        let mut retired = self.retired.lock();
        for hash in digests {
            retired.remove(hash);
        }
        Ok(())
    }
    pub fn publish(&self, image: &Image) -> Result<()> {
        self.install(image, false)
    }
    pub fn replace(&self, image: &Image) -> Result<()> {
        self.install(image, true)
    }
    fn install(&self, image: &Image, replace: bool) -> Result<()> {
        let s = image.shard;
        let gid = self.group_of(s);
        // Ensure any buffered async tail is durable and seal the active segment
        // containing entries for `s` BEFORE advancing CUT so O(1) unlink can
        // reclaim it cleanly after CUT_ACK or recovery.
        {
            let mut guard = self.groups[gid].lock();
            let g = &mut *guard;
            if self.asynchronous && g.pending_count > 0 {
                let sync = Tick::now();
                if let Some(active) = &mut g.active {
                    active.file.sync_data()?;
                    if active.needs_dir_sync {
                        snapshot::sync_dir(&g.dir)?;
                        active.needs_dir_sync = false;
                    }
                }
                self.synced_group(g, sync.elapsed());
            }
            g.rotate_if_contains(s)?;
        }

        let mut tx = self.db.begin_write()?;
        let mut pending = vec![];
        if replace {
            let mut owned = tx.open_table(OWNED)?;
            let mut retired = tx.open_table(RETIRED)?;
            let bounds = (s, 0u64, &[][..])..=(s, u64::MAX, &[255u8; 32][..]);
            let now = crate::cluster::wall_ms();
            for row in owned.range(bounds.clone())? {
                let (_, bytes) = row?;
                let r: Reference = unpack(bytes.value())?;
                retired.insert(r.digest.as_slice(), pack(&(now, &r))?.as_slice())?;
                pending.push((r.digest, (now, r)));
            }
            owned.retain_in(bounds, |_, _| false)?;
        }
        tx.set_durability(Durability::Immediate)?;
        {
            tx.open_table(RECOVER)?.remove(s)?;
            tx.open_table(CUT)?.insert(s, pack(image)?.as_slice())?;
            let mut end = tx.open_table(END)?;
            let last = end.get(s)?.map_or(0, |v| v.value());
            let seg_end = self.groups[gid]
                .lock()
                .slot_ends
                .get(&s)
                .copied()
                .unwrap_or(0);
            let next_end = last.max(seg_end).max(image.index);
            end.insert(s, next_end)?;
        }
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(&self.root.path, "CUT_COMMIT", image.index)?;
        tx.commit()?;
        #[cfg(feature = "fault-injection")]
        crate::cluster::pause_before(&self.root.path, "CUT_ACK", image.index)?;

        {
            let mut cuts = self.cut_indices.lock();
            cuts.insert(s, image.index);
        }
        {
            let mut g = self.groups[gid].lock();
            let end = g.slot_ends.entry(s).or_insert(0);
            if *end < image.index {
                *end = image.index;
            }
            if replace || !self.grouped {
                let cuts = self.cut_indices.lock().clone();
                g.reclaim_covered(&cuts, Some((s, image.index)))?;
            }
        }
        if self.grouped {
            let has = !replace && self.has_prefix(s, image.index);
            self.track_prefix(s, has.then_some(image.index));
        }
        self.retired.lock().extend(pending);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::io_test;
    use crate::tenant::auth::Action;
    use zm_core::io_uring::{self, IoEngine};

    fn test_wal(root_dir: &Path, asynchronous: bool, group_count: usize) -> Result<Wal> {
        let wal_dir = root_dir.join("wal");
        fs::create_dir_all(&wal_dir)?;
        let db = Database::create(root_dir.join("WAL.redb"))?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root_dir.join("LOCK"))?;
        let mut groups = Vec::with_capacity(group_count);
        for gid in 0..group_count {
            groups.push(Mutex::new(SegGroup::open(
                wal_dir.clone(),
                gid,
                &BTreeMap::new(),
            )?));
        }
        Ok(Wal {
            db,
            grouped: true,
            asynchronous,
            group_count,
            groups,
            cut_indices: Mutex::default(),
            trimming: Mutex::default(),
            root: Root {
                _lock: lock,
                path: root_dir.to_path_buf(),
                identity: Vec::new(),
            },
            volume: Id(1, 1),
            origin: Mutex::default(),
            retired: Mutex::default(),
            metrics: Arc::new(Metrics::default()),
        })
    }

    fn sample_entry(slot: Shard, index: u64) -> Entry {
        let tenant: TenantId = "41".parse().unwrap();
        let grant = Grant {
            ingress: 1,
            actor: [0x11; 32],
            delegate: None,
            tenant,
            auth_epoch: 1,
            policy_version: 1,
            dictionary: 1,
            request: [0x22; 16],
            until: 99_999,
            action: Action::Write,
        };
        let chunk = wire::Chunk {
            tenant,
            dictionary: 1,
            shard: slot,
            id: Id(77, index),
            sequence: 0,
            logical: 64,
            digest: [0x33; 32],
            payload: (0..64u8)
                .map(|b| b.wrapping_add(slot as u8).wrapping_add(index as u8))
                .collect(),
        };
        Entry {
            slot,
            index,
            bytes: 0,
            command: Command::Indexed {
                write: crate::cluster::wire::Write {
                    grant,
                    chunk,
                    handoff: None,
                    received: 1_000 + index as i64,
                    epoch: 2,
                    policy: 1,
                },
                at: 1_000 + index as i64,
            },
        }
    }

    #[test]
    fn append_group_sync_uses_io_uring_and_replays_identically_across_engines() -> Result<()> {
        let _lock = io_test::lock();
        let mut segment_bytes_by_engine: Vec<(IoEngine, Vec<u8>)> = Vec::new();
        let mut replayed_by_engine: Vec<(IoEngine, Vec<Vec<u8>>)> = Vec::new();

        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let dir = tempfile::tempdir()?;
            let wal = test_wal(dir.path(), false, 2)?;

            let before = io_uring::metrics();
            // Issue 4 synchronous (`!buffered`) appends touching slots 0 and 2 (both in group 0).
            for batch in 0..4u64 {
                let mut entries = vec![
                    sample_entry(0, batch * 2 + 1),
                    sample_entry(0, batch * 2 + 2),
                    sample_entry(2, batch + 1),
                ];
                wal.append_group(0, &mut entries)?;
                assert!(entries.iter().map(|e| e.bytes).sum::<u64>() > 0);
            }
            let after = io_uring::metrics();

            if engine == IoEngine::Uring {
                assert!(io_uring::is_active());
                let write_ops = after.write_ops - before.write_ops;
                let fsync_ops = after.fsync_ops - before.fsync_ops;
                let submissions = after.submissions - before.submissions;
                let enters = after.enters - before.enters;
                assert!(write_ops >= 4, "expected >= 4 write_ops, got {write_ops}");
                assert!(fsync_ops >= 4, "expected >= 4 fsync_ops, got {fsync_ops}");
                assert!(
                    submissions >= enters && submissions - enters >= 4,
                    "expected linked write+fdatasync to save >= 4 enters (submissions={submissions}, enters={enters})"
                );
            } else {
                assert!(!io_uring::is_active());
            }

            // Directory sync must have been cleared on the first durable append.
            {
                let g = wal.groups[0].lock();
                let active = g.active.as_ref().context("missing active segment")?;
                assert!(!active.needs_dir_sync);
                assert_eq!(g.pending_count, 0);
            }

            let seg_path = dir.path().join("wal").join(segments::seg_filename(0, 1));
            let raw_segment = fs::read(&seg_path)?;
            assert!(!raw_segment.is_empty());
            segment_bytes_by_engine.push((engine, raw_segment));

            // Reopen fresh from disk and replay all entries under the active engine.
            let reopened = SegGroup::open(dir.path().join("wal"), 0, &BTreeMap::new())?;
            let mut decoded = Vec::new();
            let b0 = reopened.replay(0, 0, 8, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            let b2 = reopened.replay(2, 0, 4, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            assert!(b0 > 0 && b2 > 0);
            assert_eq!(decoded.len(), 12);
            replayed_by_engine.push((engine, decoded));
        }

        if segment_bytes_by_engine.len() == 2 {
            assert_eq!(
                segment_bytes_by_engine[0].1, segment_bytes_by_engine[1].1,
                "WAL segment bytes must be bit-exact between Uring and Posix"
            );
            assert_eq!(
                replayed_by_engine[0].1, replayed_by_engine[1].1,
                "WAL replay output must match identically between Uring and Posix"
            );
        }
        Ok(())
    }

    #[test]
    fn flush_pending_batches_multi_group_fdatasync_and_updates_metrics() -> Result<()> {
        let _lock = io_test::lock();
        let mut segment_snapshots: Vec<(IoEngine, Vec<Vec<u8>>)> = Vec::new();

        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let dir = tempfile::tempdir()?;
            let group_count = 4usize;
            let wal = test_wal(dir.path(), true, group_count)?;

            // Buffer pure sample writes into all 4 groups (slots 0, 1, 2, 3 -> groups 0, 1, 2, 3).
            for gid in 0..group_count {
                let slot = gid as Shard;
                let mut entries = vec![sample_entry(slot, 1), sample_entry(slot, 2)];
                wal.append_group(gid, &mut entries)?;
            }

            let expected_entries = (group_count * 2) as u64;
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), expected_entries);
            assert_eq!(wal.metrics.journal_flushed.load(Relaxed), 0);
            assert!(wal.metrics.journal_pending_bytes.load(Relaxed) > 0);
            assert!(wal.metrics.journal_pending_since.load(Relaxed) > 0);
            for group in &wal.groups {
                let g = group.lock();
                assert_eq!(g.pending_count, 2);
                assert!(g.pending_bytes > 0);
                assert!(g.pending_since.is_some());
                assert!(g.active.as_ref().is_some_and(|a| a.needs_dir_sync));
            }

            let before = io_uring::metrics();
            wal.flush_pending()?;
            let after = io_uring::metrics();

            if engine == IoEngine::Uring {
                let fsync_ops = after.fsync_ops - before.fsync_ops;
                let submissions = after.submissions - before.submissions;
                let enters = after.enters - before.enters;
                assert!(
                    fsync_ops >= group_count as u64,
                    "expected >= {group_count} fsync_ops, got {fsync_ops}"
                );
                assert!(
                    submissions >= group_count as u64
                        && submissions >= enters
                        && submissions - enters >= (group_count as u64 - 1),
                    "expected 4-group flush_pending to batch into 1 io_uring_enter (submissions={submissions}, enters={enters})"
                );
            }

            // All 4 groups must be marked flushed and clean.
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_pending_bytes.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_pending_since.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_flushed.load(Relaxed), expected_entries);
            assert!(wal.metrics.journal_fdatasync_ns.load(Relaxed) > 0);
            for group in &wal.groups {
                let g = group.lock();
                assert_eq!(g.pending_count, 0);
                assert_eq!(g.pending_bytes, 0);
                assert!(g.pending_since.is_none());
                assert!(g.active.as_ref().is_some_and(|a| !a.needs_dir_sync));
            }

            // Calling flush_pending again when clean must be a zero-op no-op.
            let clean_before = io_uring::metrics();
            wal.flush_pending()?;
            let clean_after = io_uring::metrics();
            assert_eq!(wal.metrics.journal_flushed.load(Relaxed), expected_entries);
            if engine == IoEngine::Uring {
                assert_eq!(clean_after.fsync_ops - clean_before.fsync_ops, 0);
            }

            // Partial dirty batch: write only to groups 1 and 3, verify only 2 fdatasyncs run.
            for gid in [1usize, 3usize] {
                let mut entries = vec![sample_entry(gid as Shard, 3)];
                wal.append_group(gid, &mut entries)?;
            }
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), 2);
            let partial_before = io_uring::metrics();
            wal.flush_pending()?;
            let partial_after = io_uring::metrics();
            if engine == IoEngine::Uring {
                let fsync_ops = partial_after.fsync_ops - partial_before.fsync_ops;
                let submissions = partial_after.submissions - partial_before.submissions;
                let enters = partial_after.enters - partial_before.enters;
                assert!(fsync_ops >= 2, "expected >= 2 fsync_ops, got {fsync_ops}");
                assert!(
                    submissions >= enters && submissions - enters >= 1,
                    "expected 2 dirty groups to batch in 1 enter (submissions={submissions}, enters={enters})"
                );
            }
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), 0);
            assert_eq!(
                wal.metrics.journal_flushed.load(Relaxed),
                expected_entries + 2
            );

            // Capture raw segment bytes across all 4 groups and verify replay after reopen.
            let mut segs = Vec::with_capacity(group_count);
            for gid in 0..group_count {
                let seg_path = dir.path().join("wal").join(segments::seg_filename(gid, 1));
                segs.push(fs::read(&seg_path)?);
                let reopened = SegGroup::open(dir.path().join("wal"), gid, &BTreeMap::new())?;
                let expected_last = if gid == 1 || gid == 3 { 3 } else { 2 };
                let mut count = 0u64;
                reopened.replay(gid as Shard, 0, expected_last, |_| {
                    count += 1;
                    Ok(())
                })?;
                assert_eq!(count, expected_last);
            }
            segment_snapshots.push((engine, segs));
        }

        if segment_snapshots.len() == 2 {
            assert_eq!(
                segment_snapshots[0].1, segment_snapshots[1].1,
                "multi-group async WAL segments must be bit-exact between Uring and Posix"
            );
        }
        Ok(())
    }
}

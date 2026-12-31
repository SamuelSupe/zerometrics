//! v6 Control/Data Split WAL:
//! - Control-plane state (`NODE`, `CUT`, `END`, `DESCRIPTIONS`, `OWNED`, `RETIRED`,
//!   `RECOVER`) stays ACID in `WAL.redb` (tables `*_06`).
//! - Sample data writes bypass `WAL.redb` completely and append directly to per-group
//!   CRC32-framed segmented logs `root/wal/g{gid:02}-seg-{seq:08}.log`, with O(1)
//!   segment `unlink()` reclamation after checkpoints advance.
use super::*;
use crate::cluster::{snapshot, wire};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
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

const SEG_HEADER_MAGIC: [u8; 8] = *b"ZMWAL006";
const SEG_HEADER_LEN: u64 = 16;
const FRAME_MAGIC: u32 = 0x5A4D_5736; // "ZMW6"
const FRAME_HEADER_LEN: usize = 16;
const FLAG_LZ4: u8 = 1;
const MAX_SEGMENT_BYTES: u64 = 32 << 20;
const MAX_FRAME_PAYLOAD: usize = 512 << 20;
const MAX_BUNDLE: usize = 128;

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

#[derive(Serialize, Deserialize)]
struct WalRecord {
    slot: Shard,
    first_index: u64,
    last_index: u64,
    commands: Vec<Command>,
}

#[derive(Serialize)]
struct WalRecordRef<'a> {
    slot: Shard,
    first_index: u64,
    last_index: u64,
    commands: Vec<&'a Command>,
}

fn frame_crc32(len: u32, flags: u8, payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&FRAME_MAGIC.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.update(&[flags, 0, 0, 0]);
    h.update(payload);
    h.finalize()
}

fn encode_frame<T: Serialize>(records: &[T]) -> Result<Vec<u8>> {
    let raw = wire::encode(&records)?;
    let (flags, payload) = if raw.len() > 256 {
        let compressed = lz4_flex::compress_prepend_size(&raw);
        if compressed.len() < raw.len() {
            (FLAG_LZ4, compressed)
        } else {
            (0, raw)
        }
    } else {
        (0, raw)
    };
    let len = u32::try_from(payload.len())?;
    let crc = frame_crc32(len, flags, &payload);
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&[flags, 0, 0, 0]);
    out.extend_from_slice(&payload);
    Ok(out)
}

fn decode_frame(frame: &[u8]) -> Result<Vec<WalRecord>> {
    ensure!(frame.len() >= FRAME_HEADER_LEN, "short WAL frame header");
    let magic = u32::from_le_bytes(frame[0..4].try_into()?);
    ensure!(magic == FRAME_MAGIC, "invalid WAL frame magic");
    let len = u32::from_le_bytes(frame[4..8].try_into()?) as usize;
    ensure!(
        len <= MAX_FRAME_PAYLOAD && frame.len() == FRAME_HEADER_LEN + len,
        "invalid WAL frame length"
    );
    let expected_crc = u32::from_le_bytes(frame[8..12].try_into()?);
    let flags = frame[12];
    let payload = &frame[FRAME_HEADER_LEN..];
    ensure!(
        frame_crc32(len as u32, flags, payload) == expected_crc,
        "WAL frame CRC32 mismatch"
    );
    if flags & FLAG_LZ4 != 0 {
        ensure!(
            payload.len() >= 4
                && u32::from_le_bytes(payload[..4].try_into()?) <= MAX_FRAME_PAYLOAD as u32,
            "invalid WAL compressed length"
        );
        let raw = lz4_flex::decompress_size_prepended(payload)?;
        wire::decode(&raw)
    } else {
        wire::decode(payload)
    }
}

#[derive(Clone, Copy)]
struct RecordLoc {
    seg_seq: u64,
    offset: u64,
    frame_len: u32,
    first_index: u64,
    last_index: u64,
}

#[derive(Default)]
struct SegmentMeta {
    max_by_slot: BTreeMap<Shard, u64>,
    sealed: bool,
}

struct ActiveSegment {
    seq: u64,
    file: File,
    len: u64,
    needs_dir_sync: bool,
}

struct SegGroup {
    gid: usize,
    dir: PathBuf,
    next_seq: u64,
    active: Option<ActiveSegment>,
    segments: BTreeMap<u64, SegmentMeta>,
    slot_ends: BTreeMap<Shard, u64>,
    /// Keyed by `(slot, last_index)` -> location of frame in `segments`.
    slot_index: BTreeMap<Shard, BTreeMap<u64, RecordLoc>>,
    /// Slots with corrupt mid-segment WAL records detected during scan.
    corrupt_slots: BTreeSet<Shard>,
    pending_since: Option<Tick>,
    pending_count: u64,
    pending_bytes: u64,
}

fn seg_filename(gid: usize, seq: u64) -> String {
    format!("g{gid:02}-seg-{seq:08}.log")
}

fn parse_seg_filename(name: &str) -> Option<(usize, u64)> {
    let rest = name.strip_prefix('g')?;
    let (g, rest) = rest.split_once("-seg-")?;
    let s = rest.strip_suffix(".log")?;
    Some((g.parse().ok()?, s.parse().ok()?))
}

impl SegGroup {
    fn open(dir: PathBuf, gid: usize, end_hints: &BTreeMap<Shard, u64>) -> Result<Self> {
        let mut group = Self {
            gid,
            dir,
            next_seq: 1,
            active: None,
            segments: BTreeMap::new(),
            slot_ends: end_hints.clone(),
            slot_index: BTreeMap::new(),
            corrupt_slots: BTreeSet::new(),
            pending_since: None,
            pending_count: 0,
            pending_bytes: 0,
        };
        let mut files = Vec::new();
        for entry in fs::read_dir(&group.dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else { continue };
            if let Some((g, seq)) = parse_seg_filename(name)
                && g == gid
            {
                files.push((seq, entry.path()));
            }
        }
        files.sort_by_key(|(seq, _)| *seq);
        let total = files.len();
        for (i, (seq, path)) in files.into_iter().enumerate() {
            let is_last = i + 1 == total;
            group.next_seq = group.next_seq.max(seq + 1);
            group.scan_segment(seq, &path, is_last)?;
        }
        Ok(group)
    }

    fn scan_segment(&mut self, seq: u64, path: &Path, is_last: bool) -> Result<()> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < SEG_HEADER_LEN {
            if is_last {
                drop(file);
                fs::remove_file(path)?;
                snapshot::sync_dir(&self.dir)?;
                return Ok(());
            }
            anyhow::bail!("truncated sealed WAL segment {seq}");
        }
        let mut header = [0u8; 16];
        file.read_exact(&mut header)?;
        ensure!(
            header[..8] == SEG_HEADER_MAGIC && u64::from_le_bytes(header[8..16].try_into()?) == seq,
            "corrupt WAL segment header {seq}"
        );
        let mut pos = SEG_HEADER_LEN;
        let mut meta = SegmentMeta {
            max_by_slot: BTreeMap::new(),
            // Leave every recovered segment sealed so O(1) unlink can reclaim it
            // immediately once checkpoints cover its slots.
            sealed: true,
        };
        let mut hdr = [0u8; FRAME_HEADER_LEN];
        let mut frame_buf = Vec::new();
        while pos < file_len {
            let remaining = file_len - pos;
            if remaining < FRAME_HEADER_LEN as u64 {
                if is_last {
                    file.set_len(pos)?;
                    file.sync_data()?;
                    break;
                }
                anyhow::bail!("truncated WAL frame in sealed segment {seq}");
            }
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut hdr)?;
            let magic = u32::from_le_bytes(hdr[0..4].try_into()?);
            let len = u32::from_le_bytes(hdr[4..8].try_into()?) as usize;
            let frame_len = FRAME_HEADER_LEN + len;
            if magic != FRAME_MAGIC
                || len > MAX_FRAME_PAYLOAD
                || pos + (frame_len as u64) > file_len
            {
                if is_last {
                    file.set_len(pos)?;
                    file.sync_data()?;
                    break;
                }
                anyhow::bail!("corrupt WAL frame header in sealed segment {seq}");
            }
            frame_buf.resize(frame_len, 0);
            frame_buf[..FRAME_HEADER_LEN].copy_from_slice(&hdr);
            file.read_exact(&mut frame_buf[FRAME_HEADER_LEN..])?;
            match decode_frame(&frame_buf) {
                Ok(records) => {
                    let loc_offset = pos;
                    let loc_len = frame_len as u32;
                    for rec in records {
                        let end = self.slot_ends.entry(rec.slot).or_insert(0);
                        if rec.last_index > *end {
                            *end = rec.last_index;
                        }
                        let smax = meta.max_by_slot.entry(rec.slot).or_insert(0);
                        if rec.last_index > *smax {
                            *smax = rec.last_index;
                        }
                        self.slot_index.entry(rec.slot).or_default().insert(
                            rec.last_index,
                            RecordLoc {
                                seg_seq: seq,
                                offset: loc_offset,
                                frame_len: loc_len,
                                first_index: rec.first_index,
                                last_index: rec.last_index,
                            },
                        );
                    }
                    pos += frame_len as u64;
                }
                Err(e) => {
                    if is_last {
                        // Incomplete/corrupt tail after crash before sync.
                        file.set_len(pos)?;
                        file.sync_data()?;
                        break;
                    }
                    return Err(e).with_context(|| format!("corrupt sealed WAL segment {seq}"));
                }
            }
        }
        if meta.max_by_slot.is_empty() && pos == SEG_HEADER_LEN {
            drop(file);
            fs::remove_file(path)?;
            snapshot::sync_dir(&self.dir)?;
            return Ok(());
        }
        self.segments.insert(seq, meta);
        Ok(())
    }

    fn ensure_active(&mut self) -> Result<&mut ActiveSegment> {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.len >= MAX_SEGMENT_BYTES)
        {
            self.seal_active()?;
        }
        if self.active.is_none() {
            let seq = self.next_seq;
            self.next_seq += 1;
            let path = self.dir.join(seg_filename(self.gid, seq));
            let mut file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)?;
            let mut hdr = [0u8; 16];
            hdr[..8].copy_from_slice(&SEG_HEADER_MAGIC);
            hdr[8..16].copy_from_slice(&seq.to_le_bytes());
            file.write_all(&hdr)?;
            self.segments.insert(
                seq,
                SegmentMeta {
                    max_by_slot: BTreeMap::new(),
                    sealed: false,
                },
            );
            self.active = Some(ActiveSegment {
                seq,
                file,
                len: SEG_HEADER_LEN,
                needs_dir_sync: true,
            });
        }
        Ok(self.active.as_mut().unwrap())
    }

    fn seal_active(&mut self) -> Result<()> {
        if let Some(active) = self.active.take() {
            if active.len > SEG_HEADER_LEN {
                active.file.sync_data()?;
                if active.needs_dir_sync {
                    snapshot::sync_dir(&self.dir)?;
                }
                if let Some(meta) = self.segments.get_mut(&active.seq) {
                    meta.sealed = true;
                }
            } else {
                drop(active.file);
                self.segments.remove(&active.seq);
                let _ = fs::remove_file(self.dir.join(seg_filename(self.gid, active.seq)));
            }
        }
        Ok(())
    }

    fn rotate_if_contains(&mut self, slot: Shard, through: u64) -> Result<()> {
        if let Some(active) = &self.active
            && self
                .segments
                .get(&active.seq)
                .is_some_and(|m| m.max_by_slot.get(&slot).is_some_and(|&hi| hi <= through))
        {
            self.seal_active()?;
        } else if let Some(active) = &self.active
            && self
                .segments
                .get(&active.seq)
                .is_some_and(|m| m.max_by_slot.contains_key(&slot))
        {
            self.seal_active()?;
        }
        Ok(())
    }

    fn has_prefix(&self, slot: Shard, through: u64) -> bool {
        if through == 0 {
            return false;
        }
        self.slot_index
            .get(&slot)
            .is_some_and(|idx| idx.range(..=through).next().is_some())
    }

    fn reclaim_covered(
        &mut self,
        cuts: &BTreeMap<Shard, u64>,
        slot_prune: Option<(Shard, u64)>,
    ) -> Result<usize> {
        if let Some((slot, through)) = slot_prune
            && let Some(idx) = self.slot_index.get_mut(&slot)
        {
            let keep = idx.split_off(&(through.saturating_add(1)));
            *idx = keep;
            if idx.is_empty() {
                self.slot_index.remove(&slot);
            }
        }
        let mut to_remove = Vec::new();
        for (&seq, meta) in &self.segments {
            if !meta.sealed {
                continue;
            }
            let covered = meta
                .max_by_slot
                .iter()
                .all(|(&s, &max_idx)| cuts.get(&s).copied().unwrap_or(0) >= max_idx);
            if covered {
                to_remove.push(seq);
            }
        }
        for &seq in &to_remove {
            let path = self.dir.join(seg_filename(self.gid, seq));
            if path.try_exists()? {
                fs::remove_file(&path)?;
            }
            self.segments.remove(&seq);
        }
        if !to_remove.is_empty() {
            snapshot::sync_dir(&self.dir)?;
        }
        Ok(to_remove.len())
    }

    fn clear_all(&mut self) -> Result<()> {
        if let Some(active) = self.active.take() {
            drop(active.file);
        }
        for &seq in self.segments.keys() {
            let path = self.dir.join(seg_filename(self.gid, seq));
            if path.try_exists()? {
                fs::remove_file(path)?;
            }
        }
        self.segments.clear();
        self.slot_ends.clear();
        self.slot_index.clear();
        self.corrupt_slots.clear();
        self.pending_since = None;
        self.pending_count = 0;
        self.pending_bytes = 0;
        snapshot::sync_dir(&self.dir)
    }

    fn replay(
        &self,
        slot: Shard,
        from: u64,
        to: u64,
        mut apply: impl FnMut(Command) -> Result<()>,
    ) -> Result<u64> {
        if from == to {
            return Ok(0);
        }
        ensure!(from < to, "checkpoint ahead of WAL");
        let idx = self.slot_index.get(&slot).context("incomplete WAL tail")?;
        let mut current = from;
        let mut bytes = 0u64;
        let mut open_seg: Option<(u64, File)> = None;
        let mut buf = Vec::new();
        for (&last, &loc) in idx.range((from + 1)..=to) {
            ensure!(
                loc.first_index == current + 1
                    && last == loc.last_index
                    && last > current
                    && last - current <= MAX_BUNDLE as u64,
                "WAL sequence gap"
            );
            if open_seg.as_ref().is_none_or(|(s, _)| *s != loc.seg_seq) {
                let f = File::open(self.dir.join(seg_filename(self.gid, loc.seg_seq)))?;
                open_seg = Some((loc.seg_seq, f));
            }
            let file = &mut open_seg.as_mut().unwrap().1;
            file.seek(SeekFrom::Start(loc.offset))?;
            buf.resize(loc.frame_len as usize, 0);
            file.read_exact(&mut buf)?;
            let records = decode_frame(&buf)?;
            let mut matched = false;
            for rec in records {
                if rec.slot == slot && rec.last_index == last {
                    ensure!(
                        rec.first_index == current + 1
                            && rec.commands.len() as u64 == last - current,
                        "invalid WAL bundle"
                    );
                    for cmd in rec.commands {
                        apply(cmd)?;
                    }
                    matched = true;
                    break;
                }
            }
            ensure!(matched, "missing WAL record for slot");
            current = last;
            bytes += loc.frame_len as u64;
        }
        ensure!(current == to, "incomplete WAL tail");
        Ok(bytes)
    }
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
        if self.grouped
            && let Some(i) = &image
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
    fn synced_group(&self, g: &mut SegGroup, elapsed: Duration) {
        let ns = elapsed.as_nanos() as u64;
        let m = &self.metrics;
        m.journal_fdatasync.observe(ns);
        m.journal_fdatasync_ns.fetch_add(ns, Relaxed);
        if self.asynchronous {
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
            active.file.sync_data()?;
            if active.needs_dir_sync {
                snapshot::sync_dir(&g.dir)?;
                active.needs_dir_sync = false;
            }
        }
        self.synced_group(g, sync.elapsed());
        Ok(())
    }
    pub(super) fn flush_pending(&self) -> Result<()> {
        for gid in 0..self.group_count {
            self.flush_pending_group(gid)?;
        }
        Ok(())
    }

    pub fn append(&self, entries: &mut [Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        // Partition entries by group (usually all belong to a single group in ShardGroup mode).
        let first_gid = self.group_of(entries[0].slot);
        if entries.iter().all(|e| self.group_of(e.slot) == first_gid) {
            return self.append_group(first_gid, entries);
        }
        // Cross-group barrier batch: commit group-by-group deterministically.
        let mut by_group: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (i, e) in entries.iter().enumerate() {
            by_group.entry(self.group_of(e.slot)).or_default().push(i);
        }
        for (gid, indices) in by_group {
            // Take entries temporarily via dummy swap? Avoid clone: process contiguous slices
            // or build temporary Vec<Entry> when cross-group (only happens on rare control barriers!).
            let mut sub: Vec<Entry> = Vec::with_capacity(indices.len());
            for &idx in &indices {
                sub.push(Entry {
                    slot: entries[idx].slot,
                    index: entries[idx].index,
                    bytes: 0,
                    command: std::mem::replace(
                        &mut entries[idx].command,
                        Command::Install {
                            tenant: "1".parse().unwrap(),
                            version: 0,
                            metadata: Arc::default(),
                        },
                    ),
                });
            }
            let res = self.append_group(gid, &mut sub);
            for (idx, item) in indices.into_iter().zip(sub) {
                entries[idx].bytes = item.bytes;
                entries[idx].command = item.command;
            }
            res?;
        }
        Ok(())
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
            active.file.write_all(&frame)?;
            active.len += bytes;
            if !buffered {
                active.file.sync_data()?;
                if active.needs_dir_sync {
                    snapshot::sync_dir(&dir)?;
                    active.needs_dir_sync = false;
                }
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

        // Attribute frame bytes to the batch tail (used for snapshot_bytes trigger).
        if let Some(last_entry) = entries.last_mut() {
            last_entry.bytes = bytes;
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
            let _ = g.reclaim_covered(&cuts, Some((tslot, through)));
            self.track_prefix(tslot, None);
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
            g.rotate_if_contains(s, image.index)?;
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

    #[test]
    fn segmented_wal_replays_bundles_truncates_partial_tail_and_unlinks_covered_segments()
    -> Result<()> {
        use crate::tenant::auth::Action;
        let dir = tempfile::tempdir()?;
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir)?;
        let tenant = "37".parse().unwrap();
        let make_cmd = |slot, index: u64| {
            let grant = Grant {
                ingress: 1,
                actor: [0; 32],
                delegate: None,
                tenant,
                auth_epoch: 1,
                policy_version: 1,
                dictionary: 1,
                request: [0; 16],
                until: 12345,
                action: Action::Write,
            };
            let chunk = wire::Chunk {
                tenant,
                dictionary: 1,
                shard: slot,
                id: Id(42, index),
                sequence: 0,
                logical: 8,
                digest: [0; 32],
                payload: index.to_le_bytes().to_vec(),
            };
            Command::Indexed {
                write: crate::cluster::wire::Write {
                    grant,
                    chunk,
                    handoff: None,
                    received: 1,
                    epoch: 2,
                    policy: 1,
                },
                at: index as i64,
            }
        };

        let mut g = SegGroup::open(wal_dir.clone(), 0, &BTreeMap::new())?;
        // Write 1..=20 for slot 0 and slot 2 in two sealed segments.
        for (seg_idx, range) in [(1, 1..=10u64), (2, 11..=20u64)] {
            let mut recs = Vec::new();
            for slot in [0u32, 2u32] {
                let cmds: Vec<_> = range.clone().map(|i| make_cmd(slot, i)).collect();
                recs.push(WalRecord {
                    slot,
                    first_index: *range.start(),
                    last_index: *range.end(),
                    commands: cmds,
                });
            }
            let frame = encode_frame(&recs)?;
            let active = g.ensure_active()?;
            let off = active.len;
            active.file.write_all(&frame)?;
            active.len += frame.len() as u64;
            let seq = active.seq;
            assert_eq!(seq, seg_idx);
            g.seal_active()?;
            let _ = off;
        }
        // Append trailing garbage to segment 2 simulating a crash mid-write!
        let seg2 = wal_dir.join(seg_filename(0, 2));
        let mut f = OpenOptions::new().append(true).open(&seg2)?;
        f.write_all(&[0x5A, 0x4D, 0x57, 0x36, 99, 0, 0, 0, 1, 2, 3])?;
        drop(f);

        // Reopen and verify clean tail truncation + exact replay of 1..=20 for both slots.
        let mut g = SegGroup::open(wal_dir.clone(), 0, &BTreeMap::new())?;
        for slot in [0u32, 2u32] {
            let mut next = 0;
            g.replay(slot, 0, 20, |cmd| {
                next += 1;
                ensure!(
                    wire::encode(&cmd)? == wire::encode(&make_cmd(slot, next))?,
                    "wrong replayed command"
                );
                Ok(())
            })?;
            assert_eq!(next, 20);
        }

        // Advance cut on slot 0 to 10 (slot 2 still at 0): seg 1 must NOT be unlinked yet!
        let mut cuts = BTreeMap::from([(0u32, 10u64)]);
        assert_eq!(g.reclaim_covered(&cuts, Some((0, 10)))?, 0);
        assert!(wal_dir.join(seg_filename(0, 1)).exists());

        // Advance cut on slot 2 to 10: seg 1 is now fully covered and unlinked in O(1)!
        cuts.insert(2, 10);
        assert_eq!(g.reclaim_covered(&cuts, Some((2, 10)))?, 1);
        assert!(!wal_dir.join(seg_filename(0, 1)).exists());
        assert!(wal_dir.join(seg_filename(0, 2)).exists());

        // Suffix 10..=20 for both slots remains intact and replayable!
        for slot in [0u32, 2u32] {
            let mut next = 10;
            g.replay(slot, 10, 20, |_| {
                next += 1;
                Ok(())
            })?;
            assert_eq!(next, 20);
        }
        Ok(())
    }
}

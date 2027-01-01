//! v6 Control/Data Split WAL: ACID `WAL.redb` reconciliation (Bug #1), CRC quarantine (Bug #2),
//! and physical on-disk GDPR prefix tracking (Bug #4).
use super::*;
use crate::cluster::config::{ASYNC_FLUSH_BYTES, ASYNC_FLUSH_MS};
use crate::cluster::metadata::Values;
#[cfg(feature = "fault-injection")]
use crate::cluster::pause_before;
use crate::cluster::{
    snapshot,
    wire::{self, Digest},
};
use crate::storage::object::Reference;
use redb::{Database, Durability, Key, ReadableDatabase, ReadableTable, Table};
use redb::{TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

const DESCRIPTIONS: TableDefinition<u64, &[u8]> = TableDefinition::new("descriptions_06");
pub(crate) const OWNED: TableDefinition<(u32, u64, &[u8]), &[u8]> =
    TableDefinition::new("objects_06");
const RETIRED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("retired_objects_06");
pub(crate) const CUT: TableDefinition<u32, &[u8]> = TableDefinition::new("cuts_06");
const NODE: TableDefinition<u32, &[u8]> = TableDefinition::new("identity_06");
pub(crate) const RECOVER: TableDefinition<u32, u8> = TableDefinition::new("unverified_06");
pub(crate) const END: TableDefinition<u32, u64> = TableDefinition::new("last_06");

const SEG_MAGIC: [u8; 8] = *b"ZMWAL006";
const SEG_HDR: u64 = 16;
const FRAME_MAGIC: u32 = 0x5A4D_5736;
const FRAME_HDR: usize = 16;
const FLAG_LZ4: u8 = 1;
const MAX_SEG: u64 = 32 << 20;
const MAX_FRAME: usize = 512 << 20;
const REPLAY_FRAMES: usize = 32;
const REPLAY_BYTES: usize = 4 << 20;
const MAX_BUNDLE: usize = 128;
const ASYNC_DT: Duration = Duration::from_millis(ASYNC_FLUSH_MS);

type SlotMap = BTreeMap<Shard, u64>;
type RecordMap = BTreeMap<TenantId, Record>;

macro_rules! redb_tx {
    ($db:expr, |$tx:ident| $body:expr) => {{
        let mut $tx = $db.begin_write()?;
        $tx.set_durability(Durability::Immediate)?;
        let out = { $body };
        $tx.commit()?;
        anyhow::Ok(out)
    }};
}
macro_rules! redb_get {
    ($tbl:expr, $k:expr, $msg:expr) => {
        unpack($tbl.get($k)?.context($msg)?.value())?
    };
}
macro_rules! redb_collect {
    ($tx:expr, $tbl:expr, |$k:ident, $v:ident| $map:expr) => {
        $tx.open_table($tbl)?
            .iter()?
            .map(|i| {
                let ($k, $v) = i?;
                $map
            })
            .collect::<Result<_>>()?
    };
}
macro_rules! node_puts {
    ($t:expr; $($k:expr => $v:expr),+ $(,)?) => { $(put_packed(&mut $t, $k, $v)?;)+ };
}
macro_rules! touch_tables {
    ($tx:expr; $($t:expr),+ $(,)?) => { $(let _ = $tx.open_table($t)?;)+ };
}
macro_rules! clear_tables {
    ($tx:expr; $($t:expr),+ $(,)?) => { $($tx.open_table($t)?.retain(|_, _| false)?;)+ };
}

fn u32_le(b: &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(b.try_into()?))
}
fn get_u64(m: &SlotMap, s: Shard) -> u64 {
    m.get(&s).copied().unwrap_or(0)
}
fn bump_max(m: &mut SlotMap, s: Shard, v: u64) {
    m.entry(s).and_modify(|e| *e = (*e).max(v)).or_insert(v);
}
fn truncate_sync(file: &mut File, pos: u64) -> Result<()> {
    file.set_len(pos)?;
    file.sync_data()?;
    Ok(())
}
fn unlink(path: &Path) -> Result<()> {
    if path.try_exists()? {
        fs::remove_file(path)?;
    }
    Ok(())
}
fn sync_dir_once(a: &mut ActiveSegment, dir: &Path) -> Result<()> {
    if a.needs_dir_sync {
        snapshot::sync_dir(dir)?;
        a.needs_dir_sync = false;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WalRecord {
    pub(crate) slot: Shard,
    pub(crate) first_index: u64,
    pub(crate) last_index: u64,
    pub(crate) commands: Vec<Command>,
}
#[derive(Serialize)]
struct WalRecordRef<'a> {
    slot: Shard,
    first_index: u64,
    last_index: u64,
    commands: Vec<&'a Command>,
}
pub(crate) enum OwnedDelta {
    Insert(TenantId, Box<Reference>),
    Remove(TenantId, Digest),
    Clear(TenantId),
}
pub(crate) type OwnedDeltas = Vec<(Shard, u64, OwnedDelta)>;
fn collect_owned_deltas(s: Shard, i: u64, cmd: &Command, out: &mut OwnedDeltas) {
    match cmd {
        Command::Archive(op) => {
            if let Some(r) = op.registering() {
                out.push((s, i, OwnedDelta::Insert(op.tenant, Box::new(r.clone()))));
            }
            if let Some(h) = op.forgetting() {
                out.push((s, i, OwnedDelta::Remove(op.tenant, h)));
            }
        }
        Command::ClearTenant { tenant, .. } => out.push((s, i, OwnedDelta::Clear(*tenant))),
        _ => {}
    }
}

fn frame_crc32(len: u32, flags: u8, payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&FRAME_MAGIC.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.update(&[flags, 0, 0, 0]);
    h.update(payload);
    h.finalize()
}
pub(crate) fn encode_frame<T: Serialize>(records: &[T]) -> Result<Vec<u8>> {
    let raw = wire::encode(&records)?;
    let comp = (raw.len() > 256).then(|| lz4_flex::compress_prepend_size(&raw));
    let (flags, payload) = match comp {
        Some(c) if c.len() < raw.len() => (FLAG_LZ4, c),
        _ => (0, raw),
    };
    let len = u32::try_from(payload.len())?;
    let mut out = Vec::with_capacity(FRAME_HDR + payload.len());
    out.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&frame_crc32(len, flags, &payload).to_le_bytes());
    out.extend_from_slice(&[flags, 0, 0, 0]);
    out.extend_from_slice(&payload);
    Ok(out)
}
fn decode_frame(f: &[u8]) -> Result<Vec<WalRecord>> {
    let ok_m = f.len() >= FRAME_HDR && u32_le(&f[0..4])? == FRAME_MAGIC;
    ensure!(ok_m, "invalid WAL frame");
    let (len, crc, flags) = (u32_le(&f[4..8])? as usize, u32_le(&f[8..12])?, f[12]);
    let ok = len <= MAX_FRAME
        && f.len() == FRAME_HDR + len
        && flags & !FLAG_LZ4 == 0
        && f[13..16] == [0; 3];
    ensure!(ok, "invalid WAL header");
    let body = &f[FRAME_HDR..];
    let ok_crc = frame_crc32(len as u32, flags, body) == crc;
    ensure!(ok_crc, "WAL frame CRC32 mismatch");
    if flags & FLAG_LZ4 == 0 {
        return wire::decode(body);
    }
    let ok_lz = body.len() >= 4 && u32_le(&body[..4])? <= MAX_FRAME as u32;
    ensure!(ok_lz, "invalid WAL LZ4 len");
    wire::decode(&lz4_flex::decompress_size_prepended(body)?)
}

#[derive(Clone, Copy)]
struct RecordLoc {
    seg: u64,
    off: u64,
    len: u32,
    first: u64,
    last: u64,
}
#[derive(Default)]
struct SegmentMeta {
    min_by_slot: SlotMap,
    max_by_slot: SlotMap,
    sealed: bool,
}
pub(crate) struct ActiveSegment {
    pub(crate) seq: u64,
    pub(crate) file: File,
    pub(crate) len: u64,
    needs_dir_sync: bool,
}
#[derive(Default)]
pub(crate) struct SegGroup {
    gid: usize,
    dir: PathBuf,
    next_seq: u64,
    active: Option<ActiveSegment>,
    segments: BTreeMap<u64, SegmentMeta>,
    slot_ends: SlotMap,
    slot_index: BTreeMap<Shard, BTreeMap<u64, RecordLoc>>,
    pub(crate) corrupt_slots: BTreeSet<Shard>,
    pending_since: Option<Tick>,
    pending_count: u64,
    pending_bytes: u64,
}

pub(crate) fn seg_filename(gid: usize, seq: u64) -> String {
    format!("g{gid:02}-seg-{seq:08}.log")
}
fn parse_seg(name: &str) -> Option<(usize, u64)> {
    let (g, rest) = name.strip_prefix('g')?.split_once("-seg-")?;
    Some((g.parse().ok()?, rest.strip_suffix(".log")?.parse().ok()?))
}
fn tail_all_zero(file: &mut File, pos: u64, len: u64) -> Result<bool> {
    file.seek(SeekFrom::Start(pos))?;
    let (mut left, mut buf) = (len - pos, [0u8; 4096]);
    while left > 0 {
        let n = file.read(&mut buf[..left.min(4096) as usize])?;
        if n == 0 || buf[..n].iter().any(|&b| b != 0) {
            return Ok(n == 0);
        }
        left -= n as u64;
    }
    Ok(true)
}
fn has_valid_frame_after(file: &mut File, start: u64, len: u64) -> Result<bool> {
    if start + FRAME_HDR as u64 > len {
        return Ok(false);
    }
    let mut buf = vec![0u8; (len - start).min(4 << 20) as usize];
    file.seek(SeekFrom::Start(start))?;
    file.read_exact(&mut buf)?;
    let magic = FRAME_MAGIC.to_le_bytes();
    for i in 0..=buf.len().saturating_sub(FRAME_HDR) {
        if buf[i..i + 4] == magic {
            let fl = FRAME_HDR.saturating_add(u32_le(&buf[i + 4..i + 8])? as usize);
            if i + fl <= buf.len() && decode_frame(&buf[i..i + fl]).is_ok() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

impl SegGroup {
    fn seg_path(&self, seq: u64) -> PathBuf {
        self.dir.join(seg_filename(self.gid, seq))
    }
    pub(crate) fn open(
        dir: PathBuf,
        gid: usize,
        ends: &SlotMap,
        cuts: &SlotMap,
        slots: &[Shard],
        async_io: bool,
    ) -> Result<(Self, OwnedDeltas)> {
        let mut g = Self {
            gid,
            dir,
            next_seq: 1,
            slot_ends: ends.clone(),
            ..Default::default()
        };
        let mut files = Vec::new();
        for e in fs::read_dir(&g.dir)?.flatten() {
            if let Some((gg, seq)) = e.file_name().to_str().and_then(parse_seg)
                && gg == gid
            {
                files.push((seq, e.path()));
            }
        }
        files.sort_by_key(|(seq, _)| *seq);
        let (mut deltas, mut corrupt, total) = (Vec::new(), false, files.len());
        for (i, (seq, path)) in files.into_iter().enumerate() {
            g.next_seq = g.next_seq.max(seq + 1);
            corrupt |= g.scan_segment(seq, &path, i + 1 == total, async_io, cuts, &mut deltas)?;
        }
        if corrupt {
            let all = slots.iter().copied().chain(g.slot_ends.keys().copied());
            g.corrupt_slots.extend(all);
            if g.corrupt_slots.is_empty() {
                g.corrupt_slots.insert(gid as Shard);
            }
        }
        Ok((g, deltas))
    }
    fn index_record(&mut self, meta: Option<&mut SegmentMeta>, slot: Shard, loc: RecordLoc) {
        bump_max(&mut self.slot_ends, slot, loc.last);
        if let Some(m) = meta.or_else(|| self.segments.get_mut(&loc.seg)) {
            let e = m.min_by_slot.entry(slot);
            e.and_modify(|v| *v = (*v).min(loc.first))
                .or_insert(loc.first);
            bump_max(&mut m.max_by_slot, slot, loc.last);
        }
        let idx = self.slot_index.entry(slot).or_default();
        idx.insert(loc.last, loc);
    }
    fn drop_empty_seg(&self, file: File, path: &Path) -> Result<bool> {
        drop(file);
        fs::remove_file(path)?;
        snapshot::sync_dir(&self.dir)?;
        Ok(false)
    }
    fn scan_segment(
        &mut self,
        seq: u64,
        path: &Path,
        is_last: bool,
        async_io: bool,
        cuts: &SlotMap,
        deltas: &mut OwnedDeltas,
    ) -> Result<bool> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        let file_len = file.metadata()?.len();
        if file_len < SEG_HDR {
            if is_last {
                return self.drop_empty_seg(file, path);
            }
            tracing::error!(gid = self.gid, seq, "quarantining truncated sealed WAL");
            return Ok(true);
        }
        let mut header = [0u8; 16];
        file.read_exact(&mut header)?;
        if header[..8] != SEG_MAGIC || u64::from_le_bytes(header[8..16].try_into()?) != seq {
            tracing::error!(gid = self.gid, seq, "quarantining corrupt WAL header");
            return Ok(true);
        }
        let mut meta = SegmentMeta {
            sealed: true,
            ..Default::default()
        };
        let (mut pos, mut corrupt) = (SEG_HDR, false);
        let (mut hdr, mut buf) = ([0u8; FRAME_HDR], Vec::new());
        while pos < file_len {
            if file_len - pos < FRAME_HDR as u64 {
                if is_last {
                    truncate_sync(&mut file, pos)?;
                } else {
                    corrupt = true;
                }
                break;
            }
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut hdr)?;
            let magic = u32_le(&hdr[0..4])?;
            let len = u32_le(&hdr[4..8])? as usize;
            let fl = FRAME_HDR.saturating_add(len);
            let end_over = pos.checked_add(fl as u64).is_none_or(|e| e > file_len);
            let trunc = magic == FRAME_MAGIC && len <= MAX_FRAME && end_over;
            if magic != FRAME_MAGIC || len > MAX_FRAME || trunc {
                let zero = hdr == [0u8; 16] && tail_all_zero(&mut file, pos, file_len)?;
                let no_tail = is_last
                    && (trunc || async_io)
                    && !has_valid_frame_after(&mut file, pos + 1, file_len)?;
                if is_last && (zero || no_tail) {
                    truncate_sync(&mut file, pos)?;
                } else {
                    tracing::error!(gid = self.gid, seq, pos, is_last, "corrupt WAL header");
                    corrupt = true;
                }
                break;
            }
            buf.resize(fl, 0);
            buf[..FRAME_HDR].copy_from_slice(&hdr);
            file.read_exact(&mut buf[FRAME_HDR..])?;
            match decode_frame(&buf) {
                Ok(records) => {
                    for r in records {
                        let cut = get_u64(cuts, r.slot);
                        for (i, cmd) in r.commands.iter().enumerate() {
                            let idx = r.first_index + i as u64;
                            if idx > cut {
                                collect_owned_deltas(r.slot, idx, cmd, deltas);
                            }
                        }
                        let loc = RecordLoc {
                            seg: seq,
                            off: pos,
                            len: fl as u32,
                            first: r.first_index,
                            last: r.last_index,
                        };
                        self.index_record(Some(&mut meta), r.slot, loc);
                    }
                    pos += fl as u64;
                }
                Err(e) => {
                    if is_last && async_io && pos + fl as u64 == file_len {
                        truncate_sync(&mut file, pos)?;
                    } else {
                        tracing::error!(gid = self.gid, seq, pos, is_last, %e, "corrupt WAL frame");
                        corrupt = true;
                    }
                    break;
                }
            }
        }
        if !corrupt && meta.max_by_slot.is_empty() && pos == SEG_HDR {
            return self.drop_empty_seg(file, path);
        }
        self.segments.insert(seq, meta);
        Ok(corrupt)
    }
    pub(crate) fn ensure_active(&mut self) -> Result<&mut ActiveSegment> {
        if self.active.as_ref().is_some_and(|a| a.len >= MAX_SEG) {
            self.seal_active()?;
        }
        if self.active.is_none() {
            let seq = self.next_seq;
            self.next_seq += 1;
            let mut opt = OpenOptions::new();
            opt.create_new(true).read(true).write(true);
            let mut file = opt.open(self.seg_path(seq))?;
            let mut hdr = [0u8; 16];
            hdr[..8].copy_from_slice(&SEG_MAGIC);
            hdr[8..16].copy_from_slice(&seq.to_le_bytes());
            file.write_all(&hdr)?;
            self.segments.insert(seq, SegmentMeta::default());
            self.active = Some(ActiveSegment {
                seq,
                file,
                len: SEG_HDR,
                needs_dir_sync: true,
            });
        }
        self.active.as_mut().context("missing active segment")
    }
    pub(crate) fn seal_active(&mut self) -> Result<()> {
        let Some(mut a) = self.active.take() else {
            return Ok(());
        };
        if a.len > SEG_HDR {
            a.file.sync_data()?;
            sync_dir_once(&mut a, &self.dir)?;
            if let Some(m) = self.segments.get_mut(&a.seq) {
                m.sealed = true;
            }
        } else {
            drop(a.file);
            self.segments.remove(&a.seq);
            let _ = fs::remove_file(self.seg_path(a.seq));
        }
        Ok(())
    }
    pub(crate) fn rotate_if_contains(&mut self, slot: Shard) -> Result<()> {
        let Some(seq) = self.active.as_ref().map(|a| a.seq) else {
            return Ok(());
        };
        if self
            .segments
            .get(&seq)
            .is_some_and(|m| m.max_by_slot.contains_key(&slot))
        {
            self.seal_active()?;
        }
        Ok(())
    }
    pub(crate) fn has_prefix(&self, slot: Shard, through: u64) -> bool {
        let hit = |m: &SegmentMeta| m.min_by_slot.get(&slot).is_some_and(|&min| min <= through);
        through > 0 && self.segments.values().any(hit)
    }
    pub(crate) fn pinning_slots(&self, slot: Shard, through: u64, cuts: &SlotMap) -> Vec<Shard> {
        let mut pins = BTreeSet::new();
        for m in self.segments.values() {
            if m.min_by_slot.get(&slot).is_some_and(|&min| min <= through) {
                for (&o, &max) in &m.max_by_slot {
                    if get_u64(cuts, o) < max {
                        pins.insert(o);
                    }
                }
            }
        }
        pins.into_iter().collect()
    }
    pub(crate) fn reclaim_covered(
        &mut self,
        cuts: &SlotMap,
        prune: Option<(Shard, u64)>,
    ) -> Result<usize> {
        if let Some((s, th)) = prune
            && let Some(idx) = self.slot_index.get_mut(&s)
        {
            *idx = idx.split_off(&th.saturating_add(1));
            if idx.is_empty() {
                self.slot_index.remove(&s);
            }
        }
        let ok_slot = |(&s, &max): (&Shard, &u64)| get_u64(cuts, s) >= max;
        let covered = |(&seq, m): (&u64, &SegmentMeta)| {
            (m.sealed && m.max_by_slot.iter().all(ok_slot)).then_some(seq)
        };
        let seqs: Vec<_> = self.segments.iter().filter_map(covered).collect();
        for &seq in &seqs {
            unlink(&self.seg_path(seq))?;
            self.segments.remove(&seq);
        }
        if !seqs.is_empty() {
            snapshot::sync_dir(&self.dir)?;
        }
        Ok(seqs.len())
    }
    fn clear_all(&mut self) -> Result<()> {
        drop(self.active.take());
        for &seq in self.segments.keys() {
            unlink(&self.seg_path(seq))?;
        }
        self.segments.clear();
        self.slot_ends.clear();
        self.slot_index.clear();
        self.corrupt_slots.clear();
        (self.pending_since, self.pending_count, self.pending_bytes) = (None, 0, 0);
        snapshot::sync_dir(&self.dir)
    }
    pub(crate) fn replay(
        &self,
        slot: Shard,
        from: u64,
        to: u64,
        mut apply: impl FnMut(Command) -> Result<()>,
    ) -> Result<u64> {
        ensure!(!self.corrupt_slots.contains(&slot), "WAL slot quarantined");
        if from == to {
            return Ok(0);
        }
        ensure!(from < to, "checkpoint ahead of WAL");
        let idx = self.slot_index.get(&slot).context("incomplete WAL tail")?;
        let (mut cur, mut bytes) = (from, 0u64);
        let (mut open_seg, mut slab) = (None::<(u64, File)>, Vec::new());
        let mut iter = idx.range((from + 1)..=to).peekable();
        let mut batch = Vec::with_capacity(REPLAY_FRAMES);
        while let Some(&(_, &first)) = iter.peek() {
            batch.clear();
            let (seg_seq, mut bbytes, mut exp) = (first.seg, 0usize, cur);
            while let Some(&(&last, &loc)) = iter.peek() {
                let fl = loc.len as usize;
                let ok_b = loc.seg == seg_seq && batch.len() < REPLAY_FRAMES;
                if !batch.is_empty() && (!ok_b || bbytes.saturating_add(fl) > REPLAY_BYTES) {
                    break;
                }
                let ok_s = exp.checked_add(1) == Some(loc.first)
                    && last == loc.last
                    && last > exp
                    && last - exp <= MAX_BUNDLE as u64;
                ensure!(ok_s, "WAL sequence gap");
                iter.next();
                exp = last;
                bbytes = bbytes.checked_add(fl).context("WAL batch overflow")?;
                batch.push((last, loc));
            }
            if open_seg.as_ref().is_none_or(|(s, _)| *s != seg_seq) {
                open_seg = Some((seg_seq, File::open(self.seg_path(seg_seq))?));
            }
            let file = &open_seg.as_ref().context("missing WAL handle")?.1;
            slab.resize(bbytes, 0);
            let (mut rest, mut spans) = (slab.as_mut_slice(), Vec::with_capacity(batch.len()));
            for &(_, loc) in &batch {
                let (buf, tail) = rest.split_at_mut(loc.len as usize);
                rest = tail;
                spans.push(zm_core::io_uring::ReadSpan {
                    offset: loc.off,
                    buf,
                });
            }
            zm_core::io_uring::read_batch(file, &mut spans)?;
            let mut off = 0usize;
            for &(last, loc) in &batch {
                let fl = loc.len as usize;
                let recs = decode_frame(&slab[off..off + fl])?;
                let want = |r: &WalRecord| r.slot == slot && r.last_index == last;
                let rec = recs.into_iter().find(want).context("missing WAL record")?;
                off += fl;
                let ok = rec.first_index == cur + 1 && rec.commands.len() as u64 == last - cur;
                ensure!(ok, "invalid WAL bundle");
                for cmd in rec.commands {
                    apply(cmd)?;
                }
                (cur, bytes) = (last, bytes + loc.len as u64);
            }
        }
        ensure!(cur == to, "incomplete WAL tail");
        Ok(bytes)
    }
}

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
        let _lock = crate::cluster::lock_file(&root.join("LOCK"), "volume already in use")?;
        let identity = wire::encode(&(kind, id, cfg.layout(), cfg.indexed_log))?;
        if init {
            let empty = fs::read_dir(root)?.all(|e| e.is_ok_and(|v| v.file_name() == "LOCK"));
            ensure!(empty, "bootstrap needs empty volume");
        } else {
            let raw = fs::read(root.join("IDENTITY")).context("uninitialized volume")?;
            ensure!(raw == identity, "volume identity changed");
        }
        Ok(Self {
            _lock,
            path: root.into(),
            identity,
        })
    }
    pub fn publish(&self) -> Result<()> {
        snapshot::atomic(&self.path.join("IDENTITY"), &self.identity)
    }
}

pub(crate) fn pack<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    let raw = wire::encode(v)?;
    let mut out = Vec::with_capacity(32 + raw.len());
    out.extend_from_slice(&wire::sha256(&raw));
    out.extend_from_slice(&lz4_flex::compress_prepend_size(&raw));
    Ok(out)
}
pub(crate) fn unpack<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    let ok = data.len() >= 36 && u32_le(&data[32..36])? <= 512 << 20;
    ensure!(ok, "invalid WAL length");
    let raw = lz4_flex::decompress_size_prepended(&data[32..])?;
    ensure!(wire::sha256(&raw) == data[..32], "WAL checksum mismatch");
    wire::decode(&raw)
}
fn put_packed<K: Key + 'static, T: Serialize>(
    tbl: &mut Table<K, &[u8]>,
    k: K::SelfType<'_>,
    v: &T,
) -> Result<()> {
    tbl.insert(k, pack(v)?.as_slice())?;
    Ok(())
}
fn mark_recover_owned(tx: &WriteTransaction, route: &Route, node: NodeId) -> Result<()> {
    let mut pend = tx.open_table(RECOVER)?;
    for s in (0..route.ring.slots).filter(|&s| route.owners(s).contains(&node)) {
        pend.insert(s, 1)?;
    }
    Ok(())
}
pub(crate) fn apply_owned(
    owned: &mut Table<(u32, u64, &[u8]), &[u8]>,
    deltas: &[(Shard, u64, OwnedDelta)],
    skip: Option<&BTreeSet<Shard>>,
) -> Result<()> {
    for (slot, _, d) in deltas {
        if skip.is_some_and(|s| s.contains(slot)) {
            continue;
        }
        match d {
            OwnedDelta::Insert(t, r) => {
                put_packed(owned, (*slot, t.get(), r.digest.as_slice()), r.as_ref())?
            }
            OwnedDelta::Remove(t, h) => {
                owned.remove((*slot, t.get(), h.as_slice()))?;
            }
            OwnedDelta::Clear(t) => {
                let b = (*slot, t.get(), &[][..])..=(*slot, t.get(), &[255u8; 32][..]);
                owned.retain_in(b, |_, _| false)?;
            }
        }
    }
    Ok(())
}

pub(crate) struct Wal {
    db: Database,
    grouped: bool,
    asynchronous: bool,
    pub(super) group_count: usize,
    groups: Vec<Mutex<SegGroup>>,
    cut_indices: Mutex<SlotMap>,
    trimming: Mutex<SlotMap>,
    pub root: Root,
    pub volume: Id,
    origin: Mutex<Option<Digest>>,
    pub retired: Mutex<BTreeMap<Digest, (i64, Reference)>>,
    pub(super) metrics: Arc<Metrics>,
}

impl Wal {
    fn write_tx<T>(&self, f: impl FnOnce(&WriteTransaction) -> Result<T>) -> Result<T> {
        redb_tx!(self.db, |tx| f(&tx)?)
    }
    fn node_put<T: Serialize>(&self, key: u32, val: &T) -> Result<()> {
        self.write_tx(|tx| put_packed(&mut tx.open_table(NODE)?, key, val))
    }
    pub fn open(p: &Path, net: &Network, id: NodeId, m: Mount, gc: usize) -> Result<(Self, Route)> {
        let (init, cfg, gc) = (m != Mount::Existing, &net.cfg, gc.max(1));
        let root = Root::open(p, cfg, id, init, "storage")?;
        let wal_dir = p.join("wal");
        fs::create_dir_all(&wal_dir)?;
        let mut b = Database::builder();
        b.set_cache_size((cfg.resources.working_set_mib / 32).clamp(8, 32) << 20);
        let dbp = p.join("WAL.redb");
        let db = if init { b.create(dbp)? } else { b.open(dbp)? };
        let mut fmt = root.identity.clone();
        let g = cfg.grouped_log;
        let tag = if g { "/grouped-wal/2" } else { "/seg-wal/2" };
        fmt.extend_from_slice(tag.as_bytes());
        let (route, gc) = if init {
            let route = cfg.route()?;
            let (recs, vol) = (cfg.records()?, cfg.node(id)?.volume()?);
            redb_tx!(db, |tx| {
                let mut info = tx.open_table(NODE)?;
                info.insert(0, fmt.as_slice())?;
                node_puts!(info; 1 => &route, 2 => &recs, 3 => &vol, 5 => &(cfg.generation, cfg.digest), 6 => &(gc as u32));
                if m == Mount::Recover {
                    mark_recover_owned(&tx, &route, id)?;
                }
                touch_tables!(tx; DESCRIPTIONS, OWNED, RETIRED, CUT, END, RECOVER);
            })?;
            snapshot::sync_dir(&wal_dir)?;
            root.publish()?;
            (route, gc)
        } else {
            let tx = db.begin_read()?;
            let tbl = tx.open_table(NODE)?;
            let got = tbl.get(0)?.context("missing WAL identity")?;
            ensure!(got.value() == fmt, "WAL format changed");
            let (gen_n, dig): (u64, Digest) = redb_get!(tbl, 5, "missing gen guard");
            let ok = (gen_n == cfg.generation && dig == cfg.digest)
                || (gen_n + 1 == cfg.generation && snapshot::name(&dig) == cfg.parent_digest);
            ensure!(ok, "rejected config rollback, gap or fork");
            let stored = tbl.get(6)?.map(|v| unpack::<u32>(v.value())).transpose()?;
            let gc = stored.map_or(gc, |n| (n as usize).max(1));
            (redb_get!(tbl, 1, "missing route"), gc)
        };
        if route.ring.version == cfg.generation {
            route.validate(cfg)?;
        }
        let rtx = db.begin_read()?;
        let nt = rtx.open_table(NODE)?;
        let volume: Id = redb_get!(nt, 3, "missing device id");
        let vol_ok = volume == cfg.node(id)?.volume()? && net.local_volume.set(volume).is_ok();
        ensure!(vol_ok, "wrong or mounted volume");
        let origin = nt.get(4)?.map(|v| unpack(v.value())).transpose()?;
        let retired = redb_collect!(rtx, RETIRED, |_k, v| {
            let (at, r): (i64, Reference) = unpack(v.value())?;
            Ok((r.digest, (at, r)))
        });
        let cut_indices: SlotMap = redb_collect!(rtx, CUT, |k, v| {
            Ok((k.value(), unpack::<Image>(v.value())?.index))
        });
        let end_hints: SlotMap = redb_collect!(rtx, END, |k, v| Ok((k.value(), v.value())));
        let mut recovering: BTreeSet<Shard> = redb_collect!(rtx, RECOVER, |k, _v| Ok(k.value()));
        drop((nt, rtx));
        let asynchronous = cfg.write_mode.asynchronous();
        let (mut groups, mut deltas) = (Vec::with_capacity(gc), Vec::new());
        for gid in 0..gc {
            let in_g = |s: Shard| s as usize % gc == gid;
            let g_ends: SlotMap = end_hints
                .iter()
                .filter(|&(&s, _)| in_g(s))
                .map(|(&s, &e)| (s, e))
                .collect();
            let g_slots: Vec<_> = (0..cfg.shard_count).filter(|&s| in_g(s)).collect();
            let dir = wal_dir.clone();
            let (group, mut gd) =
                SegGroup::open(dir, gid, &g_ends, &cut_indices, &g_slots, asynchronous)?;
            recovering.extend(&group.corrupt_slots);
            deltas.append(&mut gd);
            groups.push(Mutex::new(group));
        }
        let wal = Self {
            retired: Mutex::new(retired),
            root,
            db,
            volume,
            origin: Mutex::new(origin),
            metrics: net.metrics.clone(),
            grouped: cfg.grouped_log,
            asynchronous,
            group_count: gc,
            groups,
            cut_indices: Mutex::new(cut_indices),
            trimming: Mutex::default(),
        };
        if !deltas.is_empty() {
            deltas.sort_by_key(|(s, idx, _)| (*s, *idx));
            wal.write_tx(|tx| apply_owned(&mut tx.open_table(OWNED)?, &deltas, Some(&recovering)))?;
        }
        Ok((wal, route))
    }
    pub(super) fn group_of(&self, s: Shard) -> usize {
        s as usize % self.group_count
    }
    pub(super) fn origin(&self) -> Option<Digest> {
        *self.origin.lock()
    }
    pub(super) fn schema(&self, id: TenantId) -> Result<(u64, Values)> {
        let tx = self.db.begin_read()?;
        let tbl = tx.open_table(DESCRIPTIONS)?;
        let v = tbl.get(id.get())?.map(|b| unpack(b.value())).transpose()?;
        Ok(v.unwrap_or_default())
    }
    pub(super) fn set_schema(&self, id: TenantId, ver: u64, rows: &Values) -> Result<()> {
        self.write_tx(|tx| {
            let mut t = tx.open_table(DESCRIPTIONS)?;
            if rows.is_empty() {
                t.remove(id.get())?;
            } else {
                put_packed(&mut t, id.get(), &(ver, rows))?;
            }
            Ok(())
        })
    }
    pub(super) fn guard(&self, cfg: &Deployment) -> Result<()> {
        self.node_put(5, &(cfg.generation, cfg.digest))
    }
    pub fn route(&self, route: &Route) -> Result<()> {
        self.node_put(1, route)
    }
    pub fn quarantine(&self, slot: Shard) -> Result<()> {
        self.write_tx(|tx| {
            tx.open_table(RECOVER)?.insert(slot, 1)?;
            Ok(())
        })
    }
    pub fn mark_origin(&self, dig: Digest) -> Result<()> {
        self.node_put(4, &dig)?;
        *self.origin.lock() = Some(dig);
        Ok(())
    }
    pub fn records(&self) -> Result<RecordMap> {
        let tx = self.db.begin_read()?;
        let tbl = tx.open_table(NODE)?;
        Ok(redb_get!(tbl, 2, "missing tenant bootstrap"))
    }
    pub fn commission(&self, r: &Route, recs: &RecordMap, node: NodeId, rec: bool) -> Result<()> {
        self.write_tx(|tx| {
            let mut info = tx.open_table(NODE)?;
            node_puts!(info; 1 => r, 2 => recs);
            if rec {
                mark_recover_owned(tx, r, node)?;
            }
            Ok(())
        })
    }
    pub(super) fn vacate(&self, records: &RecordMap) -> Result<()> {
        self.write_tx(|tx| {
            use redb::ReadableTableMetadata;
            let clean = tx.open_table(OWNED)?.is_empty()?
                && tx.open_table(RETIRED)?.is_empty()?
                && tx.open_table(RECOVER)?.is_empty()?;
            ensure!(clean, "unfinished cleanup or damaged slot");
            let mut info = tx.open_table(NODE)?;
            put_packed(&mut info, 2, records)?;
            info.remove(4)?;
            clear_tables!(tx; END, CUT, DESCRIPTIONS);
            Ok(())
        })?;
        for g in &self.groups {
            g.lock().clear_all()?;
        }
        *self.origin.lock() = None;
        self.cut_indices.lock().clear();
        self.trimming.lock().clear();
        self.metrics.journal_retiring_slots.store(0, Relaxed);
        Ok(())
    }
    pub fn damaged(&self) -> Result<BTreeSet<Shard>> {
        let tx = self.db.begin_read()?;
        let mut slots: BTreeSet<_> = redb_collect!(tx, RECOVER, |k, _v| Ok(k.value()));
        for g in &self.groups {
            slots.extend(&g.lock().corrupt_slots);
        }
        Ok(slots)
    }
    pub fn recover(&self, slot: Shard) -> Result<(Option<Image>, u64)> {
        let tx = self.db.begin_read()?;
        let end_db = tx.open_table(END)?.get(slot)?.map_or(0, |v| v.value());
        let ct = tx.open_table(CUT)?;
        let raw = ct.get(slot)?;
        let img = raw.map(|v| unpack::<Image>(v.value())).transpose()?;
        drop((ct, tx));
        let mem = get_u64(&self.groups[self.group_of(slot)].lock().slot_ends, slot);
        let last = end_db.max(mem);
        let ok = img
            .as_ref()
            .is_none_or(|i| i.shard == slot && i.index <= last);
        ensure!(ok, "invalid checkpoint ref");
        if let Some(i) = img.as_ref().filter(|i| self.has_prefix(slot, i.index)) {
            self.track_prefix(slot, Some(i.index));
        }
        Ok((img, last))
    }
    pub(super) fn has_prefix(&self, slot: Shard, through: u64) -> bool {
        let g = self.groups[self.group_of(slot)].lock();
        g.has_prefix(slot, through)
    }
    pub(super) fn pinning_slots(&self, slot: Shard, through: u64) -> Result<Vec<Shard>> {
        let cuts = self.cut_indices.lock().clone();
        let mut g = self.groups[self.group_of(slot)].lock();
        g.rotate_if_contains(slot)?;
        g.reclaim_covered(&cuts, None)?;
        Ok(g.pinning_slots(slot, through, &cuts))
    }
    fn next_trim(&self, gid: usize) -> Option<(Shard, u64)> {
        let t = self.trimming.lock();
        let hit = t.iter().find(|&(&s, _)| self.group_of(s) == gid);
        hit.map(|(&s, &i)| (s, i))
    }
    fn track_prefix(&self, slot: Shard, through: Option<u64>) {
        let mut p = self.trimming.lock();
        if let Some(idx) = through {
            p.insert(slot, idx);
        } else {
            p.remove(&slot);
        }
        let m = &self.metrics.journal_retiring_slots;
        m.store(p.len() as u64, Relaxed);
    }
    pub(super) fn trim_idle(&self) -> Result<()> {
        let cuts = self.cut_indices.lock().clone();
        for gid in 0..self.group_count {
            let Some((slot, through)) = self.next_trim(gid) else {
                continue;
            };
            #[cfg(feature = "fault-injection")]
            pause_before(
                &self.root.path,
                "WAL_TRIM_SYNC",
                self.metrics.journal_retiring_slots.load(Relaxed),
            )?;
            let mut g = self.groups[gid].lock();
            g.reclaim_covered(&cuts, Some((slot, through)))?;
            drop(g);
            self.track_prefix(slot, None);
        }
        Ok(())
    }
    pub fn replay(
        &self,
        s: Shard,
        from: u64,
        to: u64,
        f: impl FnMut(Command) -> Result<()>,
    ) -> Result<u64> {
        self.groups[self.group_of(s)].lock().replay(s, from, to, f)
    }
    pub(super) fn flush_due(&self) -> bool {
        let due = |g: &Mutex<SegGroup>| {
            g.lock()
                .pending_since
                .is_some_and(|t| t.elapsed() >= ASYNC_DT)
        };
        self.asynchronous && self.groups.iter().any(due)
    }
    fn record_fdatasync(&self, elapsed: Duration) {
        let ns = elapsed.as_nanos() as u64;
        self.metrics.journal_fdatasync.observe(ns);
        self.metrics.journal_fdatasync_ns.fetch_add(ns, Relaxed);
    }
    fn clear_pending_group(&self, g: &mut SegGroup) {
        if !self.asynchronous {
            return;
        }
        g.pending_since = None;
        let cnt = std::mem::take(&mut g.pending_count);
        let bytes = std::mem::take(&mut g.pending_bytes);
        if cnt > 0 {
            if self.metrics.journal_pending.fetch_sub(cnt, Relaxed) <= cnt {
                self.metrics.journal_pending_since.store(0, Relaxed);
            }
            self.metrics.journal_flushed.fetch_add(cnt, Relaxed);
        }
        if bytes > 0 {
            self.metrics.journal_pending_bytes.fetch_sub(bytes, Relaxed);
        }
    }
    pub(super) fn flush_pending(&self) -> Result<()> {
        if !self.asynchronous {
            return Ok(());
        }
        let mut dirty: Vec<_> = self.groups.iter().map(Mutex::lock).collect();
        dirty.retain(|g| g.pending_count > 0);
        if dirty.is_empty() {
            return Ok(());
        }
        #[cfg(feature = "fault-injection")]
        pause_before(&self.root.path, "ASYNC_FLUSH", 0)?;
        let sync = Tick::now();
        let mut files = Vec::with_capacity(dirty.len());
        dirty
            .iter()
            .for_each(|g| _ = g.active.as_ref().map(|a| files.push(&a.file)));
        if !files.is_empty() {
            zm_core::io_uring::fdatasync_batch(&files)?;
        }
        let mut synced = Vec::new();
        for g in &mut dirty {
            let dir = g.dir.clone();
            if let Some(a) = g.active.as_mut().filter(|a| a.needs_dir_sync) {
                if !synced.contains(&dir) {
                    snapshot::sync_dir(&dir)?;
                    synced.push(dir);
                }
                a.needs_dir_sync = false;
            }
        }
        self.record_fdatasync(sync.elapsed());
        dirty.iter_mut().for_each(|g| self.clear_pending_group(g));
        Ok(())
    }
    pub(super) fn append(&self, mut entries: Vec<Entry>) -> Result<Vec<Entry>> {
        if entries.is_empty() {
            return Ok(entries);
        }
        let first = self.group_of(entries[0].slot);
        if entries.iter().all(|e| self.group_of(e.slot) == first) {
            self.append_group(first, &mut entries)?;
            return Ok(entries);
        }
        let n = entries.len();
        let by_g = bucket(self.group_count, entries.into_iter().map(|e| (e.slot, e)));
        let mut flat = Vec::with_capacity(n);
        for (gid, items) in by_g.into_iter().enumerate().filter(|(_, v)| !v.is_empty()) {
            let (idxs, mut sub): (Vec<_>, Vec<_>) = items.into_iter().unzip();
            self.append_group(gid, &mut sub)?;
            flat.extend(idxs.into_iter().zip(sub));
        }
        scatter(n, flat)
    }
    pub(super) fn append_group(&self, gid: usize, entries: &mut [Entry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let (start, mut guard) = (Tick::now(), self.groups[gid].lock());
        let g = &mut *guard;
        let limit = if self.grouped { MAX_BUNDLE } else { 1 };
        let mut slots = BTreeMap::<Shard, Vec<usize>>::new();
        for (i, e) in entries.iter_mut().enumerate() {
            e.bytes = 0;
            slots.entry(e.slot).or_default().push(i);
        }
        let (mut records, mut metas) = (Vec::new(), Vec::new());
        for (&slot, idxs) in &slots {
            let (mut last, mut pos) = (get_u64(&g.slot_ends, slot), 0);
            while pos < idxs.len() {
                let mut sz = 0usize;
                let fit = |&&i: &&usize| match &entries[i].command {
                    Command::Write { write, .. } | Command::Indexed { write, .. } => {
                        sz += write.chunk.payload.len();
                        sz <= 512 << 10
                    }
                    _ => false,
                };
                let it = idxs[pos..].iter().take(limit);
                let cnt = it.take_while(fit).count().max(1);
                let bundle = &idxs[pos..pos + cnt];
                pos += cnt;
                let first_index = entries[bundle[0]].index;
                let mut commands = Vec::with_capacity(cnt);
                for &i in bundle {
                    let ok = last.checked_add(1) == Some(entries[i].index);
                    ensure!(ok, "noncontiguous WAL append");
                    last = entries[i].index;
                    commands.push(&entries[i].command);
                }
                records.push(WalRecordRef {
                    slot,
                    first_index,
                    last_index: last,
                    commands,
                });
                metas.push((slot, first_index, last));
            }
        }
        let frame = encode_frame(&records)?;
        drop(records);
        let (bytes, mut deltas) = (frame.len() as u64, Vec::new());
        for e in entries.iter() {
            collect_owned_deltas(e.slot, e.index, &e.command, &mut deltas);
        }
        let pure = entries.iter().all(|e| is_write(&e.command));
        let m = &self.metrics;
        let due = g.pending_since.is_some_and(|t| t.elapsed() >= ASYNC_DT);
        let pend = m.journal_pending_bytes.load(Relaxed).saturating_add(bytes);
        let buffered = self.asynchronous && pure && pend < ASYNC_FLUSH_BYTES && !due;
        m.journal_append_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
        #[cfg(feature = "fault-injection")]
        {
            let hook = if buffered { "WAL_BUFFER" } else { "WAL_SYNC" };
            pause_before(&self.root.path, hook, entries[0].index)?;
        }
        let sync_start = Tick::now();
        let (seg, off) = {
            let dir = g.dir.clone();
            let a = g.ensure_active()?;
            let pos = (a.seq, a.len);
            if buffered {
                a.file.write_all(&frame)?;
            } else {
                zm_core::io_uring::write_all_and_sync(&a.file, &frame, true)?;
                sync_dir_once(a, &dir)?;
            }
            a.len += bytes;
            pos
        };
        if !deltas.is_empty() {
            self.write_tx(|tx| apply_owned(&mut tx.open_table(OWNED)?, &deltas, None))?;
        }
        for &(slot, first, last) in &metas {
            let loc = RecordLoc {
                seg,
                off,
                len: frame.len() as u32,
                first,
                last,
            };
            g.index_record(None, slot, loc);
        }
        let (base, mut rem) = (bytes / slots.len() as u64, bytes % slots.len() as u64);
        for idxs in slots.values() {
            if let Some(&tail) = idxs.last() {
                entries[tail].bytes = base + u64::from(rem > 0);
                rem = rem.saturating_sub(1);
            }
        }
        let n = entries.len() as u64;
        if buffered {
            g.pending_since.get_or_insert(start);
            g.pending_count += n;
            g.pending_bytes += bytes;
            if m.journal_pending.fetch_add(n, Relaxed) == 0 {
                m.journal_pending_since
                    .store(wall_ms().max(1) as u64, Relaxed);
            }
            m.journal_pending_bytes.fetch_add(bytes, Relaxed);
            m.journal_buffered.fetch_add(n, Relaxed);
        } else {
            self.record_fdatasync(sync_start.elapsed());
            self.clear_pending_group(g);
        }
        // Drop `self.trimming` lock BEFORE `track_prefix` to avoid self-deadlock!
        let trim = self.next_trim(gid);
        if let Some((tslot, through)) = trim {
            let cuts = self.cut_indices.lock().clone();
            match g.reclaim_covered(&cuts, Some((tslot, through))) {
                Ok(_) => self.track_prefix(tslot, None),
                Err(e) => tracing::warn!(slot = tslot, %e, "WAL reclamation deferred"),
            }
        }
        drop(guard);
        m.journal_entries.fetch_add(n, Relaxed);
        m.journal_bytes.fetch_add(bytes, Relaxed);
        #[cfg(feature = "fault-injection")]
        pause_before(&self.root.path, "WAL_APPLY", entries[0].index)?;
        Ok(())
    }
    pub fn forget(&self, digests: &[Digest]) -> Result<()> {
        self.write_tx(|tx| {
            let mut t = tx.open_table(RETIRED)?;
            for h in digests {
                t.remove(h.as_slice())?;
            }
            Ok(())
        })?;
        let mut r = self.retired.lock();
        digests.iter().for_each(|h| _ = r.remove(h));
        Ok(())
    }
    pub fn publish(&self, image: &Image) -> Result<()> {
        self.install(image, false)
    }
    pub fn replace(&self, image: &Image) -> Result<()> {
        self.install(image, true)
    }
    fn install(&self, image: &Image, replace: bool) -> Result<()> {
        let (s, gid) = (image.shard, self.group_of(image.shard));
        {
            let mut g = self.groups[gid].lock();
            if self.asynchronous && g.pending_count > 0 {
                let (sync, dir) = (Tick::now(), g.dir.clone());
                if let Some(a) = &mut g.active {
                    a.file.sync_data()?;
                    sync_dir_once(a, &dir)?;
                }
                self.record_fdatasync(sync.elapsed());
                self.clear_pending_group(&mut g);
            }
            g.rotate_if_contains(s)?;
        }
        let mut tx = self.db.begin_write()?;
        let mut pending = vec![];
        if replace {
            let (mut owned, mut retired) = (tx.open_table(OWNED)?, tx.open_table(RETIRED)?);
            let bounds = (s, 0u64, &[][..])..=(s, u64::MAX, &[255u8; 32][..]);
            let now = wall_ms();
            for row in owned.range(bounds.clone())? {
                let r: Reference = unpack(row?.1.value())?;
                put_packed(&mut retired, r.digest.as_slice(), &(now, &r))?;
                pending.push((r.digest, (now, r)));
            }
            owned.retain_in(bounds, |_, _| false)?;
        }
        tx.set_durability(Durability::Immediate)?;
        {
            tx.open_table(RECOVER)?.remove(s)?;
            put_packed(&mut tx.open_table(CUT)?, s, image)?;
            let mut end = tx.open_table(END)?;
            let mem = get_u64(&self.groups[gid].lock().slot_ends, s);
            let last = end.get(s)?.map_or(0, |v| v.value()).max(mem);
            end.insert(s, last.max(image.index))?;
        }
        #[cfg(feature = "fault-injection")]
        pause_before(&self.root.path, "CUT_COMMIT", image.index)?;
        tx.commit()?;
        #[cfg(feature = "fault-injection")]
        pause_before(&self.root.path, "CUT_ACK", image.index)?;
        self.cut_indices.lock().insert(s, image.index);
        {
            let mut g = self.groups[gid].lock();
            g.corrupt_slots.remove(&s);
            bump_max(&mut g.slot_ends, s, image.index);
            if replace || !self.grouped {
                let cuts = self.cut_indices.lock().clone();
                g.reclaim_covered(&cuts, Some((s, image.index)))?;
            }
        }
        if self.grouped {
            let track = (!replace && self.has_prefix(s, image.index)).then_some(image.index);
            self.track_prefix(s, track);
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

    fn open_test(dir: PathBuf, gid: usize) -> Result<SegGroup> {
        Ok(SegGroup::open(dir, gid, &BTreeMap::new(), &BTreeMap::new(), &[], false)?.0)
    }

    fn test_wal(root_dir: &Path, asynchronous: bool, group_count: usize) -> Result<Wal> {
        let wal_dir = root_dir.join("wal");
        fs::create_dir_all(&wal_dir)?;
        let db = Database::create(root_dir.join("WAL.redb"))?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root_dir.join("LOCK"))?;
        let groups = (0..group_count)
            .map(|gid| {
                Ok(Mutex::new(
                    SegGroup::open(
                        wal_dir.clone(),
                        gid,
                        &BTreeMap::new(),
                        &BTreeMap::new(),
                        &[],
                        asynchronous,
                    )?
                    .0,
                ))
            })
            .collect::<Result<_>>()?;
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
        let chunk = Arc::new(wire::Chunk {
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
        });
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
        let (mut segment_bytes_by_engine, mut replayed_by_engine) = (Vec::new(), Vec::new());
        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let dir = tempfile::tempdir()?;
            let wal = test_wal(dir.path(), false, 2)?;
            let before = io_uring::metrics();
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
                let (w, f, s, e) = (
                    after.write_ops - before.write_ops,
                    after.fsync_ops - before.fsync_ops,
                    after.submissions - before.submissions,
                    after.enters - before.enters,
                );
                assert!(w >= 4 && f >= 4 && s >= e && s - e >= 4);
            } else {
                assert!(!io_uring::is_active());
            }
            {
                let g = wal.groups[0].lock();
                assert!(!g.active.as_ref().context("missing active")?.needs_dir_sync);
                assert_eq!(g.pending_count, 0);
            }
            let seg_path = dir.path().join("wal").join(seg_filename(0, 1));
            segment_bytes_by_engine.push((engine, fs::read(&seg_path)?));
            let (reopened, _) = SegGroup::open(
                dir.path().join("wal"),
                0,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[],
                false,
            )?;
            let mut decoded = Vec::new();
            let b0 = reopened.replay(0, 0, 8, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            let b2 = reopened.replay(2, 0, 4, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            assert!(b0 > 0 && b2 > 0 && decoded.len() == 12);
            replayed_by_engine.push((engine, decoded));
        }
        if segment_bytes_by_engine.len() == 2 {
            assert_eq!(segment_bytes_by_engine[0].1, segment_bytes_by_engine[1].1);
            assert_eq!(replayed_by_engine[0].1, replayed_by_engine[1].1);
        }
        Ok(())
    }

    #[test]
    fn flush_pending_batches_multi_group_fdatasync_and_updates_metrics() -> Result<()> {
        let _lock = io_test::lock();
        let mut segment_snapshots = Vec::new();
        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let dir = tempfile::tempdir()?;
            let group_count = 4usize;
            let wal = test_wal(dir.path(), true, group_count)?;
            for gid in 0..group_count {
                let mut entries =
                    vec![sample_entry(gid as Shard, 1), sample_entry(gid as Shard, 2)];
                wal.append_group(gid, &mut entries)?;
            }
            let expected_entries = (group_count * 2) as u64;
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), expected_entries);
            assert_eq!(wal.metrics.journal_flushed.load(Relaxed), 0);
            assert!(wal.metrics.journal_pending_bytes.load(Relaxed) > 0);
            assert!(wal.metrics.journal_pending_since.load(Relaxed) > 0);
            let before = io_uring::metrics();
            wal.flush_pending()?;
            let after = io_uring::metrics();
            if engine == IoEngine::Uring {
                let (f, s, e) = (
                    after.fsync_ops - before.fsync_ops,
                    after.submissions - before.submissions,
                    after.enters - before.enters,
                );
                assert!(f >= group_count as u64 && s >= e && s - e >= (group_count as u64 - 1));
            }
            assert_eq!(wal.metrics.journal_pending.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_pending_bytes.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_pending_since.load(Relaxed), 0);
            assert_eq!(wal.metrics.journal_flushed.load(Relaxed), expected_entries);
            assert!(wal.metrics.journal_fdatasync_ns.load(Relaxed) > 0);
            let clean_before = io_uring::metrics();
            wal.flush_pending()?;
            if engine == IoEngine::Uring {
                assert_eq!(io_uring::metrics().fsync_ops - clean_before.fsync_ops, 0);
            }
            for gid in [1usize, 3usize] {
                wal.append_group(gid, &mut [sample_entry(gid as Shard, 3)])?;
            }
            let p_before = io_uring::metrics();
            wal.flush_pending()?;
            let p_after = io_uring::metrics();
            if engine == IoEngine::Uring {
                let (f, s, e) = (
                    p_after.fsync_ops - p_before.fsync_ops,
                    p_after.submissions - p_before.submissions,
                    p_after.enters - p_before.enters,
                );
                assert!(f >= 2 && s >= e && s - e >= 1);
            }
            assert_eq!(
                wal.metrics.journal_flushed.load(Relaxed),
                expected_entries + 2
            );
            let mut segs = Vec::with_capacity(group_count);
            for gid in 0..group_count {
                segs.push(fs::read(dir.path().join("wal").join(seg_filename(gid, 1)))?);
                let (reopened, _) = SegGroup::open(
                    dir.path().join("wal"),
                    gid,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &[],
                    true,
                )?;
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
            assert_eq!(segment_snapshots[0].1, segment_snapshots[1].1);
        }
        Ok(())
    }

    #[test]
    fn segmented_wal_replays_bundles_truncates_partial_tail_and_unlinks_covered_segments()
    -> Result<()> {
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
            let chunk = Arc::new(wire::Chunk {
                tenant,
                dictionary: 1,
                shard: slot,
                id: Id(42, index),
                sequence: 0,
                logical: 8,
                digest: [0; 32],
                payload: index.to_le_bytes().to_vec(),
            });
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
        let mut g = open_test(wal_dir.clone(), 0)?;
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
            active.file.write_all(&frame)?;
            active.len += frame.len() as u64;
            assert_eq!(active.seq, seg_idx);
            g.seal_active()?;
        }
        let seg2 = wal_dir.join(seg_filename(0, 2));
        OpenOptions::new()
            .append(true)
            .open(&seg2)?
            .write_all(&[0x5A, 0x4D, 0x57, 0x36, 99, 0, 0, 0, 1, 2, 3])?;
        let mut g = open_test(wal_dir.clone(), 0)?;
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
        let mut cuts = BTreeMap::from([(0u32, 10u64)]);
        assert_eq!(g.reclaim_covered(&cuts, Some((0, 10)))?, 0);
        assert!(wal_dir.join(seg_filename(0, 1)).exists());
        assert!(g.has_prefix(0, 10));
        cuts.insert(2, 10);
        assert_eq!(g.reclaim_covered(&cuts, Some((2, 10)))?, 1);
        assert!(!wal_dir.join(seg_filename(0, 1)).exists());
        assert!(!g.has_prefix(0, 10));
        assert!(wal_dir.join(seg_filename(0, 2)).exists());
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

    #[test]
    fn wal_frame_decoder_rejects_corruption_and_sealed_segment_errors_fail_open() -> Result<()> {
        let recs = vec![WalRecord {
            slot: 0,
            first_index: 1,
            last_index: 1,
            commands: vec![Command::Maintenance {
                tenant: "7".parse().unwrap(),
                at: 100,
                expiry_limit: 200,
            }],
        }];
        let valid = encode_frame(&recs)?;
        assert_eq!(decode_frame(&valid)?.len(), 1);
        assert!(decode_frame(&valid[..8]).is_err());
        for (idx, xor) in [(0, 1), (8, 1), (12, 2), (13, 1)] {
            let mut bad = valid.clone();
            bad[idx] ^= xor;
            assert!(decode_frame(&bad).is_err());
        }
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(decode_frame(&trailing).is_err());
        let bad_payload = vec![0xFFu8; 8];
        let mut lz4_frame = Vec::new();
        lz4_frame.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
        lz4_frame.extend_from_slice(&(bad_payload.len() as u32).to_le_bytes());
        lz4_frame.extend_from_slice(
            &frame_crc32(bad_payload.len() as u32, FLAG_LZ4, &bad_payload).to_le_bytes(),
        );
        lz4_frame.extend_from_slice(&[FLAG_LZ4, 0, 0, 0]);
        lz4_frame.extend_from_slice(&bad_payload);
        assert!(decode_frame(&lz4_frame).is_err());
        let dir = tempfile::tempdir()?;
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir)?;
        let mut g = open_test(wal_dir.clone(), 0)?;
        for seq in 1..=2 {
            let r = vec![WalRecord {
                slot: 0,
                first_index: seq,
                last_index: seq,
                commands: vec![Command::Maintenance {
                    tenant: "7".parse().unwrap(),
                    at: seq as i64,
                    expiry_limit: 200,
                }],
            }];
            let frame = encode_frame(&r)?;
            let active = g.ensure_active()?;
            active.file.write_all(&frame)?;
            active.len += frame.len() as u64;
            g.seal_active()?;
        }
        let seg1 = wal_dir.join(seg_filename(0, 1));
        let mut raw = fs::read(&seg1)?;
        *raw.last_mut().unwrap() ^= 0xAA;
        fs::write(&seg1, raw)?;
        let reopened = open_test(wal_dir.clone(), 0)?;
        assert!(reopened.corrupt_slots.contains(&0));
        assert!(reopened.replay(0, 0, 2, |_| Ok(())).is_err());
        assert!(g.replay(0, 5, 2, |_| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn replay_batches_multiple_frames_with_io_uring_and_matches_posix() -> Result<()> {
        let _lock = io_test::lock();
        let dir = tempfile::tempdir()?;
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir)?;
        let mut g = open_test(wal_dir.clone(), 0)?;
        for seq in 1..=10u64 {
            let recs = vec![WalRecord {
                slot: 0,
                first_index: seq,
                last_index: seq,
                commands: vec![Command::Maintenance {
                    tenant: "9".parse().unwrap(),
                    at: seq as i64 * 10,
                    expiry_limit: 500,
                }],
            }];
            let frame = encode_frame(&recs)?;
            let active = g.ensure_active()?;
            active.file.write_all(&frame)?;
            active.len += frame.len() as u64;
        }
        g.seal_active()?;
        let reopened = open_test(wal_dir, 0)?;
        let mut results = Vec::new();
        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let before = io_uring::metrics();
            let mut decoded = Vec::new();
            let bytes = reopened.replay(0, 0, 10, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            let after = io_uring::metrics();
            assert_eq!(decoded.len(), 10);
            if engine == IoEngine::Uring {
                let (r, s, e) = (
                    after.read_ops - before.read_ops,
                    after.submissions - before.submissions,
                    after.enters - before.enters,
                );
                assert!(r >= 10 && s >= e && s - e >= 9);
            }
            results.push((bytes, decoded));
        }
        if results.len() == 2 {
            assert_eq!(results[0], results[1]);
        }
        Ok(())
    }
}

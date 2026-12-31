//! Per-ShardGroup CRC32-framed segmented WAL files (`g{gid:02}-seg-{seq:08}.log`)
//! with O(1) segment `unlink()` reclamation after checkpoints advance.
use super::*;

const SEG_HEADER_MAGIC: [u8; 8] = *b"ZMWAL006";
const SEG_HEADER_LEN: u64 = 16;
const FRAME_MAGIC: u32 = 0x5A4D_5736; // "ZMW6"
const FRAME_HEADER_LEN: usize = 16;
const FLAG_LZ4: u8 = 1;
const MAX_SEGMENT_BYTES: u64 = 32 << 20;
const MAX_FRAME_PAYLOAD: usize = 512 << 20;
const REPLAY_BATCH_FRAMES: usize = 32;
const REPLAY_BATCH_BYTES: usize = 4 << 20;
pub(super) const MAX_BUNDLE: usize = 128;

#[derive(Serialize, Deserialize)]
pub(super) struct WalRecord {
    pub(super) slot: Shard,
    pub(super) first_index: u64,
    pub(super) last_index: u64,
    pub(super) commands: Vec<Command>,
}

#[derive(Serialize)]
pub(super) struct WalRecordRef<'a> {
    pub(super) slot: Shard,
    pub(super) first_index: u64,
    pub(super) last_index: u64,
    pub(super) commands: Vec<&'a Command>,
}

fn frame_crc32(len: u32, flags: u8, payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&FRAME_MAGIC.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.update(&[flags, 0, 0, 0]);
    h.update(payload);
    h.finalize()
}

pub(super) fn encode_frame<T: Serialize>(records: &[T]) -> Result<Vec<u8>> {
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

pub(super) fn decode_frame(frame: &[u8]) -> Result<Vec<WalRecord>> {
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
    ensure!(
        flags & !FLAG_LZ4 == 0 && frame[13..16] == [0; 3],
        "invalid WAL frame flags"
    );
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
pub(super) struct RecordLoc {
    pub(super) seg_seq: u64,
    pub(super) offset: u64,
    pub(super) frame_len: u32,
    pub(super) first_index: u64,
    pub(super) last_index: u64,
}

#[derive(Default)]
pub(super) struct SegmentMeta {
    pub(super) max_by_slot: BTreeMap<Shard, u64>,
    pub(super) sealed: bool,
}

pub(super) struct ActiveSegment {
    pub(super) seq: u64,
    pub(super) file: File,
    pub(super) len: u64,
    pub(super) needs_dir_sync: bool,
}

pub(super) struct SegGroup {
    pub(super) gid: usize,
    pub(super) dir: PathBuf,
    pub(super) next_seq: u64,
    pub(super) active: Option<ActiveSegment>,
    pub(super) segments: BTreeMap<u64, SegmentMeta>,
    pub(super) slot_ends: BTreeMap<Shard, u64>,
    /// Keyed by `(slot, last_index)` -> location of frame in `segments`.
    pub(super) slot_index: BTreeMap<Shard, BTreeMap<u64, RecordLoc>>,
    /// Slots with corrupt mid-segment WAL records detected during scan.
    pub(super) corrupt_slots: BTreeSet<Shard>,
    pub(super) pending_since: Option<Tick>,
    pub(super) pending_count: u64,
    pub(super) pending_bytes: u64,
}

pub(super) fn seg_filename(gid: usize, seq: u64) -> String {
    format!("g{gid:02}-seg-{seq:08}.log")
}

fn parse_seg_filename(name: &str) -> Option<(usize, u64)> {
    let rest = name.strip_prefix('g')?;
    let (g, rest) = rest.split_once("-seg-")?;
    let s = rest.strip_suffix(".log")?;
    Some((g.parse().ok()?, s.parse().ok()?))
}

impl SegGroup {
    pub(super) fn open(dir: PathBuf, gid: usize, end_hints: &BTreeMap<Shard, u64>) -> Result<Self> {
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
            let frame_len = FRAME_HEADER_LEN.saturating_add(len);
            if magic != FRAME_MAGIC
                || len > MAX_FRAME_PAYLOAD
                || pos
                    .checked_add(frame_len as u64)
                    .is_none_or(|end| end > file_len)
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

    pub(super) fn ensure_active(&mut self) -> Result<&mut ActiveSegment> {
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
        self.active.as_mut().context("missing active WAL segment")
    }

    pub(super) fn seal_active(&mut self) -> Result<()> {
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

    pub(super) fn rotate_if_contains(&mut self, slot: Shard) -> Result<()> {
        if let Some(active) = &self.active
            && self
                .segments
                .get(&active.seq)
                .is_some_and(|m| m.max_by_slot.contains_key(&slot))
        {
            self.seal_active()?;
        }
        Ok(())
    }

    pub(super) fn has_prefix(&self, slot: Shard, through: u64) -> bool {
        if through == 0 {
            return false;
        }
        self.slot_index
            .get(&slot)
            .is_some_and(|idx| idx.range(..=through).next().is_some())
    }

    pub(super) fn reclaim_covered(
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

    pub(super) fn clear_all(&mut self) -> Result<()> {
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

    pub(super) fn replay(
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
        let mut slab = Vec::new();
        let mut iter = idx.range((from + 1)..=to).peekable();
        let mut batch: Vec<(u64, RecordLoc)> = Vec::with_capacity(REPLAY_BATCH_FRAMES);

        while let Some(&(_, &first_loc)) = iter.peek() {
            batch.clear();
            let seg_seq = first_loc.seg_seq;
            let mut batch_bytes = 0usize;
            let mut expected = current;

            while let Some(&(&last, &loc)) = iter.peek() {
                if !batch.is_empty() && loc.seg_seq != seg_seq {
                    break;
                }
                let flen = loc.frame_len as usize;
                if !batch.is_empty()
                    && (batch.len() >= REPLAY_BATCH_FRAMES
                        || batch_bytes.saturating_add(flen) > REPLAY_BATCH_BYTES)
                {
                    break;
                }
                ensure!(
                    expected.checked_add(1) == Some(loc.first_index)
                        && last == loc.last_index
                        && last > expected
                        && last - expected <= MAX_BUNDLE as u64,
                    "WAL sequence gap"
                );
                iter.next();
                expected = last;
                batch_bytes = batch_bytes
                    .checked_add(flen)
                    .context("WAL replay batch size overflow")?;
                batch.push((last, loc));
            }

            if open_seg.as_ref().is_none_or(|(s, _)| *s != seg_seq) {
                let f = File::open(self.dir.join(seg_filename(self.gid, seg_seq)))?;
                open_seg = Some((seg_seq, f));
            }
            let (_, file) = open_seg
                .as_ref()
                .context("missing WAL segment file handle")?;

            slab.resize(batch_bytes, 0);
            {
                let mut spans = Vec::with_capacity(batch.len());
                let mut rest = slab.as_mut_slice();
                for &(_, loc) in &batch {
                    let (chunk, tail) = rest.split_at_mut(loc.frame_len as usize);
                    spans.push(zm_core::io_uring::ReadSpan {
                        offset: loc.offset,
                        buf: chunk,
                    });
                    rest = tail;
                }
                zm_core::io_uring::read_batch(file, &mut spans)?;
            }

            let mut cursor = 0usize;
            for &(last, loc) in &batch {
                let flen = loc.frame_len as usize;
                let frame = &slab[cursor..cursor + flen];
                cursor += flen;
                let records = decode_frame(frame)?;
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
        }
        ensure!(current == to, "incomplete WAL tail");
        Ok(bytes)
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

        // Short header, bad magic, bad CRC, unknown flag, non-zero reserved byte, length mismatch.
        assert!(decode_frame(&valid[..8]).is_err());
        let mut bad_magic = valid.clone();
        bad_magic[0] ^= 1;
        assert!(decode_frame(&bad_magic).is_err());
        let mut bad_crc = valid.clone();
        bad_crc[8] ^= 1;
        assert!(decode_frame(&bad_crc).is_err());
        let mut bad_flag = valid.clone();
        bad_flag[12] = 0x02;
        assert!(decode_frame(&bad_flag).is_err());
        let mut bad_reserved = valid.clone();
        bad_reserved[13] = 1;
        assert!(decode_frame(&bad_reserved).is_err());
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(decode_frame(&trailing).is_err());

        // Corrupt LZ4 payload with matching CRC must still be rejected cleanly.
        let bad_payload = vec![0xFFu8; 8];
        let mut lz4_frame = Vec::new();
        lz4_frame.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
        lz4_frame.extend_from_slice(&(bad_payload.len() as u32).to_le_bytes());
        let crc = frame_crc32(bad_payload.len() as u32, FLAG_LZ4, &bad_payload);
        lz4_frame.extend_from_slice(&crc.to_le_bytes());
        lz4_frame.extend_from_slice(&[FLAG_LZ4, 0, 0, 0]);
        lz4_frame.extend_from_slice(&bad_payload);
        assert!(decode_frame(&lz4_frame).is_err());

        // Corrupt sealed (non-last) segment must fail SegGroup::open instead of silently skipping.
        let dir = tempfile::tempdir()?;
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir)?;
        let mut g = SegGroup::open(wal_dir.clone(), 0, &BTreeMap::new())?;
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
        // Corrupt a byte inside sealed segment 1 (not last!).
        let seg1 = wal_dir.join(seg_filename(0, 1));
        let mut raw = fs::read(&seg1)?;
        *raw.last_mut().unwrap() ^= 0xAA;
        fs::write(&seg1, raw)?;
        assert!(SegGroup::open(wal_dir.clone(), 0, &BTreeMap::new()).is_err());

        // Checkpoint ahead of WAL (`from > to`) must error on replay.
        assert!(g.replay(0, 5, 2, |_| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn replay_batches_multiple_frames_with_io_uring_and_matches_posix() -> Result<()> {
        let _lock = crate::cluster::io_test::lock();
        let dir = tempfile::tempdir()?;
        let wal_dir = dir.path().join("wal");
        fs::create_dir_all(&wal_dir)?;

        // Write 10 separate frames into a single segment so replay issues a multi-span read_batch.
        let mut g = SegGroup::open(wal_dir.clone(), 0, &BTreeMap::new())?;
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

        let reopened = SegGroup::open(wal_dir, 0, &BTreeMap::new())?;
        let mut results = Vec::new();
        for &engine in crate::cluster::io_test::engines() {
            let _guard =
                crate::cluster::io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let before = zm_core::io_uring::metrics();
            let mut decoded = Vec::new();
            let bytes = reopened.replay(0, 0, 10, |cmd| {
                decoded.push(wire::encode(&cmd)?);
                Ok(())
            })?;
            let after = zm_core::io_uring::metrics();
            assert_eq!(decoded.len(), 10);
            if engine == zm_core::io_uring::IoEngine::Uring {
                let read_ops = after.read_ops - before.read_ops;
                let submissions = after.submissions - before.submissions;
                let enters = after.enters - before.enters;
                assert!(read_ops >= 10, "expected >= 10 read_ops, got {read_ops}");
                assert!(
                    submissions >= enters && submissions - enters >= 9,
                    "expected 10 frames in 1 read_batch enter (submissions={submissions}, enters={enters})"
                );
            }
            results.push((bytes, decoded));
        }
        if results.len() == 2 {
            assert_eq!(results[0], results[1]);
        }
        Ok(())
    }
}

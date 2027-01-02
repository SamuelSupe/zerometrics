//! Persistent segmented disk spool queue (`ZMSPOOL1`) with `io_uring`, `O_NOFOLLOW`,
//! CRC32 framing, crash-safe tail recovery, strict disk-quota eviction, and ack/nack semantics.

use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt as _;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::Notify;

/// 4-byte frame magic (`"ZMS1"`).
pub const FRAME_MAGIC: [u8; 4] = *b"ZMS1";
/// 4-byte cursor checkpoint magic (`"ZMC1"`).
const CURSOR_MAGIC: [u8; 4] = *b"ZMC1";
/// Fixed frame header size: `[magic: 4][len: 4 LE][crc32: 4 LE]`.
pub const FRAME_HEADER_LEN: usize = 12;
/// Maximum allowed single frame payload (32 MiB) validated BEFORE allocation.
pub const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
/// Default segment rotation size (64 MiB).
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const CURSOR_FILE_NAME: &str = "cursor.meta";
const LOCK_FILE_NAME: &str = ".spool.lock";

/// Configuration options for [`DiskSpool::open_with_options`].
#[derive(Debug, Clone, Copy)]
pub struct DiskSpoolOptions {
    pub max_disk_usage: u64,
    pub max_segment_bytes: u64,
    pub drop_on_full: bool,
    pub sync_on_push: bool,
}

impl Default for DiskSpoolOptions {
    fn default() -> Self {
        Self {
            max_disk_usage: 1024 * 1024 * 1024,
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            drop_on_full: true,
            sync_on_push: false,
        }
    }
}

/// Outcome returned from [`DiskSpool::push`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    Stored,
    DroppedOverQuota,
}

/// Live statistics snapshot of a [`DiskSpool`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpoolStats {
    pub disk_bytes: u64,
    pub segment_count: usize,
    pub pending_frames: u64,
    pub in_flight_frames: u64,
    pub dropped_bytes: u64,
    pub dropped_frames: u64,
    pub total_pushed_frames: u64,
    pub total_acked_frames: u64,
    pub corrupt_frames_skipped: u64,
}

#[derive(Debug)]
struct SegmentEntry {
    id: u64,
    path: PathBuf,
    file: File,
    size: u64,
    total_frames: u64,
    acked_frames: u64,
    sealed: bool,
}

#[derive(Debug)]
struct InFlightEntry {
    seg_id: u64,
    end_offset: u64,
    acked: bool,
    retrying: bool,
}

#[derive(Debug)]
struct RetryEntry {
    seq: u64,
    payload: Vec<u8>,
}

const READ_AHEAD_BYTES: usize = 256 * 1024;

#[derive(Default)]
struct ReadAheadBuf {
    seg_id: u64,
    start_offset: u64,
    valid_len: usize,
    buf: Vec<u8>,
}

impl ReadAheadBuf {
    #[inline]
    fn invalidate_segment(&mut self, seg_id: u64) {
        if self.seg_id == seg_id {
            self.valid_len = 0;
        }
    }

    #[inline]
    fn release_when_idle(&mut self) {
        self.valid_len = 0;
        if self.buf.capacity() > 0 {
            self.buf = Vec::new();
        }
    }
}

struct SpoolInner {
    dir: PathBuf,
    _lock_file: File,
    opts: DiskSpoolOptions,
    segments: BTreeMap<u64, SegmentEntry>,
    active_seg_id: u64,
    read_seg_id: u64,
    read_offset: u64,
    acked_seg_id: u64,
    acked_offset: u64,
    next_seq: u64,
    in_flight: BTreeMap<u64, InFlightEntry>,
    retry_queue: VecDeque<RetryEntry>,
    read_ahead: ReadAheadBuf,
    disk_bytes: u64,
    pending_frames: u64,
    dropped_bytes: u64,
    dropped_frames: u64,
    total_pushed_frames: u64,
    total_acked_frames: u64,
    corrupt_frames_skipped: u64,
    acks_since_cursor_sync: u64,
    closed: bool,
}

/// Thread-safe, async-friendly persistent segmented disk spool (`ZMSPOOL1`).
#[derive(Clone)]
pub struct DiskSpool {
    inner: Arc<Mutex<SpoolInner>>,
    notify: Arc<Notify>,
    pending_frames_atomic: Arc<AtomicU64>,
    ready_to_pop: Arc<AtomicBool>,
}

/// A popped spool item holding an explicit ack/nack lease.
///
/// Dropping a [`SpoolItem`] without calling [`SpoolItem::ack`] automatically nacks it back
/// into the spool so a failed or cancelled HTTP delivery can never lose data.
pub struct SpoolItem {
    spool: DiskSpool,
    seq: u64,
    payload: Vec<u8>,
    settled: bool,
}

impl SpoolItem {
    #[inline]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Permanently acknowledge successful delivery of this frame.
    pub fn ack(mut self) {
        self.settled = true;
        self.spool.ack_seq(self.seq);
    }

    /// Return this frame to the spool for immediate retry without data loss.
    pub fn nack(mut self) {
        self.settled = true;
        let payload = std::mem::take(&mut self.payload);
        self.spool.nack_seq(self.seq, payload);
    }
}

impl Drop for SpoolItem {
    fn drop(&mut self) {
        if !self.settled {
            let payload = std::mem::take(&mut self.payload);
            self.spool.nack_seq(self.seq, payload);
        }
    }
}

impl DiskSpool {
    /// Open or create a persistent `ZMSPOOL1` spool at `dir` with the given `max_disk_usage` cap.
    pub fn open(dir: impl AsRef<Path>, max_disk_usage: u64) -> Result<Self> {
        Self::open_with_options(
            dir,
            DiskSpoolOptions {
                max_disk_usage,
                ..Default::default()
            },
        )
    }

    /// Open or create a persistent `ZMSPOOL1` spool with custom options.
    pub fn open_with_options(dir: impl AsRef<Path>, mut opts: DiskSpoolOptions) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        if opts.max_segment_bytes == 0 {
            opts.max_segment_bytes = DEFAULT_MAX_SEGMENT_BYTES;
        }
        ensure_spool_dir(&dir)?;

        let lock_path = dir.join(LOCK_FILE_NAME);
        let lock_file = open_nofollow(&lock_path, true, true, false, false)
            .with_context(|| format!("failed to open spool lock {}", lock_path.display()))?;
        lock_file.try_lock_exclusive().with_context(|| {
            format!(
                "spool directory {} is locked by another instance",
                dir.display()
            )
        })?;

        // Clean leftover temp files and discover existing segment files.
        let mut seg_files: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&dir)
            .with_context(|| format!("failed to read spool dir {}", dir.display()))?
        {
            let entry = entry?;
            let fname = entry.file_name();
            let name = fname.to_string_lossy();
            let path = entry.path();
            if name.ends_with(".tmp") {
                let _ = fs::remove_file(&path);
                continue;
            }
            if let Some(id) = parse_segment_id(&name) {
                seg_files.push((id, path));
            }
        }
        seg_files.sort_by_key(|(id, _)| *id);

        let saved_cursor = read_cursor_meta(&dir);

        let mut segments: BTreeMap<u64, SegmentEntry> = BTreeMap::new();
        let mut total_disk_bytes = 0u64;
        let mut corrupt_skipped = 0u64;

        let last_existing_id = seg_files.last().map(|(id, _)| *id);

        for (id, path) in seg_files {
            let is_last = Some(id) == last_existing_id;
            let file = open_nofollow(&path, true, true, false, is_last)
                .with_context(|| format!("failed to open spool segment {}", path.display()))?;
            let (valid_bytes, valid_frames, corrupt) = scan_and_repair_segment(&file, id, &path)?;
            corrupt_skipped = corrupt_skipped.saturating_add(corrupt);
            if valid_bytes == 0 && !is_last {
                drop(file);
                let _ = fs::remove_file(&path);
                continue;
            }
            total_disk_bytes = total_disk_bytes.saturating_add(valid_bytes);
            segments.insert(
                id,
                SegmentEntry {
                    id,
                    path,
                    file,
                    size: valid_bytes,
                    total_frames: valid_frames,
                    acked_frames: 0,
                    sealed: !is_last,
                },
            );
        }

        // Ensure at least one active segment exists.
        let active_seg_id = if let Some(&last_id) = segments.keys().next_back() {
            last_id
        } else {
            let seg = create_segment_atomic(&dir, 1)?;
            segments.insert(1, seg);
            1
        };

        // Resolve initial read cursor safely against recovered segments.
        let (mut read_seg_id, mut read_offset) = match saved_cursor {
            Some((c_seg, c_off)) => {
                if let Some(seg) = segments.get(&c_seg) {
                    if c_off <= seg.size {
                        (c_seg, c_off)
                    } else {
                        (c_seg, seg.size)
                    }
                } else if let Some(&first_id) = segments.keys().next() {
                    if c_seg > active_seg_id {
                        let end = segments.get(&active_seg_id).map_or(0, |s| s.size);
                        (active_seg_id, end)
                    } else {
                        (first_id, 0)
                    }
                } else {
                    (active_seg_id, 0)
                }
            }
            None => {
                let first_id = *segments.keys().next().unwrap_or(&active_seg_id);
                (first_id, 0)
            }
        };

        // Delete any sealed segments strictly before `read_seg_id`.
        let obsolete_ids: Vec<u64> = segments
            .keys()
            .copied()
            .filter(|&id| id < read_seg_id)
            .collect();
        for id in obsolete_ids {
            if let Some(seg) = segments.remove(&id) {
                total_disk_bytes = total_disk_bytes.saturating_sub(seg.size);
                drop(seg.file);
                let _ = fs::remove_file(&seg.path);
            }
        }

        // Count pending frames at or after (read_seg_id, read_offset).
        let mut pending_frames = 0u64;
        for seg in segments.values_mut() {
            if seg.id < read_seg_id {
                continue;
            }
            let start_off = if seg.id == read_seg_id {
                read_offset
            } else {
                0
            };
            let frames_from_off = count_frames_from(&seg.file, seg.size, start_off)?;
            seg.acked_frames = seg.total_frames.saturating_sub(frames_from_off);
            pending_frames = pending_frames.saturating_add(frames_from_off);
        }

        // Advance cursor past an exhausted sealed segment if needed.
        if let Some(seg) = segments.get(&read_seg_id)
            && seg.sealed
            && read_offset >= seg.size
            && let Some(&next_id) = segments.range((read_seg_id + 1)..).next().map(|(k, _)| k)
        {
            if let Some(old) = segments.remove(&read_seg_id) {
                total_disk_bytes = total_disk_bytes.saturating_sub(old.size);
                drop(old.file);
                let _ = fs::remove_file(&old.path);
            }
            read_seg_id = next_id;
            read_offset = 0;
        }

        let mut inner = SpoolInner {
            dir,
            _lock_file: lock_file,
            opts,
            segments,
            active_seg_id,
            read_seg_id,
            read_offset,
            acked_seg_id: read_seg_id,
            acked_offset: read_offset,
            next_seq: 1,
            in_flight: BTreeMap::new(),
            retry_queue: VecDeque::new(),
            read_ahead: ReadAheadBuf::default(),
            disk_bytes: total_disk_bytes,
            pending_frames,
            dropped_bytes: 0,
            dropped_frames: 0,
            total_pushed_frames: 0,
            total_acked_frames: 0,
            corrupt_frames_skipped: corrupt_skipped,
            acks_since_cursor_sync: 0,
            closed: false,
        };

        // Enforce quota immediately if opened with a smaller max_disk_usage than existing spool.
        if inner.opts.max_disk_usage > 0 {
            let _ = inner.enforce_quota_for(0)?;
        }

        let initial_pending = inner.pending_frames;
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            notify: Arc::new(Notify::new()),
            pending_frames_atomic: Arc::new(AtomicU64::new(initial_pending)),
            ready_to_pop: Arc::new(AtomicBool::new(initial_pending > 0)),
        })
    }

    /// Lock-free check whether any unacknowledged frames currently reside in the disk spool.
    #[inline]
    pub fn has_pending(&self) -> bool {
        self.pending_frames_atomic.load(Ordering::Acquire) > 0
    }

    /// Lock-free hint whether the spool currently has at least one poppable frame ready.
    #[inline]
    pub fn has_ready_item(&self) -> bool {
        self.ready_to_pop.load(Ordering::Acquire)
    }

    /// Append a binary payload frame into the spool.
    pub fn push(&self, payload: &[u8]) -> Result<PushOutcome> {
        ensure!(
            payload.len() <= MAX_FRAME_BYTES,
            "spool payload ({} bytes) exceeds MAX_FRAME_BYTES ({MAX_FRAME_BYTES})",
            payload.len()
        );
        let frame_bytes = (FRAME_HEADER_LEN + payload.len()) as u64;

        let outcome = {
            let mut st = self.inner.lock();
            if st.closed {
                bail!("spool is closed");
            }
            if st.opts.max_disk_usage > 0 && !st.enforce_quota_for(frame_bytes)? {
                self.pending_frames_atomic
                    .store(st.pending_frames, Ordering::Release);
                return Ok(PushOutcome::DroppedOverQuota);
            }

            // Rotate active segment if adding this frame would exceed max_segment_bytes.
            let need_rotate = st.segments.get(&st.active_seg_id).is_some_and(|seg| {
                seg.size > 0 && seg.size.saturating_add(frame_bytes) > st.opts.max_segment_bytes
            });
            if need_rotate {
                st.rotate_active_segment()?;
            }

            let crc = crc32fast::hash(payload);
            let mut header = [0u8; FRAME_HEADER_LEN];
            header[0..4].copy_from_slice(&FRAME_MAGIC);
            header[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            header[8..12].copy_from_slice(&crc.to_le_bytes());

            let active_id = st.active_seg_id;
            let sync = st.opts.sync_on_push;
            let seg = st
                .segments
                .get_mut(&active_id)
                .context("active spool segment missing")?;
            zm_core::io_uring::writev_all_and_sync(&seg.file, &header, payload, sync)
                .with_context(|| format!("failed writing frame to {}", seg.path.display()))?;
            seg.size = seg.size.saturating_add(frame_bytes);
            seg.total_frames = seg.total_frames.saturating_add(1);
            st.disk_bytes = st.disk_bytes.saturating_add(frame_bytes);
            st.pending_frames = st.pending_frames.saturating_add(1);
            st.total_pushed_frames = st.total_pushed_frames.saturating_add(1);
            self.pending_frames_atomic
                .store(st.pending_frames, Ordering::Release);
            self.ready_to_pop.store(true, Ordering::Release);
            PushOutcome::Stored
        };

        self.notify.notify_one();
        Ok(outcome)
    }

    /// Pop the next available item (prioritizing nacked retry items, then FIFO on disk).
    pub fn pop(&self) -> Result<Option<SpoolItem>> {
        // Lock-free fast path: in steady-state (empty spool), skip mutex acquisition entirely.
        if !self.ready_to_pop.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut st = self.inner.lock();
        if let Some(retry) = st.retry_queue.pop_front() {
            if let Some(inflight) = st.in_flight.get_mut(&retry.seq) {
                inflight.retrying = false;
            }
            return Ok(Some(SpoolItem {
                spool: self.clone(),
                seq: retry.seq,
                payload: retry.payload,
                settled: false,
            }));
        }

        loop {
            let seg_id = st.read_seg_id;
            let offset = st.read_offset;
            let Some(seg) = st.segments.get(&seg_id) else {
                // Jump to earliest available segment if any.
                if let Some(&first_id) = st.segments.keys().next() {
                    st.read_seg_id = first_id;
                    st.read_offset = 0;
                    continue;
                }
                self.ready_to_pop.store(false, Ordering::Release);
                return Ok(None);
            };
            let seg_size = seg.size;
            let seg_sealed = seg.sealed;

            if offset >= seg_size {
                if seg_sealed
                    && let Some(&next_id) = st.segments.range((seg_id + 1)..).next().map(|(k, _)| k)
                {
                    st.read_seg_id = next_id;
                    st.read_offset = 0;
                    continue;
                }
                self.ready_to_pop.store(false, Ordering::Release);
                return Ok(None);
            }

            let remaining = seg_size - offset;
            if remaining < FRAME_HEADER_LEN as u64 {
                st.corrupt_frames_skipped = st.corrupt_frames_skipped.saturating_add(1);
                st.read_offset = seg_size;
                continue;
            }

            let mut header = [0u8; FRAME_HEADER_LEN];
            st.read_exact_cached(seg_id, offset, seg_size, &mut header)?;

            if header[0..4] != FRAME_MAGIC {
                st.corrupt_frames_skipped = st.corrupt_frames_skipped.saturating_add(1);
                st.read_offset = seg_size;
                continue;
            }
            let payload_len =
                u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
            let expected_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
            let frame_len = (FRAME_HEADER_LEN + payload_len) as u64;

            if payload_len > MAX_FRAME_BYTES || frame_len > remaining {
                st.corrupt_frames_skipped = st.corrupt_frames_skipped.saturating_add(1);
                st.read_offset = seg_size;
                continue;
            }

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 {
                st.read_exact_cached(
                    seg_id,
                    offset + FRAME_HEADER_LEN as u64,
                    seg_size,
                    &mut payload,
                )?;
            }
            let actual_crc = crc32fast::hash(&payload);
            if actual_crc != expected_crc {
                st.corrupt_frames_skipped = st.corrupt_frames_skipped.saturating_add(1);
                st.read_offset = seg_size;
                continue;
            }

            let next_offset = offset + frame_len;
            st.read_offset = next_offset;

            let seq = st.next_seq;
            st.next_seq = st.next_seq.saturating_add(1);
            st.in_flight.insert(
                seq,
                InFlightEntry {
                    seg_id,
                    end_offset: next_offset,
                    acked: false,
                    retrying: false,
                },
            );

            return Ok(Some(SpoolItem {
                spool: self.clone(),
                seq,
                payload,
                settled: false,
            }));
        }
    }

    /// Asynchronously wait for the next spool item, returning `None` only when closed & drained.
    pub async fn pop_wait(&self) -> Result<Option<SpoolItem>> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(item) = self.pop()? {
                return Ok(Some(item));
            }
            if self.inner.lock().closed {
                return Ok(None);
            }
            notified.await;
        }
    }

    /// Mark the spool closed, persisting cursor state and waking all waiting consumers.
    pub fn close(&self) {
        {
            let mut st = self.inner.lock();
            st.closed = true;
            st.read_ahead.release_when_idle();
            let _ = write_cursor_meta_atomic(&st.dir, st.acked_seg_id, st.acked_offset);
        }
        self.notify.notify_waiters();
    }

    /// Flush active segment and cursor metadata to disk.
    pub fn sync(&self) -> Result<()> {
        let st = self.inner.lock();
        if let Some(seg) = st.segments.get(&st.active_seg_id) {
            zm_core::io_uring::fsync_batch(&[&seg.file])?;
        }
        write_cursor_meta_atomic(&st.dir, st.acked_seg_id, st.acked_offset)?;
        Ok(())
    }

    pub fn stats(&self) -> SpoolStats {
        let st = self.inner.lock();
        SpoolStats {
            disk_bytes: st.disk_bytes,
            segment_count: st.segments.len(),
            pending_frames: st.pending_frames,
            in_flight_frames: st.in_flight.values().filter(|e| !e.acked).count() as u64,
            dropped_bytes: st.dropped_bytes,
            dropped_frames: st.dropped_frames,
            total_pushed_frames: st.total_pushed_frames,
            total_acked_frames: st.total_acked_frames,
            corrupt_frames_skipped: st.corrupt_frames_skipped,
        }
    }

    fn ack_seq(&self, seq: u64) {
        let mut st = self.inner.lock();
        let seg_id = match st.in_flight.get_mut(&seq) {
            Some(entry) if !entry.acked => {
                entry.acked = true;
                entry.seg_id
            }
            _ => return,
        };
        st.pending_frames = st.pending_frames.saturating_sub(1);
        self.pending_frames_atomic
            .store(st.pending_frames, Ordering::Release);
        st.total_acked_frames = st.total_acked_frames.saturating_add(1);
        if let Some(seg) = st.segments.get_mut(&seg_id) {
            seg.acked_frames = seg.acked_frames.saturating_add(1);
        }

        let mut advanced_segment = false;
        while let Some((&head_seq, head)) = st.in_flight.iter().next() {
            if !head.acked {
                break;
            }
            let h_seg = head.seg_id;
            let h_off = head.end_offset;
            st.in_flight.remove(&head_seq);
            if h_seg > st.acked_seg_id || (h_seg == st.acked_seg_id && h_off > st.acked_offset) {
                if h_seg > st.acked_seg_id {
                    advanced_segment = true;
                }
                st.acked_seg_id = h_seg;
                st.acked_offset = h_off;
            }
        }

        // Reclaim sealed segments that are completely acked.
        let reclaim: Vec<u64> = st
            .segments
            .values()
            .filter(|seg| {
                seg.sealed
                    && (seg.id < st.acked_seg_id
                        || (seg.id == st.acked_seg_id && st.acked_offset >= seg.size))
            })
            .map(|seg| seg.id)
            .collect();

        for id in reclaim {
            if let Some(seg) = st.segments.remove(&id) {
                st.read_ahead.invalidate_segment(id);
                st.disk_bytes = st.disk_bytes.saturating_sub(seg.size);
                drop(seg.file);
                let _ = fs::remove_file(&seg.path);
                advanced_segment = true;
            }
        }

        // If the sole active segment is completely drained and acked and >= 1 MiB, rotate & reclaim!
        let active_id = st.active_seg_id;
        let can_reclaim_active = st.in_flight.is_empty()
            && st.retry_queue.is_empty()
            && st.read_seg_id == active_id
            && st.segments.get(&active_id).is_some_and(|s| {
                s.size >= 1024 * 1024 && st.read_offset >= s.size && st.acked_offset >= s.size
            });
        if can_reclaim_active && st.rotate_active_segment().is_ok() {
            if let Some(old) = st.segments.remove(&active_id) {
                st.read_ahead.invalidate_segment(active_id);
                st.disk_bytes = st.disk_bytes.saturating_sub(old.size);
                drop(old.file);
                let _ = fs::remove_file(&old.path);
            }
            st.read_seg_id = st.active_seg_id;
            st.read_offset = 0;
            st.acked_seg_id = st.active_seg_id;
            st.acked_offset = 0;
            advanced_segment = true;
        }

        if st.pending_frames == 0 {
            st.read_ahead.release_when_idle();
        }

        st.acks_since_cursor_sync = st.acks_since_cursor_sync.saturating_add(1);
        if advanced_segment || st.acks_since_cursor_sync >= 64 || st.pending_frames == 0 {
            st.acks_since_cursor_sync = 0;
            let _ = write_cursor_meta_atomic(&st.dir, st.acked_seg_id, st.acked_offset);
        }
    }

    fn nack_seq(&self, seq: u64, payload: Vec<u8>) {
        {
            let mut st = self.inner.lock();
            // Only re-queue if the item wasn't already evicted by disk-quota enforcement.
            let Some(entry) = st.in_flight.get_mut(&seq) else {
                return;
            };
            if entry.acked || entry.retrying {
                return;
            }
            entry.retrying = true;
            st.retry_queue.push_back(RetryEntry { seq, payload });
            self.ready_to_pop.store(true, Ordering::Release);
        }
        self.notify.notify_one();
    }
}

impl SpoolInner {
    fn read_exact_cached(
        &mut self,
        seg_id: u64,
        offset: u64,
        seg_size: u64,
        dst: &mut [u8],
    ) -> io::Result<()> {
        if dst.is_empty() {
            return Ok(());
        }
        let need = dst.len();
        if need >= READ_AHEAD_BYTES {
            let seg = self
                .segments
                .get(&seg_id)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "spool segment missing"))?;
            return read_exact_at_uring(&seg.file, offset, dst);
        }

        if self.read_ahead.valid_len > 0 && self.read_ahead.seg_id == seg_id {
            let end = self
                .read_ahead
                .start_offset
                .saturating_add(self.read_ahead.valid_len as u64);
            if offset >= self.read_ahead.start_offset && offset.saturating_add(need as u64) <= end {
                let rel = (offset - self.read_ahead.start_offset) as usize;
                dst.copy_from_slice(&self.read_ahead.buf[rel..rel + need]);
                return Ok(());
            }
        }

        let avail = (seg_size.saturating_sub(offset) as usize).min(READ_AHEAD_BYTES);
        if avail < need {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated spool read",
            ));
        }
        if self.read_ahead.buf.len() < READ_AHEAD_BYTES {
            self.read_ahead.buf.resize(READ_AHEAD_BYTES, 0);
        }
        let seg = self
            .segments
            .get(&seg_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "spool segment missing"))?;
        read_exact_at_uring(&seg.file, offset, &mut self.read_ahead.buf[..avail])?;
        self.read_ahead.seg_id = seg_id;
        self.read_ahead.start_offset = offset;
        self.read_ahead.valid_len = avail;
        dst.copy_from_slice(&self.read_ahead.buf[..need]);
        Ok(())
    }

    fn rotate_active_segment(&mut self) -> Result<()> {
        let old_id = self.active_seg_id;
        if let Some(old) = self.segments.get_mut(&old_id) {
            zm_core::io_uring::fsync_batch(&[&old.file])
                .with_context(|| format!("failed to fsync spool segment {}", old.path.display()))?;
            old.sealed = true;
        }
        let new_id = old_id.saturating_add(1);
        let new_seg = create_segment_atomic(&self.dir, new_id)?;
        self.segments.insert(new_id, new_seg);
        self.active_seg_id = new_id;
        fsync_dir(&self.dir)?;
        Ok(())
    }

    /// Ensure `disk_bytes + incoming_bytes <= opts.max_disk_usage` by reclaiming/evicting oldest segments.
    /// Returns `true` if space is available, `false` if incoming frame must be dropped.
    fn enforce_quota_for(&mut self, incoming_bytes: u64) -> Result<bool> {
        let limit = self.opts.max_disk_usage;
        if limit == 0 {
            return Ok(true);
        }
        if incoming_bytes > limit {
            self.dropped_bytes = self.dropped_bytes.saturating_add(incoming_bytes);
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return Ok(false);
        }

        // First reclaim fully-acked active segment if it has no pending data.
        if self.disk_bytes.saturating_add(incoming_bytes) > limit
            && self.in_flight.is_empty()
            && self.retry_queue.is_empty()
            && self.read_seg_id == self.active_seg_id
            && self
                .segments
                .get(&self.active_seg_id)
                .is_some_and(|s| s.size > 0 && self.read_offset >= s.size)
        {
            let old_id = self.active_seg_id;
            self.rotate_active_segment()?;
            if let Some(old) = self.segments.remove(&old_id) {
                self.read_ahead.invalidate_segment(old_id);
                self.disk_bytes = self.disk_bytes.saturating_sub(old.size);
                drop(old.file);
                let _ = fs::remove_file(&old.path);
            }
            self.read_seg_id = self.active_seg_id;
            self.read_offset = 0;
            self.acked_seg_id = self.active_seg_id;
            self.acked_offset = 0;
            let _ = write_cursor_meta_atomic(&self.dir, self.acked_seg_id, self.acked_offset);
        }

        while self.disk_bytes.saturating_add(incoming_bytes) > limit {
            if !self.opts.drop_on_full {
                self.dropped_bytes = self.dropped_bytes.saturating_add(incoming_bytes);
                self.dropped_frames = self.dropped_frames.saturating_add(1);
                return Ok(false);
            }

            let Some(&oldest_id) = self.segments.keys().next() else {
                break;
            };
            if oldest_id == self.active_seg_id {
                // Only one segment left and it still exceeds budget with incoming frame:
                // rotate it into a sealed segment so we can evict the older frames cleanly.
                if self.segments.get(&oldest_id).is_none_or(|s| s.size == 0) {
                    break;
                }
                self.rotate_active_segment()?;
            }
            self.evict_segment(oldest_id)?;
        }

        if self.disk_bytes.saturating_add(incoming_bytes) > limit {
            self.dropped_bytes = self.dropped_bytes.saturating_add(incoming_bytes);
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return Ok(false);
        }
        Ok(true)
    }

    fn evict_segment(&mut self, seg_id: u64) -> Result<()> {
        let Some(seg) = self.segments.remove(&seg_id) else {
            return Ok(());
        };
        self.read_ahead.invalidate_segment(seg_id);
        let unacked_frames = seg.total_frames.saturating_sub(seg.acked_frames);
        self.disk_bytes = self.disk_bytes.saturating_sub(seg.size);
        self.pending_frames = self.pending_frames.saturating_sub(unacked_frames);
        if unacked_frames > 0 {
            self.dropped_frames = self.dropped_frames.saturating_add(unacked_frames);
            self.dropped_bytes = self.dropped_bytes.saturating_add(seg.size);
        }

        // Drop any in-flight or retry entries belonging to the evicted segment.
        let evicted_seqs: Vec<u64> = self
            .in_flight
            .iter()
            .filter_map(|(&seq, e)| (e.seg_id == seg_id).then_some(seq))
            .collect();
        for seq in &evicted_seqs {
            self.in_flight.remove(seq);
        }
        if !evicted_seqs.is_empty() {
            self.retry_queue.retain(|r| !evicted_seqs.contains(&r.seq));
        }

        drop(seg.file);
        let _ = fs::remove_file(&seg.path);

        if let Some(&next_id) = self.segments.keys().next() {
            if self.read_seg_id <= seg_id {
                self.read_seg_id = next_id;
                self.read_offset = 0;
            }
            if self.acked_seg_id <= seg_id {
                self.acked_seg_id = next_id;
                self.acked_offset = 0;
            }
        }
        let _ = write_cursor_meta_atomic(&self.dir, self.acked_seg_id, self.acked_offset);
        Ok(())
    }
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("seg-{id:020}.spool"))
}

fn parse_segment_id(name: &str) -> Option<u64> {
    let body = name.strip_prefix("seg-")?.strip_suffix(".spool")?;
    if body.len() != 20 || !body.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    body.parse::<u64>().ok()
}

fn ensure_spool_dir(dir: &Path) -> Result<()> {
    if let Ok(meta) = fs::symlink_metadata(dir) {
        ensure!(
            !meta.file_type().is_symlink(),
            "spool_dir {} must not be a symlink",
            dir.display()
        );
        ensure!(
            meta.is_dir(),
            "spool_dir {} exists but is not a directory",
            dir.display()
        );
        return Ok(());
    }
    fs::create_dir_all(dir)
        .with_context(|| format!("failed to create spool_dir {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn open_nofollow(
    path: &Path,
    read: bool,
    write: bool,
    create_new: bool,
    append: bool,
) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(read);
    if append {
        opts.append(true);
    } else {
        opts.write(write);
    }
    if create_new {
        opts.create_new(true);
    } else if write || append {
        opts.create(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
        opts.mode(0o600);
    }
    opts.open(path)
}

fn create_segment_atomic(dir: &Path, id: u64) -> Result<SegmentEntry> {
    let tmp_path = dir.join(format!(".seg-{id:020}.spool.tmp"));
    let final_path = segment_path(dir, id);
    let _ = fs::remove_file(&tmp_path);
    {
        let f = open_nofollow(&tmp_path, true, true, true, false).with_context(|| {
            format!("failed to create temp spool segment {}", tmp_path.display())
        })?;
        f.sync_all()?;
    }
    fs::rename(&tmp_path, &final_path).with_context(|| {
        format!(
            "failed to rename spool segment {} -> {}",
            tmp_path.display(),
            final_path.display()
        )
    })?;
    fsync_dir(dir)?;
    let file = open_nofollow(&final_path, true, true, false, true)
        .with_context(|| format!("failed to reopen spool segment {}", final_path.display()))?;
    Ok(SegmentEntry {
        id,
        path: final_path,
        file,
        size: 0,
        total_frames: 0,
        acked_frames: 0,
        sealed: false,
    })
}

fn fsync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(dir)
            .with_context(|| format!("failed to open directory {} for fsync", dir.display()))?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn read_exact_at_uring(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    let mut span = [zm_core::io_uring::ReadSpan { offset, buf }];
    zm_core::io_uring::read_batch(file, &mut span)
}

/// Stream-validate a segment file without loading it wholesale; truncate corrupted/partial tail cleanly.
fn scan_and_repair_segment(file: &File, id: u64, path: &Path) -> Result<(u64, u64, u64)> {
    let file_len = file
        .metadata()
        .with_context(|| format!("failed to stat {}", path.display()))?
        .len();
    let mut offset = 0u64;
    let mut valid_frames = 0u64;
    let mut corrupt = 0u64;
    let mut header = [0u8; FRAME_HEADER_LEN];
    let mut scratch = Vec::new();

    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < FRAME_HEADER_LEN as u64 {
            tracing::warn!(
                segment_id = id,
                offset,
                remaining,
                "truncating partial ZMSPOOL1 header at segment tail"
            );
            corrupt += 1;
            break;
        }
        read_exact_at_uring(file, offset, &mut header)?;
        if header[0..4] != FRAME_MAGIC {
            tracing::warn!(
                segment_id = id,
                offset,
                "truncating invalid ZMSPOOL1 magic at segment tail"
            );
            corrupt += 1;
            break;
        }
        let payload_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let expected_crc = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
        let frame_len = (FRAME_HEADER_LEN as u64).saturating_add(payload_len as u64);

        if payload_len > MAX_FRAME_BYTES || frame_len > remaining {
            tracing::warn!(
                segment_id = id,
                offset,
                payload_len,
                remaining,
                "truncating oversized or truncated ZMSPOOL1 frame without allocating"
            );
            corrupt += 1;
            break;
        }

        scratch.resize(payload_len, 0);
        if payload_len > 0 {
            read_exact_at_uring(file, offset + FRAME_HEADER_LEN as u64, &mut scratch)?;
        }
        let actual_crc = crc32fast::hash(&scratch);
        if actual_crc != expected_crc {
            tracing::warn!(
                segment_id = id,
                offset,
                "truncating ZMSPOOL1 frame with CRC32 mismatch"
            );
            corrupt += 1;
            break;
        }

        offset += frame_len;
        valid_frames += 1;
    }

    if offset < file_len {
        file.set_len(offset)
            .with_context(|| format!("failed truncating corrupt tail of {}", path.display()))?;
        file.sync_all()?;
    }

    Ok((offset, valid_frames, corrupt))
}

fn count_frames_from(file: &File, valid_size: u64, start_offset: u64) -> Result<u64> {
    let mut offset = start_offset;
    let mut count = 0u64;
    let mut header = [0u8; FRAME_HEADER_LEN];
    while offset.saturating_add(FRAME_HEADER_LEN as u64) <= valid_size {
        read_exact_at_uring(file, offset, &mut header)?;
        if header[0..4] != FRAME_MAGIC {
            break;
        }
        let payload_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let frame_len = (FRAME_HEADER_LEN + payload_len) as u64;
        if payload_len > MAX_FRAME_BYTES || offset + frame_len > valid_size {
            break;
        }
        offset += frame_len;
        count += 1;
    }
    Ok(count)
}

fn write_cursor_meta_atomic(dir: &Path, seg_id: u64, offset: u64) -> Result<()> {
    let mut buf = [0u8; 24];
    buf[0..4].copy_from_slice(&CURSOR_MAGIC);
    buf[4..12].copy_from_slice(&seg_id.to_le_bytes());
    buf[12..20].copy_from_slice(&offset.to_le_bytes());
    let crc = crc32fast::hash(&buf[0..20]);
    buf[20..24].copy_from_slice(&crc.to_le_bytes());

    let tmp_path = dir.join(".cursor.meta.tmp");
    let final_path = dir.join(CURSOR_FILE_NAME);
    let _ = fs::remove_file(&tmp_path);
    {
        let f = open_nofollow(&tmp_path, true, true, true, false)?;
        zm_core::io_uring::write_all_and_sync(&f, &buf, true)?;
    }
    fs::rename(&tmp_path, &final_path)?;
    fsync_dir(dir)?;
    Ok(())
}

fn read_cursor_meta(dir: &Path) -> Option<(u64, u64)> {
    let path = dir.join(CURSOR_FILE_NAME);
    let f = open_nofollow(&path, true, false, false, false).ok()?;
    let len = f.metadata().ok()?.len();
    if len != 24 {
        tracing::warn!(len, "ignoring corrupt spool cursor.meta");
        return None;
    }
    let mut buf = [0u8; 24];
    read_exact_at_uring(&f, 0, &mut buf).ok()?;
    if buf[0..4] != CURSOR_MAGIC {
        tracing::warn!("ignoring spool cursor.meta with invalid magic");
        return None;
    }
    let expected = u32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);
    if crc32fast::hash(&buf[0..20]) != expected {
        tracing::warn!("ignoring spool cursor.meta with CRC32 mismatch");
        return None;
    }
    let seg_id = u64::from_le_bytes(buf[4..12].try_into().ok()?);
    let offset = u64::from_le_bytes(buf[12..20].try_into().ok()?);
    Some((seg_id, offset))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::tempdir;

    #[test]
    fn spool_push_pop_ack_nack_and_drop_guard() {
        let dir = tempdir().unwrap();
        let spool = DiskSpool::open(dir.path(), 10 * 1024 * 1024).unwrap();

        assert_eq!(spool.push(b"alpha").unwrap(), PushOutcome::Stored);
        assert_eq!(spool.push(b"beta").unwrap(), PushOutcome::Stored);
        assert_eq!(spool.stats().pending_frames, 2);

        // Pop alpha and explicitly nack it -> must come back first!
        let item1 = spool.pop().unwrap().unwrap();
        assert_eq!(item1.payload(), b"alpha");
        item1.nack();

        // Pop alpha again and drop without ack -> RAII auto-nack!
        {
            let item1_again = spool.pop().unwrap().unwrap();
            assert_eq!(item1_again.payload(), b"alpha");
        }

        // Now ack alpha and beta.
        let a = spool.pop().unwrap().unwrap();
        assert_eq!(a.payload(), b"alpha");
        a.ack();
        let b = spool.pop().unwrap().unwrap();
        assert_eq!(b.payload(), b"beta");
        b.ack();

        assert!(spool.pop().unwrap().is_none());
        let st = spool.stats();
        assert_eq!(st.pending_frames, 0);
        assert_eq!(st.total_pushed_frames, 2);
        assert_eq!(st.total_acked_frames, 2);
    }

    #[test]
    fn spool_reopen_recovers_unacked_and_truncates_corrupt_tail() {
        let dir = tempdir().unwrap();
        {
            let spool = DiskSpool::open(dir.path(), 10 * 1024 * 1024).unwrap();
            spool.push(b"frame-1").unwrap();
            spool.push(b"frame-2").unwrap();
            spool.push(b"frame-3").unwrap();
            let f1 = spool.pop().unwrap().unwrap();
            assert_eq!(f1.payload(), b"frame-1");
            f1.ack();
            // Leave frame-2 and frame-3 unacked!
            spool.sync().unwrap();
        }

        // Append corrupt tail bytes to segment 1 (bad CRC + huge OOM-inducing length claim).
        let seg1 = segment_path(dir.path(), 1);
        {
            let mut f = OpenOptions::new().append(true).open(&seg1).unwrap();
            f.write_all(&FRAME_MAGIC).unwrap();
            f.write_all(&u32::MAX.to_le_bytes()).unwrap(); // 4 GiB fake length -> MUST NOT OOM!
            f.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap();
            f.write_all(b"partial").unwrap();
            f.sync_all().unwrap();
        }

        // Reopen: corrupt tail is safely truncated, frame-2 & frame-3 survive intact!
        let spool = DiskSpool::open(dir.path(), 10 * 1024 * 1024).unwrap();
        assert_eq!(spool.stats().corrupt_frames_skipped, 1);
        assert_eq!(spool.stats().pending_frames, 2);

        let f2 = spool.pop().unwrap().unwrap();
        assert_eq!(f2.payload(), b"frame-2");
        f2.ack();

        let f3 = spool.pop().unwrap().unwrap();
        assert_eq!(f3.payload(), b"frame-3");
        f3.ack();

        assert!(spool.pop().unwrap().is_none());

        // Subsequent push works cleanly on repaired segment!
        spool.push(b"frame-4").unwrap();
        let f4 = spool.pop().unwrap().unwrap();
        assert_eq!(f4.payload(), b"frame-4");
        f4.ack();
    }

    #[test]
    fn spool_enforces_max_disk_usage_by_evicting_oldest_segments() {
        let dir = tempdir().unwrap();
        // Segment size 64 bytes, total quota 160 bytes.
        let spool = DiskSpool::open_with_options(
            dir.path(),
            DiskSpoolOptions {
                max_disk_usage: 160,
                max_segment_bytes: 64,
                drop_on_full: true,
                sync_on_push: false,
            },
        )
        .unwrap();

        // Each 40-byte payload = 52 bytes framed -> triggers multiple rotations and evictions.
        for i in 0u8..10 {
            let payload = vec![i; 40];
            assert_eq!(spool.push(&payload).unwrap(), PushOutcome::Stored);
            assert!(
                spool.stats().disk_bytes <= 160,
                "disk_bytes {} exceeded quota 160",
                spool.stats().disk_bytes
            );
        }

        let st = spool.stats();
        assert!(st.dropped_frames > 0);
        assert!(st.dropped_bytes > 0);

        // Remaining frames in spool are the newest ones, completely intact!
        let mut remaining = Vec::new();
        while let Some(item) = spool.pop().unwrap() {
            remaining.push(item.payload()[0]);
            item.ack();
        }
        assert!(!remaining.is_empty());
        assert_eq!(*remaining.last().unwrap(), 9);
    }

    #[cfg(unix)]
    #[test]
    fn spool_rejects_symlink_directory() {
        let dir = tempdir().unwrap();
        let real = dir.path().join("real");
        let link = dir.path().join("link");
        fs::create_dir_all(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(DiskSpool::open(&link, 1024 * 1024).is_err());
    }

    #[test]
    fn prop_spool_fifo_ack_nack_reopen_parity() {
        use zm_core::prop::Rng;

        let dir = tempdir().unwrap();
        let mut rng = Rng::new(Rng::seed_for("spool_fifo_reopen"));
        let opts = DiskSpoolOptions {
            max_disk_usage: 64 * 1024 * 1024,
            max_segment_bytes: 512,
            drop_on_full: true,
            sync_on_push: false,
        };

        let mut model: VecDeque<Vec<u8>> = VecDeque::new();
        let mut spool = DiskSpool::open_with_options(dir.path(), opts).unwrap();

        for step in 0..120 {
            match rng.next_usize(10) {
                0..=4 => {
                    let len = rng.next_usize(200) + 1;
                    let mut payload = vec![0u8; len];
                    for b in &mut payload {
                        *b = (rng.next_u32() & 0xff) as u8;
                    }
                    assert_eq!(spool.push(&payload).unwrap(), PushOutcome::Stored);
                    model.push_back(payload);
                }
                5..=7 => {
                    if let Some(item) = spool.pop().unwrap() {
                        let expected = model.front().cloned().unwrap();
                        assert_eq!(item.payload(), expected.as_slice());
                        if rng.bool() {
                            item.ack();
                            model.pop_front();
                        } else {
                            item.nack();
                        }
                    } else {
                        assert!(model.is_empty());
                    }
                }
                8 => {
                    // Simulate clean close + reopen recovery.
                    spool.close();
                    drop(spool);
                    spool = DiskSpool::open_with_options(dir.path(), opts).unwrap();
                }
                _ => {
                    let _ = step;
                    spool.sync().unwrap();
                }
            }
        }

        // Drain all remaining frames and assert exact parity.
        while let Some(expected) = model.pop_front() {
            let item = spool.pop().unwrap().expect("missing frame after recovery");
            assert_eq!(item.payload(), expected.as_slice());
            item.ack();
        }
        assert!(spool.pop().unwrap().is_none());
    }
}

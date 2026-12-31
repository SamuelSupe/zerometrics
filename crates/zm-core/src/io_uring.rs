//! Pure-`libc` native Linux `io_uring` I/O engine with graceful POSIX fallback.
//!
//! Designed for ZeroMetrics' high-throughput storage and replication paths:
//! - Batched positional cold-page reads (`read_batch`, `read_batch_multi`)
//! - Batched advisory read-ahead (`fadvise_willneed_batch`)
//! - Drop-safe, double-buffered async pipelined reads (`submit_reads` / `PipelinedRead`)
//! - Linked write + `fdatasync` and strictly ordered 4-op `defs -> fdatasync -> wal -> fdatasync`
//!   chains (`write_all_and_sync`, `writev_all_and_sync`, `write_defs_then_wal_synced`)
//! - Linked ordered fsync pairs (`fdatasync_ordered_pair`) and concurrent multi-file syncs
//!   (`fdatasync_batch`, `fsync_batch`)
//!
//! On non-Linux targets, older Linux kernels (< 5.6 / missing `IORING_FEAT_RW_CUR_POS`),
//! seccomp-restricted environments, or when `IoEngine::Posix` / `ZM_IO_ENGINE=posix` is selected,
//! every operation falls back transparently to standard POSIX syscalls with identical semantics.

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs::File;
use std::io::{self, IoSlice, Write};
use std::marker::PhantomData;
use std::str::FromStr;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

/// Maximum single-op read/write size matching Linux's `MAX_RW_COUNT` (`0x7ffff000`).
/// Keeps every SQE byte count strictly below `i32::MAX` so `cqe.res` can never overflow.
#[cfg(target_os = "linux")]
const MAX_IO_CHUNK: usize = 0x7fff_f000;

/// Maximum number of SQEs submitted per wave in batched operations.
#[cfg(target_os = "linux")]
const MAX_BATCH: usize = 64;

/// Runtime I/O engine selection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IoEngine {
    /// Probe Linux `io_uring` once lazily; fall back transparently to POSIX when unavailable.
    #[default]
    Auto,
    /// Require Linux `io_uring`; explicit `configure(IoEngine::Uring)` errors if unavailable.
    #[serde(alias = "io_uring", alias = "io-uring")]
    Uring,
    /// Always use standard POSIX I/O syscalls.
    Posix,
}

impl fmt::Display for IoEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::Uring => f.write_str("uring"),
            Self::Posix => f.write_str("posix"),
        }
    }
}

impl FromStr for IoEngine {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "uring" | "io_uring" | "io-uring" => Ok(Self::Uring),
            "posix" => Ok(Self::Posix),
            other => Err(format!(
                "invalid io_engine {other:?}; expected one of: auto, uring, posix"
            )),
        }
    }
}

/// Lock-free global `io_uring` telemetry counters.
#[derive(Debug, Default)]
pub struct IoUringStats {
    pub submissions: AtomicU64,
    pub enters: AtomicU64,
    pub read_ops: AtomicU64,
    pub read_bytes: AtomicU64,
    pub write_ops: AtomicU64,
    pub write_bytes: AtomicU64,
    pub fsync_ops: AtomicU64,
    pub fadvise_ops: AtomicU64,
    pub fallbacks: AtomicU64,
}

/// Point-in-time snapshot of [`IoUringStats`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IoUringMetrics {
    pub enabled: bool,
    pub submissions: u64,
    pub enters: u64,
    pub read_ops: u64,
    pub read_bytes: u64,
    pub write_ops: u64,
    pub write_bytes: u64,
    pub fsync_ops: u64,
    pub fadvise_ops: u64,
    pub fallbacks: u64,
}

impl IoUringStats {
    /// Returns a relaxed point-in-time snapshot of all counters plus engine activation status.
    pub fn snapshot(&self) -> IoUringMetrics {
        IoUringMetrics {
            enabled: is_active(),
            submissions: self.submissions.load(Ordering::Relaxed),
            enters: self.enters.load(Ordering::Relaxed),
            read_ops: self.read_ops.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            write_ops: self.write_ops.load(Ordering::Relaxed),
            write_bytes: self.write_bytes.load(Ordering::Relaxed),
            fsync_ops: self.fsync_ops.load(Ordering::Relaxed),
            fadvise_ops: self.fadvise_ops.load(Ordering::Relaxed),
            fallbacks: self.fallbacks.load(Ordering::Relaxed),
        }
    }
}

static STATS: IoUringStats = IoUringStats {
    submissions: AtomicU64::new(0),
    enters: AtomicU64::new(0),
    read_ops: AtomicU64::new(0),
    read_bytes: AtomicU64::new(0),
    write_ops: AtomicU64::new(0),
    write_bytes: AtomicU64::new(0),
    fsync_ops: AtomicU64::new(0),
    fadvise_ops: AtomicU64::new(0),
    fallbacks: AtomicU64::new(0),
};

/// Returns the process-wide `io_uring` statistics handle.
#[inline]
pub fn stats() -> &'static IoUringStats {
    &STATS
}

/// Returns a point-in-time snapshot of process-wide `io_uring` telemetry.
#[inline]
pub fn metrics() -> IoUringMetrics {
    STATS.snapshot()
}

const MODE_UNCONFIGURED: u8 = 0;
const MODE_AUTO: u8 = 1;
const MODE_URING: u8 = 2;
const MODE_POSIX: u8 = 3;

const STATE_UNINIT: u8 = 0;
const STATE_ACTIVE: u8 = 1;
const STATE_INACTIVE: u8 = 2;

static CONFIGURED_MODE: AtomicU8 = AtomicU8::new(MODE_UNCONFIGURED);
static ACTIVE_STATE: AtomicU8 = AtomicU8::new(STATE_UNINIT);
static CONFIG_LOCK: Mutex<()> = Mutex::new(());

fn parse_env_engine(raw: Option<&str>) -> IoEngine {
    let Some(val) = raw else {
        return IoEngine::Auto;
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return IoEngine::Auto;
    }
    match IoEngine::from_str(trimmed) {
        Ok(engine) => engine,
        Err(err) => {
            tracing::warn!(env = "ZM_IO_ENGINE", value = %val, %err, "ignoring invalid ZM_IO_ENGINE; defaulting to auto");
            IoEngine::Auto
        }
    }
}

fn env_engine() -> IoEngine {
    parse_env_engine(std::env::var("ZM_IO_ENGINE").ok().as_deref())
}

fn encode_mode(engine: IoEngine) -> u8 {
    match engine {
        IoEngine::Auto => MODE_AUTO,
        IoEngine::Uring => MODE_URING,
        IoEngine::Posix => MODE_POSIX,
    }
}

fn decode_mode(raw: u8) -> Option<IoEngine> {
    match raw {
        MODE_AUTO => Some(IoEngine::Auto),
        MODE_URING => Some(IoEngine::Uring),
        MODE_POSIX => Some(IoEngine::Posix),
        _ => None,
    }
}

/// Configures the process-wide I/O engine mode.
///
/// - [`IoEngine::Posix`]: unconditionally selects POSIX I/O.
/// - [`IoEngine::Auto`]: probes Linux `io_uring` once and activates it if supported, otherwise
///   falls back cleanly to POSIX and logs the reason via `tracing`.
/// - [`IoEngine::Uring`]: requires a working Linux `io_uring` kernel probe and returns `Err`
///   without activating `io_uring` if the probe fails (including on non-Linux targets).
pub fn configure(engine: IoEngine) -> Result<(), String> {
    let _guard = CONFIG_LOCK.lock();
    match engine {
        IoEngine::Posix => {
            CONFIGURED_MODE.store(encode_mode(IoEngine::Posix), Ordering::Release);
            ACTIVE_STATE.store(STATE_INACTIVE, Ordering::Release);
            tracing::info!(engine = "posix", "I/O engine configured");
            Ok(())
        }
        IoEngine::Uring => match probe_kernel() {
            Ok(features) => {
                CONFIGURED_MODE.store(encode_mode(IoEngine::Uring), Ordering::Release);
                ACTIVE_STATE.store(STATE_ACTIVE, Ordering::Release);
                tracing::info!(
                    engine = "uring",
                    features = format_args!("{features:#x}"),
                    "Linux io_uring engine activated"
                );
                Ok(())
            }
            Err(reason) => Err(reason),
        },
        IoEngine::Auto => {
            CONFIGURED_MODE.store(encode_mode(IoEngine::Auto), Ordering::Release);
            match probe_kernel() {
                Ok(features) => {
                    ACTIVE_STATE.store(STATE_ACTIVE, Ordering::Release);
                    tracing::info!(
                        engine = "auto",
                        active = "uring",
                        features = format_args!("{features:#x}"),
                        "Linux io_uring engine activated"
                    );
                }
                Err(reason) => {
                    ACTIVE_STATE.store(STATE_INACTIVE, Ordering::Release);
                    tracing::info!(
                        engine = "auto",
                        active = "posix",
                        reason = %reason,
                        "Linux io_uring unavailable; falling back to POSIX I/O"
                    );
                }
            }
            Ok(())
        }
    }
}

/// Returns the configured [`IoEngine`] mode, or the `ZM_IO_ENGINE` environment override (defaulting
/// to [`IoEngine::Auto`]) when [`configure`] has not been called.
pub fn mode() -> IoEngine {
    decode_mode(CONFIGURED_MODE.load(Ordering::Acquire)).unwrap_or_else(env_engine)
}

#[cold]
fn init_from_env() -> bool {
    let _guard = CONFIG_LOCK.lock();
    match ACTIVE_STATE.load(Ordering::Acquire) {
        STATE_ACTIVE => return true,
        STATE_INACTIVE => return false,
        _ => {}
    }
    let selected = decode_mode(CONFIGURED_MODE.load(Ordering::Acquire)).unwrap_or_else(env_engine);
    match selected {
        IoEngine::Posix => {
            ACTIVE_STATE.store(STATE_INACTIVE, Ordering::Release);
            false
        }
        IoEngine::Auto | IoEngine::Uring => match probe_kernel() {
            Ok(features) => {
                ACTIVE_STATE.store(STATE_ACTIVE, Ordering::Release);
                tracing::info!(
                    engine = %selected,
                    active = "uring",
                    features = format_args!("{features:#x}"),
                    "Linux io_uring engine activated"
                );
                true
            }
            Err(reason) => {
                ACTIVE_STATE.store(STATE_INACTIVE, Ordering::Release);
                if selected == IoEngine::Uring {
                    tracing::warn!(
                        engine = "uring",
                        active = "posix",
                        reason = %reason,
                        "ZM_IO_ENGINE=uring requested but io_uring probe failed; falling back to POSIX I/O"
                    );
                } else {
                    tracing::info!(
                        engine = "auto",
                        active = "posix",
                        reason = %reason,
                        "Linux io_uring unavailable; falling back to POSIX I/O"
                    );
                }
                false
            }
        },
    }
}

/// Returns `true` when the Linux `io_uring` backend is active for this process.
#[inline]
pub fn is_active() -> bool {
    match ACTIVE_STATE.load(Ordering::Relaxed) {
        STATE_ACTIVE => true,
        STATE_INACTIVE => false,
        _ => init_from_env(),
    }
}

fn probe_kernel() -> Result<u32, String> {
    #[cfg(target_os = "linux")]
    {
        linux::probe_kernel_cached().clone()
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("io_uring is only supported on Linux".to_string())
    }
}

/// Positional read target inside a single file for [`read_batch`].
pub struct ReadSpan<'a> {
    pub offset: u64,
    pub buf: &'a mut [u8],
}

/// Positional read target carrying its own file reference for [`read_batch_multi`].
pub struct MultiReadSpan<'a> {
    pub file: &'a File,
    pub offset: u64,
    pub buf: &'a mut [u8],
}

/// Planned positional read for [`submit_reads`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnedReadPlan {
    pub offset: u64,
    pub len: usize,
}

/// Completed slab buffer and per-plan `(offset, len)` byte ranges returned by
/// [`PipelinedRead::finish`].
#[derive(Debug)]
pub struct CompletedReads {
    pub slab: Vec<u8>,
    pub slices: Vec<(usize, usize)>,
}

impl CompletedReads {
    /// Returns the completed byte slice for plan index `idx`.
    #[inline]
    pub fn slice(&self, idx: usize) -> &[u8] {
        let (start, len) = self.slices[idx];
        &self.slab[start..start + len]
    }

    /// Number of completed read spans.
    #[inline]
    pub fn len(&self) -> usize {
        self.slices.len()
    }

    /// Returns `true` if there are no read spans.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slices.is_empty()
    }

    /// Consumes `self` and returns the underlying slab allocation for reuse in the next wave.
    #[inline]
    pub fn into_slab(self) -> Vec<u8> {
        self.slab
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy)]
struct InFlightRead {
    offset: u64,
    buf_off: usize,
    total_len: usize,
    done: usize,
}

/// Drop-safe, thread-bound handle to in-flight asynchronous positional reads backed by an owned
/// contiguous slab buffer.
///
/// # Safety & Soundness Invariants
/// 1. `!Send` and `!Sync` (`PhantomData<*mut ()>`): permanently bound to the submitting thread's
///    thread-local `io_uring` ring.
/// 2. Borrows `file: &'a File`: Rust's borrow checker and drop checker guarantee `file` stays open
///    at least until `PipelinedRead<'a>::drop` has finished draining every in-flight CQE.
/// 3. Owns `slab: Vec<u8>`: `Drop` synchronously drains all remaining in-flight CQEs from the
///    thread-local ring BEFORE `slab` is freed — so early `?` returns and panics can never cause
///    kernel writes into freed memory. Even under `std::mem::forget`, `slab` stays leaked (never
///    freed) and the kernel already pinned `struct file` via `fget` during `io_uring_enter`.
///
/// ```compile_fail
/// use std::fs::File;
/// use zm_core::io_uring::PipelinedRead;
/// fn assert_send<T: Send>() {}
/// assert_send::<PipelinedRead<'static>>();
/// ```
///
/// ```compile_fail
/// use std::fs::File;
/// use zm_core::io_uring::{OwnedReadPlan, submit_reads};
/// fn cannot_outlive_file(path: &std::path::Path) {
///     let pr = {
///         let f = File::open(path).unwrap();
///         submit_reads(&f, &[OwnedReadPlan { offset: 0, len: 4 }], Vec::new()).unwrap()
///     };
///     let _ = pr.finish();
/// }
/// ```
pub struct PipelinedRead<'a> {
    file: &'a File,
    slab: Vec<u8>,
    slices: Vec<(usize, usize)>,
    plans: Vec<OwnedReadPlan>,
    next_plan_idx: usize,
    #[cfg(target_os = "linux")]
    batch_id: u64,
    #[cfg(target_os = "linux")]
    submitted_count: usize,
    #[cfg(target_os = "linux")]
    submitted: Vec<InFlightRead>,
    _not_send: PhantomData<*mut ()>,
}

impl<'a> PipelinedRead<'a> {
    /// Returns the number of `io_uring` read SQEs currently in-flight for this handle.
    #[inline]
    pub fn in_flight(&self) -> usize {
        #[cfg(target_os = "linux")]
        {
            self.submitted_count
        }
        #[cfg(not(target_os = "linux"))]
        {
            0
        }
    }

    /// Waits for all in-flight reads, completes any short reads or queued tail spans beyond the
    /// initial submission batch, and returns the populated [`CompletedReads`] slab.
    pub fn finish(mut self) -> io::Result<CompletedReads> {
        #[cfg(target_os = "linux")]
        {
            if self.submitted_count > 0 {
                let batch_id = self.batch_id;
                let expected = self.submitted_count;
                let mut first_err: Option<io::Error> = None;
                let mut ops = 0u64;
                let mut bytes = 0u64;

                let wait_res = linux::with_existing_ring(|ring| {
                    ring.wait_batch(batch_id, expected, |slot, res| {
                        if let Some(meta) = self.submitted.get_mut(slot) {
                            if res < 0 {
                                let errno = -res;
                                if errno != libc::EINTR
                                    && errno != libc::EAGAIN
                                    && first_err.is_none()
                                {
                                    first_err = Some(io::Error::from_raw_os_error(errno));
                                }
                            } else if res == 0 {
                                if first_err.is_none() {
                                    first_err = Some(io::Error::new(
                                        io::ErrorKind::UnexpectedEof,
                                        "unexpected EOF in io_uring pipelined read",
                                    ));
                                }
                            } else {
                                let n =
                                    (res as usize).min(meta.total_len.saturating_sub(meta.done));
                                meta.done += n;
                                ops += 1;
                                bytes += n as u64;
                            }
                        }
                    })
                });
                // All in-flight CQEs for `batch_id` have now been reaped (or ring failed/closed).
                self.submitted_count = 0;

                if ops > 0 {
                    STATS.read_ops.fetch_add(ops, Ordering::Relaxed);
                    STATS.read_bytes.fetch_add(bytes, Ordering::Relaxed);
                }
                if let Err(err) = wait_res {
                    // Drain failed before all `expected` CQEs were reaped; the kernel may still
                    // hold in-flight pointers into `self.slab`, so leak the backing allocation
                    // rather than risking a use-after-free on drop.
                    std::mem::forget(std::mem::take(&mut self.slab));
                    return Err(err);
                }
                if let Some(err) = first_err {
                    return Err(err);
                }

                // Finish any short reads, EINTR/EAGAIN retries, or chunks > MAX_IO_CHUNK from
                // the initial wave using safe disjoint slices of `self.slab`.
                let mut incomplete: Vec<(u64, usize, usize)> = Vec::new();
                for meta in &self.submitted {
                    if meta.done < meta.total_len {
                        incomplete.push((
                            meta.offset + meta.done as u64,
                            meta.buf_off + meta.done,
                            meta.total_len - meta.done,
                        ));
                    }
                }
                if !incomplete.is_empty() {
                    read_slab_ranges(self.file, &mut self.slab, &incomplete)?;
                }
            }
        }

        // Complete any remaining tail plans (plans > 64, CQ-saturated overflow, or POSIX mode).
        if self.next_plan_idx < self.plans.len() {
            let mut tail_ranges: Vec<(u64, usize, usize)> =
                Vec::with_capacity(self.plans.len() - self.next_plan_idx);
            for idx in self.next_plan_idx..self.plans.len() {
                let plan = self.plans[idx];
                if plan.len > 0 {
                    let (buf_off, len) = self.slices[idx];
                    tail_ranges.push((plan.offset, buf_off, len));
                }
            }
            if !tail_ranges.is_empty() {
                read_slab_ranges(self.file, &mut self.slab, &tail_ranges)?;
            }
        }

        let slab = std::mem::take(&mut self.slab);
        let slices = std::mem::take(&mut self.slices);
        Ok(CompletedReads { slab, slices })
    }

    /// Cancels/abandons any remaining queued work, synchronously drains all currently in-flight
    /// CQEs so the kernel no longer references the slab, and returns the slab buffer for reuse.
    pub fn take_slab(mut self) -> Vec<u8> {
        self.drain_in_flight();
        std::mem::take(&mut self.slab)
    }

    fn drain_in_flight(&mut self) {
        #[cfg(target_os = "linux")]
        if self.submitted_count > 0 {
            let batch_id = self.batch_id;
            let expected = self.submitted_count;
            self.submitted_count = 0;
            if !linux::drain_batch_on_drop(batch_id, expected) {
                // Draining failed (broken ring, busy TLS, or TLS teardown); leak the backing
                // allocation so the kernel can never write into freed or reused slab memory.
                std::mem::forget(std::mem::take(&mut self.slab));
            }
        }
    }
}

impl Drop for PipelinedRead<'_> {
    fn drop(&mut self) {
        // CRITICAL: drain every in-flight CQE BEFORE `self.slab` is dropped!
        self.drain_in_flight();
    }
}

/// Validates a positional offset + length against signed 64-bit POSIX `off_t` bounds so that
/// `offset` can never overflow or collide with `io_uring`'s `CUR_POS` sentinel (`u64::MAX`).
#[inline]
fn validate_pos_range(offset: u64, len: usize) -> io::Result<()> {
    let max_off = i64::MAX as u64;
    if offset > max_off {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    let end = offset
        .checked_add(len as u64)
        .ok_or_else(|| io::Error::from_raw_os_error(libc::EINVAL))?;
    if end > max_off {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    Ok(())
}

/// Reads sorted, non-overlapping `(file_offset, slab_offset, len)` ranges into `slab` via
/// [`read_batch`] using safe `split_at_mut` slicing.
fn read_slab_ranges(
    file: &File,
    slab: &mut [u8],
    ranges: &[(u64, usize, usize)],
) -> io::Result<()> {
    let mut spans: Vec<ReadSpan<'_>> = Vec::with_capacity(ranges.len());
    let mut cursor = 0usize;
    let mut rest = slab;
    for &(file_off, slab_off, len) in ranges {
        debug_assert!(slab_off >= cursor);
        let skip = slab_off - cursor;
        let (_, after_skip) = rest.split_at_mut(skip);
        let (chunk, tail) = after_skip.split_at_mut(len);
        spans.push(ReadSpan {
            offset: file_off,
            buf: chunk,
        });
        cursor = slab_off + len;
        rest = tail;
    }
    read_batch(file, &mut spans)
}

/// Submits asynchronous positional reads for `plans` into a single contiguous reusable `slab`
/// buffer.
///
/// On Linux with `io_uring` active, up to 64 non-empty spans are immediately submitted via a
/// non-blocking `io_uring_enter(to_submit, min_complete=0, flags=0)` so the caller can overlap
/// CPU work (decompression, CRC checks, query evaluation) with disk I/O before calling
/// [`PipelinedRead::finish`]. Any spans beyond the first 64 (or all spans in POSIX mode) are
/// completed transparently during [`PipelinedRead::finish`].
pub fn submit_reads<'a>(
    file: &'a File,
    plans: &[OwnedReadPlan],
    mut slab: Vec<u8>,
) -> io::Result<PipelinedRead<'a>> {
    let mut total_bytes = 0usize;
    let mut slices = Vec::with_capacity(plans.len());
    for plan in plans {
        validate_pos_range(plan.offset, plan.len)?;
        let next = total_bytes.checked_add(plan.len).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "read slab size overflow")
        })?;
        slices.push((total_bytes, plan.len));
        total_bytes = next;
    }

    slab.resize(total_bytes, 0);

    #[cfg(target_os = "linux")]
    if is_active() && total_bytes > 0 {
        let mut submitted_meta: Vec<InFlightRead> = Vec::new();
        let mut next_plan_idx = 0usize;
        let slab_base = slab.as_mut_ptr();

        let submit_outcome = linux::with_ring(|ring| {
            ring.drain_ready_to_stash();
            let cap = ring.available_cq_capacity().min(MAX_BATCH);
            if cap == 0 {
                return Ok((0u64, 0usize));
            }
            let batch_id = ring.next_batch_id();
            let fd = std::os::fd::AsRawFd::as_raw_fd(file);
            let mut pushed = 0u32;

            for (plan_idx, plan) in plans.iter().enumerate() {
                if plan.len == 0 {
                    next_plan_idx = plan_idx + 1;
                    continue;
                }
                if (pushed as usize) >= cap {
                    break;
                }
                let (buf_off, total_len) = slices[plan_idx];
                let chunk_len = total_len.min(MAX_IO_CHUNK);
                // SAFETY: `buf_off + chunk_len <= total_bytes == slab.len()`, and `slab` will be
                // moved into `PipelinedRead` without reallocating or aliasing until all CQEs for
                // `batch_id` have been reaped.
                let ptr = unsafe { slab_base.add(buf_off) } as u64;
                let slot_idx = pushed as u16;
                let sqe = linux::IoUringSqe::read(
                    fd,
                    plan.offset,
                    ptr,
                    chunk_len as u32,
                    linux::pack_user_data(batch_id, slot_idx),
                );
                ring.push_sqe(pushed, sqe);
                submitted_meta.push(InFlightRead {
                    offset: plan.offset,
                    buf_off,
                    total_len,
                    done: 0,
                });
                pushed += 1;
                next_plan_idx = plan_idx + 1;
            }

            if pushed == 0 {
                return Ok((0u64, 0usize));
            }

            let consumed = ring.submit_batch_nowait(batch_id, pushed as usize)?;
            if consumed < submitted_meta.len() {
                // Only `consumed` prefix SQEs were accepted by the kernel; roll back tracking for
                // unsubmitted tail plans so `finish()` reads them cleanly.
                let rollback = submitted_meta.len() - consumed;
                submitted_meta.truncate(consumed);
                // Recompute `next_plan_idx` conservatively to the first unsubmitted plan.
                let mut seen_non_empty = 0usize;
                next_plan_idx = 0;
                for (idx, plan) in plans.iter().enumerate() {
                    if plan.len == 0 {
                        if seen_non_empty <= consumed {
                            next_plan_idx = idx + 1;
                        }
                        continue;
                    }
                    if seen_non_empty < consumed {
                        seen_non_empty += 1;
                        next_plan_idx = idx + 1;
                    } else {
                        break;
                    }
                }
                debug_assert!(rollback > 0);
            }
            Ok::<(u64, usize), linux::SubmitNowaitError>((batch_id, consumed))
        });

        match submit_outcome {
            Some(Ok((batch_id, submitted_count))) => {
                return Ok(PipelinedRead {
                    file,
                    slab,
                    slices,
                    plans: plans.to_vec(),
                    next_plan_idx,
                    batch_id,
                    submitted_count,
                    submitted: submitted_meta,
                    _not_send: PhantomData,
                });
            }
            Some(Err(submit_err)) => {
                if !submit_err.drained {
                    // Kernel consumed prefix SQEs and rollback drain failed; leak `slab` so the
                    // kernel can never write into freed memory.
                    std::mem::forget(slab);
                }
                return Err(submit_err.err);
            }
            None => {
                // Thread-local ring setup failed (e.g. RLIMIT_MEMLOCK); fall back cleanly to POSIX.
                STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    Ok(PipelinedRead {
        file,
        slab,
        slices,
        plans: plans.to_vec(),
        next_plan_idx: 0,
        #[cfg(target_os = "linux")]
        batch_id: 0,
        #[cfg(target_os = "linux")]
        submitted_count: 0,
        #[cfg(target_os = "linux")]
        submitted: Vec::new(),
        _not_send: PhantomData,
    })
}

/// Executes a batch of positional reads against a single file.
///
/// Submits up to 64 `IORING_OP_READ` SQEs per `io_uring_enter`, transparently loops short reads
/// and `EINTR`/`EAGAIN`, returns [`io::ErrorKind::UnexpectedEof`] on 0-byte reads, and supports
/// arbitrary `spans.len()` (including `> 128`).
pub fn read_batch(file: &File, spans: &mut [ReadSpan<'_>]) -> io::Result<()> {
    if spans.is_empty() {
        return Ok(());
    }
    for span in spans.iter() {
        validate_pos_range(span.offset, span.buf.len())?;
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        if let Some(res) = linux::with_ring(|ring| linux::read_batch_single_fd(ring, fd, spans)) {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    posix_read_batch(file, spans)
}

/// Executes a batch of positional reads across multiple distinct files in as few `io_uring_enter`
/// syscalls as possible (up to 64 spans per enter).
pub fn read_batch_multi(spans: &mut [MultiReadSpan<'_>]) -> io::Result<()> {
    if spans.is_empty() {
        return Ok(());
    }
    for span in spans.iter() {
        validate_pos_range(span.offset, span.buf.len())?;
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        if let Some(res) = linux::with_ring(|ring| linux::read_batch_multi_fd(ring, spans)) {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    posix_read_batch_multi(spans)
}

/// Issues batched advisory `POSIX_FADV_WILLNEED` read-ahead hints for `(offset, len)` byte ranges.
///
/// Ranges with `len == 0` are ignored. Errors are advisory and ignored, matching `posix_fadvise`.
pub fn fadvise_willneed_batch(file: &File, ranges: &[(u64, u64)]) {
    if ranges.is_empty() {
        return;
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        if linux::with_ring(|ring| linux::fadvise_willneed_ring(ring, fd, ranges)).is_some() {
            return;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    posix_fadvise_willneed_batch(file, ranges);
}

/// Writes `data` completely to `file` (at current file offset, or atomically at EOF for
/// `O_APPEND` files) and, when `fdatasync` is `true`, links `IORING_OP_FSYNC(IORING_FSYNC_DATASYNC)`
/// via `IOSQE_IO_LINK` in a single `io_uring_enter` syscall.
pub fn write_all_and_sync(file: &File, data: &[u8], fdatasync: bool) -> io::Result<()> {
    if data.is_empty() && !fdatasync {
        return Ok(());
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        if let Some(res) =
            linux::with_ring(|ring| linux::write_all_and_sync_ring(ring, fd, data, fdatasync))
        {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    posix_write_all_and_sync(file, data, fdatasync)
}

/// Vectored write of `header` followed by `data` to `file` (at current offset or `O_APPEND` EOF)
/// with optional `IOSQE_IO_LINK`-chained `IORING_OP_FSYNC(IORING_FSYNC_DATASYNC)` in a single
/// `io_uring_enter` syscall.
pub fn writev_all_and_sync(
    file: &File,
    header: &[u8],
    data: &[u8],
    fdatasync: bool,
) -> io::Result<()> {
    if header.is_empty() {
        return write_all_and_sync(file, data, fdatasync);
    }
    if data.is_empty() {
        return write_all_and_sync(file, header, fdatasync);
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        if let Some(res) = linux::with_ring(|ring| {
            linux::writev_all_and_sync_ring(ring, fd, header, data, fdatasync)
        }) {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    posix_writev_all_and_sync(file, header, data, fdatasync)
}

/// Writes and durably syncs a dictionary (`defs`) frame STRICTLY BEFORE writing and durably
/// syncing a WAL (`wal`) frame, using a 4-operation `IOSQE_IO_LINK` chain
/// (`WRITEV(defs) -> FSYNC_DATASYNC(defs) -> WRITEV(wal) -> FSYNC_DATASYNC(wal)`) in ONE
/// `io_uring_enter` syscall.
///
/// Crash-consistency & partial-write guarantees:
/// - If `WRITEV(defs)` or `FSYNC_DATASYNC(defs)` fails, the kernel cancels `WRITEV(wal)` and
///   `FSYNC_DATASYNC(wal)` with `-ECANCELED` so `wal` is NEVER written before `defs` is durable.
/// - If `WRITEV(defs)` completes a short write, remaining `defs` bytes are written and
///   `fdatasync(defs)` completes FIRST, and only then are `wal` bytes written and `fdatasync`'d.
pub fn write_defs_then_wal_synced(
    defs: &File,
    defs_header: &[u8],
    defs_data: &[u8],
    wal: &File,
    wal_header: &[u8],
    wal_data: &[u8],
) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if is_active() {
        let defs_total = defs_header.len().saturating_add(defs_data.len());
        let wal_total = wal_header.len().saturating_add(wal_data.len());
        if defs_total > 0
            && wal_total > 0
            && defs_total <= MAX_IO_CHUNK
            && wal_total <= MAX_IO_CHUNK
        {
            let defs_fd = std::os::fd::AsRawFd::as_raw_fd(defs);
            let wal_fd = std::os::fd::AsRawFd::as_raw_fd(wal);
            if let Some(res) = linux::with_ring(|ring| {
                linux::write_defs_then_wal_synced_ring(
                    ring,
                    defs_fd,
                    defs_header,
                    defs_data,
                    wal_fd,
                    wal_header,
                    wal_data,
                )
            }) {
                return res;
            }
            STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
        } else {
            writev_all_and_sync(defs, defs_header, defs_data, true)?;
            writev_all_and_sync(wal, wal_header, wal_data, true)?;
            return Ok(());
        }
    }

    posix_writev_all_and_sync(defs, defs_header, defs_data, true)?;
    posix_writev_all_and_sync(wal, wal_header, wal_data, true)
}

/// Durably syncs `first` (`fdatasync`) STRICTLY BEFORE syncing `second` (`fdatasync`) via a
/// 2-operation `IOSQE_IO_LINK` chain in ONE `io_uring_enter` syscall.
pub fn fdatasync_ordered_pair(first: &File, second: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if is_active() {
        let first_fd = std::os::fd::AsRawFd::as_raw_fd(first);
        let second_fd = std::os::fd::AsRawFd::as_raw_fd(second);
        if let Some(res) =
            linux::with_ring(|ring| linux::fdatasync_ordered_pair_ring(ring, first_fd, second_fd))
        {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    first.sync_data()?;
    second.sync_data()
}

/// Concurrently `fdatasync`s a slice of independent files in ONE `io_uring_enter` per 64 files.
pub fn fdatasync_batch(files: &[&File]) -> io::Result<()> {
    fsync_batch_inner(files, true)
}

/// Concurrently full-`fsync`s a slice of independent files in ONE `io_uring_enter` per 64 files.
pub fn fsync_batch(files: &[&File]) -> io::Result<()> {
    fsync_batch_inner(files, false)
}

fn fsync_batch_inner(files: &[&File], datasync: bool) -> io::Result<()> {
    if files.is_empty() {
        return Ok(());
    }

    #[cfg(target_os = "linux")]
    if is_active() {
        if let Some(res) = linux::with_ring(|ring| linux::fsync_batch_ring(ring, files, datasync)) {
            return res;
        }
        STATS.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    for file in files {
        if datasync {
            file.sync_data()?;
        } else {
            file.sync_all()?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// POSIX fallback implementations
// ---------------------------------------------------------------------------

#[cfg(unix)]
fn posix_read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn posix_read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected EOF",
                ));
            }
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn posix_read_batch(file: &File, spans: &mut [ReadSpan<'_>]) -> io::Result<()> {
    for span in spans {
        if !span.buf.is_empty() {
            posix_read_exact_at(file, span.buf, span.offset)?;
        }
    }
    Ok(())
}

fn posix_read_batch_multi(spans: &mut [MultiReadSpan<'_>]) -> io::Result<()> {
    for span in spans {
        if !span.buf.is_empty() {
            posix_read_exact_at(span.file, span.buf, span.offset)?;
        }
    }
    Ok(())
}

fn posix_fadvise_willneed_batch(file: &File, ranges: &[(u64, u64)]) {
    #[cfg(target_os = "linux")]
    {
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        for &(offset, len) in ranges {
            if len == 0 {
                continue;
            }
            let Ok(off) = libc::off_t::try_from(offset) else {
                continue;
            };
            let clamped = len.min((libc::off_t::MAX as u64).saturating_sub(offset));
            if clamped == 0 {
                continue;
            }
            let Ok(clamped_len) = libc::off_t::try_from(clamped) else {
                continue;
            };
            // SAFETY: `fd` is a valid open file descriptor borrowed from `file`, and `off`/`clamped_len`
            // are validated non-negative `off_t` values.
            unsafe {
                let _ = libc::posix_fadvise(fd, off, clamped_len, libc::POSIX_FADV_WILLNEED);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, ranges);
    }
}

fn posix_write_all_and_sync(mut file: &File, data: &[u8], fdatasync: bool) -> io::Result<()> {
    if !data.is_empty() {
        file.write_all(data)?;
    }
    if fdatasync {
        file.sync_data()?;
    }
    Ok(())
}

fn posix_writev_all_and_sync(
    mut file: &File,
    header: &[u8],
    data: &[u8],
    fdatasync: bool,
) -> io::Result<()> {
    let mut iovs = [IoSlice::new(header), IoSlice::new(data)];
    let mut parts = &mut iovs[..];
    while !parts.is_empty() {
        if parts[0].is_empty() {
            parts = &mut parts[1..];
            continue;
        }
        match file.write_vectored(parts) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "write_vectored returned 0 bytes",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut parts, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    if fdatasync {
        file.sync_data()?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Linux pure-libc io_uring backend
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use core::mem::{offset_of, size_of};
    use std::cell::RefCell;
    use std::os::fd::{AsRawFd, RawFd};
    use std::ptr;
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicU32;

    // Syscall numbers: prefer `libc::SYS_io_uring_*` and verify exact Linux ABI values.
    pub(super) const SYS_IO_URING_SETUP: libc::c_long = libc::SYS_io_uring_setup;
    pub(super) const SYS_IO_URING_ENTER: libc::c_long = libc::SYS_io_uring_enter;
    #[allow(dead_code)]
    pub(super) const SYS_IO_URING_REGISTER: libc::c_long = libc::SYS_io_uring_register;

    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    const _: () = {
        assert!(SYS_IO_URING_SETUP == 425);
        assert!(SYS_IO_URING_ENTER == 426);
        assert!(SYS_IO_URING_REGISTER == 427);
    };

    // Opcodes (from <linux/io_uring.h>)
    #[allow(dead_code)]
    pub(super) const IORING_OP_NOP: u8 = 0;
    #[allow(dead_code)]
    pub(super) const IORING_OP_READV: u8 = 1;
    pub(super) const IORING_OP_WRITEV: u8 = 2;
    pub(super) const IORING_OP_FSYNC: u8 = 3;
    pub(super) const IORING_OP_READ: u8 = 22;
    pub(super) const IORING_OP_WRITE: u8 = 23;
    pub(super) const IORING_OP_FADVISE: u8 = 24;

    // SQE flags
    pub(super) const IOSQE_IO_LINK: u8 = 1 << 2;

    // FSYNC flags
    pub(super) const IORING_FSYNC_DATASYNC: u32 = 1 << 0;

    // io_uring_enter flags
    pub(super) const IORING_ENTER_GETEVENTS: u32 = 1 << 0;

    // Feature flags
    pub(super) const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
    pub(super) const IORING_FEAT_RW_CUR_POS: u32 = 1 << 3;

    // Setup flags
    pub(super) const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
    pub(super) const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
    pub(super) const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;

    // mmap magic offsets
    const IORING_OFF_SQ_RING: libc::off_t = 0;
    const IORING_OFF_CQ_RING: libc::off_t = 0x0800_0000;
    const IORING_OFF_SQES: libc::off_t = 0x1000_0000;

    /// Offset sentinel requesting current file position / `O_APPEND` end-of-file
    /// (requires `IORING_FEAT_RW_CUR_POS`, Linux 5.6+).
    const CUR_POS_OFFSET: u64 = u64::MAX;

    /// Default per-thread submission queue depth (yields CQ depth = 256 by default).
    const RING_SQ_ENTRIES: u32 = 128;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub(super) struct IoUringSqe {
        pub opcode: u8,
        pub flags: u8,
        pub ioprio: u16,
        pub fd: i32,
        pub off: u64,
        pub addr: u64,
        pub len: u32,
        pub op_flags: u32,
        pub user_data: u64,
        pub buf_index: u16,
        pub personality: u16,
        pub splice_fd_in: i32,
        pub addr3: u64,
        pub _pad2: u64,
    }

    impl IoUringSqe {
        #[inline]
        const fn zeroed() -> Self {
            Self {
                opcode: 0,
                flags: 0,
                ioprio: 0,
                fd: 0,
                off: 0,
                addr: 0,
                len: 0,
                op_flags: 0,
                user_data: 0,
                buf_index: 0,
                personality: 0,
                splice_fd_in: 0,
                addr3: 0,
                _pad2: 0,
            }
        }

        #[inline]
        pub(super) const fn read(fd: RawFd, off: u64, addr: u64, len: u32, user_data: u64) -> Self {
            let mut sqe = Self::zeroed();
            sqe.opcode = IORING_OP_READ;
            sqe.fd = fd;
            sqe.off = off;
            sqe.addr = addr;
            sqe.len = len;
            sqe.user_data = user_data;
            sqe
        }

        #[inline]
        const fn write(
            fd: RawFd,
            off: u64,
            addr: u64,
            len: u32,
            flags: u8,
            user_data: u64,
        ) -> Self {
            let mut sqe = Self::zeroed();
            sqe.opcode = IORING_OP_WRITE;
            sqe.flags = flags;
            sqe.fd = fd;
            sqe.off = off;
            sqe.addr = addr;
            sqe.len = len;
            sqe.user_data = user_data;
            sqe
        }

        #[inline]
        const fn writev(
            fd: RawFd,
            off: u64,
            iov_addr: u64,
            iov_len: u32,
            flags: u8,
            user_data: u64,
        ) -> Self {
            let mut sqe = Self::zeroed();
            sqe.opcode = IORING_OP_WRITEV;
            sqe.flags = flags;
            sqe.fd = fd;
            sqe.off = off;
            sqe.addr = iov_addr;
            sqe.len = iov_len;
            sqe.user_data = user_data;
            sqe
        }

        #[inline]
        const fn fsync(fd: RawFd, fsync_flags: u32, flags: u8, user_data: u64) -> Self {
            let mut sqe = Self::zeroed();
            sqe.opcode = IORING_OP_FSYNC;
            sqe.flags = flags;
            sqe.fd = fd;
            sqe.op_flags = fsync_flags;
            sqe.user_data = user_data;
            sqe
        }

        #[inline]
        const fn fadvise(fd: RawFd, off: u64, len: u32, advice: u32, user_data: u64) -> Self {
            let mut sqe = Self::zeroed();
            sqe.opcode = IORING_OP_FADVISE;
            sqe.fd = fd;
            sqe.off = off;
            sqe.len = len;
            sqe.op_flags = advice;
            sqe.user_data = user_data;
            sqe
        }
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub(super) struct IoUringCqe {
        pub user_data: u64,
        pub res: i32,
        pub flags: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoSqringOffsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub flags: u32,
        pub dropped: u32,
        pub array: u32,
        pub resv1: u32,
        pub user_addr: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoCqringOffsets {
        pub head: u32,
        pub tail: u32,
        pub ring_mask: u32,
        pub ring_entries: u32,
        pub overflow: u32,
        pub cqes: u32,
        pub flags: u32,
        pub resv1: u32,
        pub user_addr: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub(super) struct IoUringParams {
        pub sq_entries: u32,
        pub cq_entries: u32,
        pub flags: u32,
        pub sq_thread_cpu: u32,
        pub sq_thread_idle: u32,
        pub features: u32,
        pub wq_fd: u32,
        pub resv: [u32; 3],
        pub sq_off: IoSqringOffsets,
        pub cq_off: IoCqringOffsets,
    }

    // Compile-time ABI assertions verified against <linux/io_uring.h> on x86_64 & aarch64.
    const _: () = {
        assert!(size_of::<IoUringSqe>() == 64);
        assert!(offset_of!(IoUringSqe, opcode) == 0);
        assert!(offset_of!(IoUringSqe, flags) == 1);
        assert!(offset_of!(IoUringSqe, ioprio) == 2);
        assert!(offset_of!(IoUringSqe, fd) == 4);
        assert!(offset_of!(IoUringSqe, off) == 8);
        assert!(offset_of!(IoUringSqe, addr) == 16);
        assert!(offset_of!(IoUringSqe, len) == 24);
        assert!(offset_of!(IoUringSqe, op_flags) == 28);
        assert!(offset_of!(IoUringSqe, user_data) == 32);
        assert!(offset_of!(IoUringSqe, buf_index) == 40);
        assert!(offset_of!(IoUringSqe, personality) == 42);
        assert!(offset_of!(IoUringSqe, splice_fd_in) == 44);
        assert!(offset_of!(IoUringSqe, addr3) == 48);
        assert!(offset_of!(IoUringSqe, _pad2) == 56);

        assert!(size_of::<IoUringCqe>() == 16);
        assert!(offset_of!(IoUringCqe, user_data) == 0);
        assert!(offset_of!(IoUringCqe, res) == 8);
        assert!(offset_of!(IoUringCqe, flags) == 12);

        assert!(size_of::<IoSqringOffsets>() == 40);
        assert!(offset_of!(IoSqringOffsets, head) == 0);
        assert!(offset_of!(IoSqringOffsets, tail) == 4);
        assert!(offset_of!(IoSqringOffsets, ring_mask) == 8);
        assert!(offset_of!(IoSqringOffsets, ring_entries) == 12);
        assert!(offset_of!(IoSqringOffsets, flags) == 16);
        assert!(offset_of!(IoSqringOffsets, dropped) == 20);
        assert!(offset_of!(IoSqringOffsets, array) == 24);
        assert!(offset_of!(IoSqringOffsets, resv1) == 28);
        assert!(offset_of!(IoSqringOffsets, user_addr) == 32);

        assert!(size_of::<IoCqringOffsets>() == 40);
        assert!(offset_of!(IoCqringOffsets, head) == 0);
        assert!(offset_of!(IoCqringOffsets, tail) == 4);
        assert!(offset_of!(IoCqringOffsets, ring_mask) == 8);
        assert!(offset_of!(IoCqringOffsets, ring_entries) == 12);
        assert!(offset_of!(IoCqringOffsets, overflow) == 16);
        assert!(offset_of!(IoCqringOffsets, cqes) == 20);
        assert!(offset_of!(IoCqringOffsets, flags) == 24);
        assert!(offset_of!(IoCqringOffsets, resv1) == 28);
        assert!(offset_of!(IoCqringOffsets, user_addr) == 32);

        assert!(size_of::<IoUringParams>() == 120);
        assert!(offset_of!(IoUringParams, sq_entries) == 0);
        assert!(offset_of!(IoUringParams, cq_entries) == 4);
        assert!(offset_of!(IoUringParams, flags) == 8);
        assert!(offset_of!(IoUringParams, sq_thread_cpu) == 12);
        assert!(offset_of!(IoUringParams, sq_thread_idle) == 16);
        assert!(offset_of!(IoUringParams, features) == 20);
        assert!(offset_of!(IoUringParams, wq_fd) == 24);
        assert!(offset_of!(IoUringParams, resv) == 28);
        assert!(offset_of!(IoUringParams, sq_off) == 40);
        assert!(offset_of!(IoUringParams, cq_off) == 80);
    };

    #[inline]
    unsafe fn raw_io_uring_setup(entries: u32, params: &mut IoUringParams) -> libc::c_long {
        // SAFETY: `SYS_io_uring_setup` takes `(unsigned entries, struct io_uring_params *p)` and
        // `params` is a valid, properly aligned 120-byte `IoUringParams`.
        unsafe {
            libc::syscall(
                SYS_IO_URING_SETUP,
                entries as libc::c_uint,
                params as *mut IoUringParams,
            )
        }
    }

    #[inline]
    unsafe fn raw_io_uring_enter(
        fd: RawFd,
        to_submit: u32,
        min_complete: u32,
        flags: u32,
    ) -> libc::c_long {
        // SAFETY: `SYS_io_uring_enter` takes `(fd, to_submit, min_complete, flags, sig, sz)`.
        // Passing null `sig` with size 0 is valid per `io_uring_enter(2)`.
        unsafe {
            libc::syscall(
                SYS_IO_URING_ENTER,
                fd as libc::c_uint,
                to_submit as libc::c_uint,
                min_complete as libc::c_uint,
                flags as libc::c_uint,
                ptr::null::<libc::sigset_t>(),
                0usize,
            )
        }
    }

    #[inline]
    pub(super) const fn pack_user_data(batch_id: u64, slot: u16) -> u64 {
        (batch_id << 16) | (slot as u64)
    }

    #[inline]
    const fn unpack_batch(user_data: u64) -> u64 {
        user_data >> 16
    }

    #[inline]
    const fn unpack_slot(user_data: u64) -> usize {
        (user_data & 0xffff) as usize
    }

    static PROBE_CACHE: OnceLock<Result<u32, String>> = OnceLock::new();

    pub(super) fn probe_kernel_cached() -> &'static Result<u32, String> {
        PROBE_CACHE.get_or_init(|| {
            let mut params = IoUringParams::default();
            // SAFETY: `params` is zero-initialized and valid for `io_uring_setup(8, &params)`.
            let ret = unsafe { raw_io_uring_setup(8, &mut params) };
            if ret < 0 {
                let err = io::Error::last_os_error();
                return Err(format!("io_uring_setup(8) failed: {err}"));
            }
            let fd = ret as RawFd;
            let features = params.features;

            // Verify Linux 5.6+ features required by our opcodes (`IORING_OP_READ`,
            // `IORING_OP_WRITE`, `IORING_OP_FADVISE`, and `off = u64::MAX` current-position R/W).
            if (features & IORING_FEAT_RW_CUR_POS) == 0 {
                // SAFETY: `fd` was returned by `io_uring_setup`.
                unsafe {
                    libc::close(fd);
                }
                return Err(format!(
                    "kernel io_uring missing IORING_FEAT_RW_CUR_POS (features={features:#x}; Linux 5.6+ required)"
                ));
            }

            // Probe `io_uring_enter(fd, 0, 0, 0)` so partial seccomp filters blocking `enter`
            // are caught once at startup instead of failing mid-I/O.
            let enter_res = loop {
                // SAFETY: `fd` is a valid io_uring fd; no SQEs or CQEs are referenced.
                let r = unsafe { raw_io_uring_enter(fd, 0, 0, 0) };
                if r >= 0 {
                    break Ok(());
                }
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                break Err(format!("io_uring_enter probe failed: {err}"));
            };

            // SAFETY: `fd` is owned solely by this probe and closed unconditionally.
            unsafe {
                libc::close(fd);
            }
            enter_res?;
            Ok(features)
        })
    }

    fn check_u32_offset(base_sz: usize, off: u32) -> io::Result<usize> {
        let off = off as usize;
        if !off.is_multiple_of(4) || off.checked_add(4).is_none_or(|end| end > base_sz) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "io_uring mmap ring offset out of bounds or misaligned",
            ));
        }
        Ok(off)
    }

    pub(super) struct SubmitNowaitError {
        pub err: io::Error,
        pub drained: bool,
    }

    pub(super) struct Ring {
        fd: RawFd,
        single_mmap: bool,
        sq_ring_ptr: *mut u8,
        sq_ring_sz: usize,
        cq_ring_ptr: *mut u8,
        cq_ring_sz: usize,
        sqes_ptr: *mut IoUringSqe,
        sqes_sz: usize,

        sq_head_ptr: *const AtomicU32,
        sq_tail_ptr: *const AtomicU32,
        sq_array: *mut u32,
        sq_mask: u32,
        sq_entries: usize,
        sq_tail: u32,

        cq_head_ptr: *const AtomicU32,
        cq_tail_ptr: *const AtomicU32,
        cqes: *const IoUringCqe,
        cq_mask: u32,
        cq_entries: usize,
        cq_head: u32,

        next_batch_id: u64,
        in_flight: usize,
        stashed: Vec<(u64, i32)>,
        broken: bool,
    }

    impl Ring {
        fn new() -> io::Result<Self> {
            const FLAG_TIERS: [u32; 3] = [
                IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_COOP_TASKRUN | IORING_SETUP_SUBMIT_ALL,
                IORING_SETUP_COOP_TASKRUN | IORING_SETUP_SUBMIT_ALL,
                0,
            ];

            let mut last_err = io::Error::from_raw_os_error(libc::EINVAL);
            let mut setup_ok: Option<(RawFd, IoUringParams)> = None;

            for (tier_idx, &flags) in FLAG_TIERS.iter().enumerate() {
                let mut params = IoUringParams {
                    flags,
                    ..IoUringParams::default()
                };
                // SAFETY: `params` is properly initialized and valid for `io_uring_setup`.
                let ret = unsafe { raw_io_uring_setup(RING_SQ_ENTRIES, &mut params) };
                if ret >= 0 {
                    setup_ok = Some((ret as RawFd, params));
                    break;
                }
                let err = io::Error::last_os_error();
                let errno = err.raw_os_error().unwrap_or(0);
                last_err = err;
                if errno == libc::EINVAL && tier_idx + 1 < FLAG_TIERS.len() {
                    continue;
                }
                break;
            }

            let (fd, params) = setup_ok.ok_or(last_err)?;

            let init_res = (|| -> io::Result<Self> {
                if (params.features & IORING_FEAT_RW_CUR_POS) == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "kernel io_uring missing IORING_FEAT_RW_CUR_POS",
                    ));
                }
                if params.sq_entries == 0
                    || !params.sq_entries.is_power_of_two()
                    || params.cq_entries == 0
                    || !params.cq_entries.is_power_of_two()
                    || (params.sq_entries as usize) < MAX_BATCH
                    || (params.cq_entries as usize) < MAX_BATCH
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid io_uring queue dimensions",
                    ));
                }

                let sq_entries = params.sq_entries as usize;
                let cq_entries = params.cq_entries as usize;

                let raw_sq_sz = (params.sq_off.array as usize)
                    .checked_add(sq_entries.checked_mul(size_of::<u32>()).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "sq ring size overflow")
                    })?)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "sq ring size overflow")
                    })?;
                let raw_cq_sz = (params.cq_off.cqes as usize)
                    .checked_add(cq_entries.checked_mul(size_of::<IoUringCqe>()).ok_or_else(
                        || io::Error::new(io::ErrorKind::InvalidData, "cq ring size overflow"),
                    )?)
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "cq ring size overflow")
                    })?;
                let sqes_sz = sq_entries
                    .checked_mul(size_of::<IoUringSqe>())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "sqes size overflow")
                    })?;

                let single_mmap = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
                let sq_ring_sz = if single_mmap {
                    raw_sq_sz.max(raw_cq_sz)
                } else {
                    raw_sq_sz
                };
                let cq_ring_sz = if single_mmap { sq_ring_sz } else { raw_cq_sz };

                // Validate all kernel-supplied ring offsets before mapping/dereferencing.
                let sq_head_off = check_u32_offset(sq_ring_sz, params.sq_off.head)?;
                let sq_tail_off = check_u32_offset(sq_ring_sz, params.sq_off.tail)?;
                let sq_mask_off = check_u32_offset(sq_ring_sz, params.sq_off.ring_mask)?;
                let sq_entries_off = check_u32_offset(sq_ring_sz, params.sq_off.ring_entries)?;
                let _ = check_u32_offset(sq_ring_sz, params.sq_off.flags)?;
                let _ = check_u32_offset(sq_ring_sz, params.sq_off.dropped)?;
                let sq_array_off = check_u32_offset(sq_ring_sz, params.sq_off.array)?;

                let cq_head_off = check_u32_offset(cq_ring_sz, params.cq_off.head)?;
                let cq_tail_off = check_u32_offset(cq_ring_sz, params.cq_off.tail)?;
                let cq_mask_off = check_u32_offset(cq_ring_sz, params.cq_off.ring_mask)?;
                let cq_entries_off = check_u32_offset(cq_ring_sz, params.cq_off.ring_entries)?;
                let _ = check_u32_offset(cq_ring_sz, params.cq_off.overflow)?;
                let cqes_off = params.cq_off.cqes as usize;
                if !cqes_off.is_multiple_of(core::mem::align_of::<IoUringCqe>())
                    || cqes_off
                        .checked_add(cq_entries * size_of::<IoUringCqe>())
                        .is_none_or(|end| end > cq_ring_sz)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "cqes offset out of bounds or misaligned",
                    ));
                }

                // SAFETY: Valid `io_uring` fd and kernel-specified `IORING_OFF_SQ_RING` offset.
                let sq_raw = unsafe {
                    libc::mmap(
                        ptr::null_mut(),
                        sq_ring_sz,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        fd,
                        IORING_OFF_SQ_RING,
                    )
                };
                if sq_raw == libc::MAP_FAILED {
                    return Err(io::Error::last_os_error());
                }
                let sq_ring_ptr = sq_raw.cast::<u8>();

                let cq_ring_ptr = if single_mmap {
                    sq_ring_ptr
                } else {
                    // SAFETY: Valid `io_uring` fd and `IORING_OFF_CQ_RING` offset.
                    let cq_raw = unsafe {
                        libc::mmap(
                            ptr::null_mut(),
                            cq_ring_sz,
                            libc::PROT_READ | libc::PROT_WRITE,
                            libc::MAP_SHARED | libc::MAP_POPULATE,
                            fd,
                            IORING_OFF_CQ_RING,
                        )
                    };
                    if cq_raw == libc::MAP_FAILED {
                        let err = io::Error::last_os_error();
                        // SAFETY: `sq_ring_ptr` was just mapped with `sq_ring_sz`.
                        unsafe {
                            libc::munmap(sq_ring_ptr.cast(), sq_ring_sz);
                        }
                        return Err(err);
                    }
                    cq_raw.cast::<u8>()
                };

                // SAFETY: Valid `io_uring` fd and `IORING_OFF_SQES` offset.
                let sqes_raw = unsafe {
                    libc::mmap(
                        ptr::null_mut(),
                        sqes_sz,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_SHARED | libc::MAP_POPULATE,
                        fd,
                        IORING_OFF_SQES,
                    )
                };
                if sqes_raw == libc::MAP_FAILED {
                    let err = io::Error::last_os_error();
                    // SAFETY: Both pointers were mapped above with their recorded sizes.
                    unsafe {
                        if !single_mmap {
                            libc::munmap(cq_ring_ptr.cast(), cq_ring_sz);
                        }
                        libc::munmap(sq_ring_ptr.cast(), sq_ring_sz);
                    }
                    return Err(err);
                }
                let sqes_ptr = sqes_raw.cast::<IoUringSqe>();

                // SAFETY: All offsets were checked for alignment and bounds within their mappings.
                let (sq_mask, sq_ring_entries, cq_mask, cq_ring_entries) = unsafe {
                    let sm = ptr::read(sq_ring_ptr.add(sq_mask_off).cast::<u32>());
                    let se = ptr::read(sq_ring_ptr.add(sq_entries_off).cast::<u32>()) as usize;
                    let cm = ptr::read(cq_ring_ptr.add(cq_mask_off).cast::<u32>());
                    let ce = ptr::read(cq_ring_ptr.add(cq_entries_off).cast::<u32>()) as usize;
                    (sm, se, cm, ce)
                };

                if sq_ring_entries != sq_entries
                    || cq_ring_entries != cq_entries
                    || (sq_mask as usize) != sq_entries - 1
                    || (cq_mask as usize) != cq_entries - 1
                {
                    // SAFETY: All regions were mapped above and are unmapped cleanly on error.
                    unsafe {
                        libc::munmap(sqes_ptr.cast(), sqes_sz);
                        if !single_mmap {
                            libc::munmap(cq_ring_ptr.cast(), cq_ring_sz);
                        }
                        libc::munmap(sq_ring_ptr.cast(), sq_ring_sz);
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "inconsistent io_uring ring mask/entries",
                    ));
                }

                // SAFETY: Offsets are 4-byte aligned and in-bounds within `sq_ring_ptr`/`cq_ring_ptr`.
                let sq_head_ptr = unsafe { sq_ring_ptr.add(sq_head_off).cast::<AtomicU32>() };
                let sq_tail_ptr = unsafe { sq_ring_ptr.add(sq_tail_off).cast::<AtomicU32>() };
                let sq_array = unsafe { sq_ring_ptr.add(sq_array_off).cast::<u32>() };
                let cq_head_ptr = unsafe { cq_ring_ptr.add(cq_head_off).cast::<AtomicU32>() };
                let cq_tail_ptr = unsafe { cq_ring_ptr.add(cq_tail_off).cast::<AtomicU32>() };
                let cqes = unsafe { cq_ring_ptr.add(cqes_off).cast::<IoUringCqe>() };

                // Initialize identity mapping in `sq_array[i] = i`.
                for i in 0..sq_entries {
                    // SAFETY: `sq_array` has `sq_entries` u32 elements within `sq_ring_sz`.
                    unsafe {
                        ptr::write(sq_array.add(i), i as u32);
                    }
                }

                // SAFETY: Atomic pointers are valid for the lifetime of the mmap.
                let sq_tail = unsafe { (*sq_tail_ptr).load(Ordering::Relaxed) };
                let cq_head = unsafe { (*cq_head_ptr).load(Ordering::Relaxed) };

                Ok(Self {
                    fd,
                    single_mmap,
                    sq_ring_ptr,
                    sq_ring_sz,
                    cq_ring_ptr,
                    cq_ring_sz,
                    sqes_ptr,
                    sqes_sz,
                    sq_head_ptr,
                    sq_tail_ptr,
                    sq_array,
                    sq_mask,
                    sq_entries,
                    sq_tail,
                    cq_head_ptr,
                    cq_tail_ptr,
                    cqes,
                    cq_mask,
                    cq_entries,
                    cq_head,
                    next_batch_id: 0,
                    in_flight: 0,
                    stashed: Vec::new(),
                    broken: false,
                })
            })();

            match init_res {
                Ok(ring) => Ok(ring),
                Err(err) => {
                    // SAFETY: `fd` was returned by `io_uring_setup` and not yet closed.
                    unsafe {
                        libc::close(fd);
                    }
                    Err(err)
                }
            }
        }

        #[inline]
        fn load_sq_head(&self) -> u32 {
            // SAFETY: `sq_head_ptr` points to kernel-mapped SQ ring head (`AtomicU32`, 4-byte aligned).
            // Acquire pairs with the kernel's Release update to `sq.head`.
            unsafe { (*self.sq_head_ptr).load(Ordering::Acquire) }
        }

        #[inline]
        fn store_sq_tail(&self, tail: u32) {
            // SAFETY: `sq_tail_ptr` points to kernel-mapped SQ ring tail (`AtomicU32`, 4-byte aligned).
            // Release ensures all SQE and `sq_array` writes are visible before the kernel observes `tail`.
            unsafe { (*self.sq_tail_ptr).store(tail, Ordering::Release) }
        }

        #[inline]
        fn load_cq_tail(&self) -> u32 {
            // SAFETY: `cq_tail_ptr` points to kernel-mapped CQ ring tail (`AtomicU32`, 4-byte aligned).
            // Acquire ensures all kernel writes to CQEs prior to `tail` are visible before reading.
            unsafe { (*self.cq_tail_ptr).load(Ordering::Acquire) }
        }

        #[inline]
        fn store_cq_head(&self, head: u32) {
            // SAFETY: `cq_head_ptr` points to kernel-mapped CQ ring head (`AtomicU32`, 4-byte aligned).
            // Release ensures all CQE reads complete before releasing slots back to the kernel.
            unsafe { (*self.cq_head_ptr).store(head, Ordering::Release) }
        }

        #[inline]
        pub(super) fn next_batch_id(&mut self) -> u64 {
            // 48-bit monotonic non-zero batch identifier (wraps after 2^48 - 1 batches).
            self.next_batch_id = (self.next_batch_id + 1) & 0x0000_ffff_ffff_ffff;
            if self.next_batch_id == 0 {
                self.next_batch_id = 1;
            }
            self.next_batch_id
        }

        #[inline]
        pub(super) fn available_cq_capacity(&self) -> usize {
            self.cq_entries
                .saturating_sub(self.in_flight)
                .min(self.sq_entries)
        }

        /// Non-blocking drain of any already-posted CQEs into `self.stashed`.
        pub(super) fn drain_ready_to_stash(&mut self) {
            let mut head = self.cq_head;
            let tail = self.load_cq_tail();
            if head == tail {
                return;
            }
            let mut popped = 0usize;
            while head != tail {
                let idx = (head & self.cq_mask) as usize;
                // SAFETY: `tail` was loaded with Acquire and `idx < self.cq_entries`.
                let cqe = unsafe { ptr::read(self.cqes.add(idx)) };
                head = head.wrapping_add(1);
                popped += 1;
                self.stashed.push((cqe.user_data, cqe.res));
            }
            self.cq_head = head;
            self.store_cq_head(head);
            self.in_flight = self.in_flight.saturating_sub(popped);
        }

        /// Ensures at least `needed` CQ slots are free so submitting `needed` SQEs can never
        /// overflow the CQ ring, even when async [`PipelinedRead`] ops are in-flight on this thread.
        fn ensure_cq_space(&mut self, needed: usize) -> io::Result<()> {
            debug_assert!(needed <= self.sq_entries && needed <= self.cq_entries);
            self.drain_ready_to_stash();
            while self.in_flight + needed > self.cq_entries {
                if self.in_flight == 0 {
                    break;
                }
                let need_free = (self.in_flight + needed - self.cq_entries)
                    .min(self.in_flight)
                    .max(1) as u32;
                STATS.enters.fetch_add(1, Ordering::Relaxed);
                // SAFETY: `need_free` already-submitted CQEs are guaranteed in-flight on `self.fd`.
                let ret =
                    unsafe { raw_io_uring_enter(self.fd, 0, need_free, IORING_ENTER_GETEVENTS) };
                if ret < 0 {
                    let err = io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    self.broken = true;
                    return Err(err);
                }
                self.drain_ready_to_stash();
            }
            Ok(())
        }

        /// Writes an SQE at relative offset `offset_in_batch` ahead of `self.sq_tail` without
        /// publishing `sq_tail` yet.
        #[inline]
        pub(super) fn push_sqe(&mut self, offset_in_batch: u32, sqe: IoUringSqe) {
            debug_assert!((offset_in_batch as usize) < self.sq_entries);
            let slot = self.sq_tail.wrapping_add(offset_in_batch);
            let idx = (slot & self.sq_mask) as usize;
            // SAFETY: `idx < self.sq_entries`, `self.sq_tail == sq_head` before each batch, and
            // `sq_tail` is published with Release ordering only after all SQEs in the batch are written.
            unsafe {
                ptr::write(self.sqes_ptr.add(idx), sqe);
                ptr::write(self.sq_array.add(idx), idx as u32);
            }
        }

        /// Publishes `k` pushed SQEs and submits them via a non-blocking `io_uring_enter(k, 0, 0)`.
        ///
        /// If `io_uring_enter` fails after consuming `0 <= consumed < k` SQEs, rolls back
        /// `sq_tail` to `sq_head` so NO unconsumed SQEs with dangling buffer pointers remain in the
        /// SQ ring, and drains all `consumed` CQEs before returning `Err` (reporting whether the
        /// rollback drain succeeded so the caller can leak an owned buffer if draining failed).
        pub(super) fn submit_batch_nowait(
            &mut self,
            batch_id: u64,
            k: usize,
        ) -> Result<usize, SubmitNowaitError> {
            debug_assert!(k > 0 && k <= self.sq_entries);
            let old_tail = self.sq_tail;
            let new_tail = old_tail.wrapping_add(k as u32);
            self.sq_tail = new_tail;
            self.store_sq_tail(new_tail);

            loop {
                let cur_head = self.load_sq_head();
                let pending = new_tail.wrapping_sub(cur_head);
                if pending == 0 {
                    break;
                }
                STATS.enters.fetch_add(1, Ordering::Relaxed);
                // SAFETY: `self.fd` is a live io_uring fd and `pending` SQEs were published with Release.
                let ret = unsafe { raw_io_uring_enter(self.fd, pending, 0, 0) };
                if ret >= 0 {
                    break;
                }
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    if self.load_sq_head() == old_tail {
                        continue;
                    }
                    break;
                }
                // Roll back any unconsumed SQEs so they are never submitted by a future call.
                let cur_head = self.load_sq_head();
                let consumed = cur_head.wrapping_sub(old_tail) as usize;
                self.sq_tail = cur_head;
                self.store_sq_tail(cur_head);
                self.in_flight += consumed;
                let drained = if consumed > 0 {
                    STATS
                        .submissions
                        .fetch_add(consumed as u64, Ordering::Relaxed);
                    self.wait_batch(batch_id, consumed, |_, _| {}).is_ok()
                } else {
                    true
                };
                return Err(SubmitNowaitError { err, drained });
            }

            let cur_head = self.load_sq_head();
            let consumed = cur_head.wrapping_sub(old_tail) as usize;
            if consumed < k {
                self.sq_tail = cur_head;
                self.store_sq_tail(cur_head);
            }
            self.in_flight += consumed;
            STATS
                .submissions
                .fetch_add(consumed as u64, Ordering::Relaxed);
            Ok(consumed)
        }

        /// Publishes `k` pushed SQEs, submits them AND waits for all `k` CQEs in ONE
        /// `io_uring_enter` syscall (retrying transparently on `EINTR` only when zero SQEs have
        /// been consumed so an `IOSQE_IO_LINK` chain can never be split across two enters).
        fn submit_and_wait_batch<F>(
            &mut self,
            batch_id: u64,
            k: usize,
            mut on_cqe: F,
        ) -> io::Result<()>
        where
            F: FnMut(usize, i32),
        {
            debug_assert!(k > 0 && k <= self.sq_entries);
            let old_tail = self.sq_tail;
            let new_tail = old_tail.wrapping_add(k as u32);
            self.sq_tail = new_tail;
            self.store_sq_tail(new_tail);

            loop {
                let cur_head = self.load_sq_head();
                let pending = new_tail.wrapping_sub(cur_head);
                if pending == 0 {
                    break;
                }
                STATS.enters.fetch_add(1, Ordering::Relaxed);
                // SAFETY: `pending` SQEs are published with Release; kernel will wait for `k` CQEs.
                let ret = unsafe {
                    raw_io_uring_enter(self.fd, pending, k as u32, IORING_ENTER_GETEVENTS)
                };
                if ret >= 0 {
                    // Never loop to submit a split tail in a second `io_uring_enter`: that would
                    // detach trailing SQEs from an `IOSQE_IO_LINK` chain.
                    break;
                }
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EINTR) {
                    // Only retry submission if zero SQEs were consumed; if any prefix SQEs were
                    // already consumed, break so an `IOSQE_IO_LINK` chain is never split.
                    if self.load_sq_head() == old_tail {
                        continue;
                    }
                    break;
                }
                // Roll back unconsumed SQEs and drain any consumed ones BEFORE returning error,
                // guaranteeing caller stack/heap buffers are no longer referenced by the kernel.
                let cur_head = self.load_sq_head();
                let consumed = cur_head.wrapping_sub(old_tail) as usize;
                self.sq_tail = cur_head;
                self.store_sq_tail(cur_head);
                self.in_flight += consumed;
                if consumed > 0 {
                    STATS
                        .submissions
                        .fetch_add(consumed as u64, Ordering::Relaxed);
                    let _ = self.wait_batch(batch_id, consumed, |_, _| {});
                }
                return Err(err);
            }

            let cur_head = self.load_sq_head();
            let consumed = cur_head.wrapping_sub(old_tail) as usize;
            if consumed < k {
                self.sq_tail = cur_head;
                self.store_sq_tail(cur_head);
            }
            self.in_flight += consumed;
            STATS
                .submissions
                .fetch_add(consumed as u64, Ordering::Relaxed);

            self.wait_batch(batch_id, consumed, &mut on_cqe)?;
            if consumed < k {
                return Err(io::Error::other("io_uring short SQE submission"));
            }
            Ok(())
        }

        fn pop_ready_cqes<F>(&mut self, batch_id: u64, on_cqe: &mut F) -> usize
        where
            F: FnMut(usize, i32),
        {
            let mut head = self.cq_head;
            let tail = self.load_cq_tail();
            if head == tail {
                return 0;
            }
            let mut matched = 0usize;
            let mut popped = 0usize;
            while head != tail {
                let idx = (head & self.cq_mask) as usize;
                // SAFETY: `tail` was loaded with Acquire and `idx < self.cq_entries`.
                let cqe = unsafe { ptr::read(self.cqes.add(idx)) };
                head = head.wrapping_add(1);
                popped += 1;
                if unpack_batch(cqe.user_data) == batch_id {
                    on_cqe(unpack_slot(cqe.user_data), cqe.res);
                    matched += 1;
                } else {
                    self.stashed.push((cqe.user_data, cqe.res));
                }
            }
            self.cq_head = head;
            self.store_cq_head(head);
            self.in_flight = self.in_flight.saturating_sub(popped);
            matched
        }

        /// Waits until `expected` CQEs carrying `batch_id` have been reaped.
        pub(super) fn wait_batch<F>(
            &mut self,
            batch_id: u64,
            expected: usize,
            mut on_cqe: F,
        ) -> io::Result<()>
        where
            F: FnMut(usize, i32),
        {
            if expected == 0 {
                return Ok(());
            }
            let mut collected = 0usize;

            if !self.stashed.is_empty() {
                let mut i = 0;
                while i < self.stashed.len() {
                    let (ud, res) = self.stashed[i];
                    if unpack_batch(ud) == batch_id {
                        self.stashed.swap_remove(i);
                        on_cqe(unpack_slot(ud), res);
                        collected += 1;
                    } else {
                        i += 1;
                    }
                }
            }

            while collected < expected {
                collected += self.pop_ready_cqes(batch_id, &mut on_cqe);
                if collected >= expected {
                    break;
                }
                if self.in_flight == 0 {
                    return Err(io::Error::other(
                        "io_uring in-flight counter exhausted before expected CQEs arrived",
                    ));
                }
                let remaining = (expected - collected).min(self.in_flight) as u32;
                STATS.enters.fetch_add(1, Ordering::Relaxed);
                // SAFETY: `remaining >= 1` CQEs are guaranteed in-flight on `self.fd`.
                let ret =
                    unsafe { raw_io_uring_enter(self.fd, 0, remaining, IORING_ENTER_GETEVENTS) };
                if ret < 0 {
                    let err = io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    self.broken = true;
                    return Err(err);
                }
            }

            Ok(())
        }
    }

    impl Drop for Ring {
        fn drop(&mut self) {
            // Drain any remaining in-flight CQEs BEFORE unmapping rings and closing the fd
            // (protects even against exotic TLS destructor ordering with PipelinedRead).
            while self.in_flight > 0 && !self.broken {
                self.drain_ready_to_stash();
                if self.in_flight == 0 {
                    break;
                }
                let want = (self.in_flight as u32).min(self.cq_entries as u32).max(1);
                // SAFETY: `self.fd` is still open and `want` CQEs are in-flight.
                let ret = unsafe { raw_io_uring_enter(self.fd, 0, want, IORING_ENTER_GETEVENTS) };
                if ret < 0 {
                    if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break;
                }
            }
            // SAFETY: Every pointer/size pair was returned by `mmap` in `Ring::new`, and
            // `cq_ring_ptr` is only unmapped separately when `!single_mmap`.
            unsafe {
                libc::munmap(self.sqes_ptr.cast(), self.sqes_sz);
                if !self.single_mmap {
                    libc::munmap(self.cq_ring_ptr.cast(), self.cq_ring_sz);
                }
                libc::munmap(self.sq_ring_ptr.cast(), self.sq_ring_sz);
                libc::close(self.fd);
            }
        }
    }

    enum RingSlot {
        Uninit,
        Ready(Ring),
        Failed,
    }

    thread_local! {
        static RING: RefCell<RingSlot> = const { RefCell::new(RingSlot::Uninit) };
    }

    /// Borrows the thread-local `Ring` (lazily initializing it). Returns `None` if setup fails
    /// (e.g., `RLIMIT_MEMLOCK` hit) or TLS is unavailable, signaling the caller to fall back to POSIX.
    pub(super) fn with_ring<R>(f: impl FnOnce(&mut Ring) -> R) -> Option<R> {
        RING.try_with(|cell| {
            let mut slot = cell.try_borrow_mut().ok()?;
            if let RingSlot::Ready(ring) = &*slot
                && ring.broken
            {
                *slot = RingSlot::Failed;
            }
            if matches!(*slot, RingSlot::Uninit) {
                match Ring::new() {
                    Ok(ring) => *slot = RingSlot::Ready(ring),
                    Err(err) => {
                        tracing::warn!(
                            %err,
                            "per-thread io_uring setup failed; falling back to POSIX on this thread"
                        );
                        *slot = RingSlot::Failed;
                    }
                }
            }
            match &mut *slot {
                RingSlot::Ready(ring) => Some(f(ring)),
                RingSlot::Failed | RingSlot::Uninit => None,
            }
        })
        .ok()
        .flatten()
    }

    /// Borrows an already-initialized thread-local `Ring` (used when reaping a `PipelinedRead`).
    pub(super) fn with_existing_ring<R>(
        f: impl FnOnce(&mut Ring) -> io::Result<R>,
    ) -> io::Result<R> {
        RING.try_with(|cell| {
            let mut slot = cell
                .try_borrow_mut()
                .map_err(|_| io::Error::other("io_uring thread-local ring busy"))?;
            match &mut *slot {
                RingSlot::Ready(ring) => f(ring),
                RingSlot::Failed | RingSlot::Uninit => {
                    Err(io::Error::other("io_uring thread-local ring unavailable"))
                }
            }
        })
        .map_err(|_| io::Error::other("io_uring thread-local storage destroyed"))?
    }

    /// Synchronous CQE drain invoked from `PipelinedRead::drop` / `take_slab` (never panics).
    /// Returns `true` ONLY when all `expected` CQEs were confirmed reaped.
    pub(super) fn drain_batch_on_drop(batch_id: u64, expected: usize) -> bool {
        RING.try_with(|cell| {
            if let Ok(mut slot) = cell.try_borrow_mut()
                && let RingSlot::Ready(ring) = &mut *slot
                && !ring.broken
            {
                return ring.wait_batch(batch_id, expected, |_, _| {}).is_ok();
            }
            false
        })
        .unwrap_or(false)
    }

    // -----------------------------------------------------------------------
    // Read operations
    // -----------------------------------------------------------------------

    pub(super) fn read_batch_single_fd(
        ring: &mut Ring,
        fd: RawFd,
        spans: &mut [ReadSpan<'_>],
    ) -> io::Result<()> {
        let mut wave_start = 0usize;
        while wave_start < spans.len() {
            let wave_end = (wave_start + MAX_BATCH).min(spans.len());
            let wave = &mut spans[wave_start..wave_end];
            read_wave(ring, wave.len(), |i| {
                (
                    fd,
                    wave[i].offset,
                    wave[i].buf.as_mut_ptr(),
                    wave[i].buf.len(),
                )
            })?;
            wave_start = wave_end;
        }
        Ok(())
    }

    pub(super) fn read_batch_multi_fd(
        ring: &mut Ring,
        spans: &mut [MultiReadSpan<'_>],
    ) -> io::Result<()> {
        let mut wave_start = 0usize;
        while wave_start < spans.len() {
            let wave_end = (wave_start + MAX_BATCH).min(spans.len());
            let wave = &mut spans[wave_start..wave_end];
            read_wave(ring, wave.len(), |i| {
                (
                    wave[i].file.as_raw_fd(),
                    wave[i].offset,
                    wave[i].buf.as_mut_ptr(),
                    wave[i].buf.len(),
                )
            })?;
            wave_start = wave_end;
        }
        Ok(())
    }

    fn read_wave(
        ring: &mut Ring,
        count: usize,
        mut describe: impl FnMut(usize) -> (RawFd, u64, *mut u8, usize),
    ) -> io::Result<()> {
        debug_assert!(count <= MAX_BATCH);
        let mut fds = [0 as RawFd; MAX_BATCH];
        let mut offsets = [0u64; MAX_BATCH];
        let mut ptrs = [ptr::null_mut::<u8>(); MAX_BATCH];
        let mut lens = [0usize; MAX_BATCH];
        let mut done = [0usize; MAX_BATCH];
        let mut active_slots = [0usize; MAX_BATCH];

        for i in 0..count {
            let (fd, off, p, len) = describe(i);
            fds[i] = fd;
            offsets[i] = off;
            ptrs[i] = p;
            lens[i] = len;
        }

        let mut total_ops = 0u64;
        let mut total_bytes = 0u64;

        loop {
            let mut active_len = 0usize;
            for i in 0..count {
                if done[i] < lens[i] {
                    active_slots[active_len] = i;
                    active_len += 1;
                }
            }
            if active_len == 0 {
                break;
            }

            ring.ensure_cq_space(active_len)?;
            let batch_id = ring.next_batch_id();
            for (slot_idx, &orig_idx) in active_slots[..active_len].iter().enumerate() {
                let rem = lens[orig_idx] - done[orig_idx];
                let chunk = rem.min(MAX_IO_CHUNK);
                // SAFETY: `done[orig_idx] + chunk <= lens[orig_idx]` and caller's mutable buffer
                // stays borrowed exclusively until `submit_and_wait_batch` finishes reaping all CQEs.
                let addr = unsafe { ptrs[orig_idx].add(done[orig_idx]) } as u64;
                let sqe = IoUringSqe::read(
                    fds[orig_idx],
                    offsets[orig_idx] + done[orig_idx] as u64,
                    addr,
                    chunk as u32,
                    pack_user_data(batch_id, slot_idx as u16),
                );
                ring.push_sqe(slot_idx as u32, sqe);
            }

            let mut first_err: Option<io::Error> = None;
            ring.submit_and_wait_batch(batch_id, active_len, |slot_idx, res| {
                let orig_idx = active_slots[slot_idx];
                if res < 0 {
                    let errno = -res;
                    if errno != libc::EINTR && errno != libc::EAGAIN {
                        if first_err.is_none() {
                            first_err = Some(io::Error::from_raw_os_error(errno));
                        }
                        done[orig_idx] = lens[orig_idx];
                    }
                } else if res == 0 {
                    if first_err.is_none() {
                        first_err = Some(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "unexpected EOF in io_uring read",
                        ));
                    }
                    done[orig_idx] = lens[orig_idx];
                } else {
                    let n = (res as usize).min(lens[orig_idx] - done[orig_idx]);
                    done[orig_idx] += n;
                    total_ops += 1;
                    total_bytes += n as u64;
                }
            })?;

            if let Some(err) = first_err {
                if total_ops > 0 {
                    STATS.read_ops.fetch_add(total_ops, Ordering::Relaxed);
                    STATS.read_bytes.fetch_add(total_bytes, Ordering::Relaxed);
                }
                return Err(err);
            }
        }

        if total_ops > 0 {
            STATS.read_ops.fetch_add(total_ops, Ordering::Relaxed);
            STATS.read_bytes.fetch_add(total_bytes, Ordering::Relaxed);
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Advisory fadvise batching
    // -----------------------------------------------------------------------

    pub(super) fn fadvise_willneed_ring(ring: &mut Ring, fd: RawFd, ranges: &[(u64, u64)]) {
        let mut pending_chunks: [(u64, u32); MAX_BATCH] = [(0, 0); MAX_BATCH];
        let mut count = 0usize;
        let mut total_ops = 0u64;

        let flush = |ring: &mut Ring, chunks: &[(u64, u32)], total_ops: &mut u64| {
            if chunks.is_empty() {
                return;
            }
            if ring.ensure_cq_space(chunks.len()).is_err() {
                return;
            }
            let batch_id = ring.next_batch_id();
            for (i, &(off, len)) in chunks.iter().enumerate() {
                let sqe = IoUringSqe::fadvise(
                    fd,
                    off,
                    len,
                    libc::POSIX_FADV_WILLNEED as u32,
                    pack_user_data(batch_id, i as u16),
                );
                ring.push_sqe(i as u32, sqe);
            }
            if ring
                .submit_and_wait_batch(batch_id, chunks.len(), |_, _| {})
                .is_ok()
            {
                *total_ops += chunks.len() as u64;
            }
        };

        for &(off, raw_len) in ranges {
            if raw_len == 0 || off > i64::MAX as u64 {
                continue;
            }
            let len = raw_len.min((i64::MAX as u64).saturating_sub(off));
            if len == 0 {
                continue;
            }
            if len > MAX_IO_CHUNK as u64 {
                // Delegate huge (> 2 GiB) ranges directly to a single `posix_fadvise` syscall
                // instead of splitting into thousands/billions of 32-bit `IORING_OP_FADVISE` SQEs.
                if let (Ok(c_off), Ok(c_len)) =
                    (libc::off_t::try_from(off), libc::off_t::try_from(len))
                {
                    // SAFETY: `fd` is a valid open file descriptor and `c_off`/`c_len` fit in `off_t`.
                    unsafe {
                        let _ = libc::posix_fadvise(fd, c_off, c_len, libc::POSIX_FADV_WILLNEED);
                    }
                }
                continue;
            }
            pending_chunks[count] = (off, len as u32);
            count += 1;
            if count == MAX_BATCH {
                flush(ring, &pending_chunks[..count], &mut total_ops);
                count = 0;
            }
        }

        if count > 0 {
            flush(ring, &pending_chunks[..count], &mut total_ops);
        }
        if total_ops > 0 {
            STATS.fadvise_ops.fetch_add(total_ops, Ordering::Relaxed);
        }
    }

    // -----------------------------------------------------------------------
    // Write & fsync primitives
    // -----------------------------------------------------------------------

    fn fsync_one_ring(ring: &mut Ring, fd: RawFd, fsync_flags: u32) -> io::Result<()> {
        loop {
            ring.ensure_cq_space(1)?;
            let batch_id = ring.next_batch_id();
            let sqe = IoUringSqe::fsync(fd, fsync_flags, 0, pack_user_data(batch_id, 0));
            ring.push_sqe(0, sqe);
            let mut res_out = 0i32;
            ring.submit_and_wait_batch(batch_id, 1, |_, res| {
                res_out = res;
            })?;
            if res_out == 0 {
                STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            let errno = -res_out;
            if errno == libc::EINTR || errno == libc::EAGAIN {
                continue;
            }
            return Err(io::Error::from_raw_os_error(errno));
        }
    }

    pub(super) fn write_all_and_sync_ring(
        ring: &mut Ring,
        fd: RawFd,
        data: &[u8],
        fdatasync: bool,
    ) -> io::Result<()> {
        if data.is_empty() {
            return if fdatasync {
                fsync_one_ring(ring, fd, IORING_FSYNC_DATASYNC)
            } else {
                Ok(())
            };
        }

        let mut written = 0usize;
        while written < data.len() {
            let rem = &data[written..];
            let chunk = rem.len().min(MAX_IO_CHUNK);
            let is_last = chunk == rem.len();
            let link_fsync = fdatasync && is_last;

            let sqe_count = if link_fsync { 2 } else { 1 };
            ring.ensure_cq_space(sqe_count)?;
            let batch_id = ring.next_batch_id();
            let sqe_flags = if link_fsync { IOSQE_IO_LINK } else { 0 };
            ring.push_sqe(
                0,
                IoUringSqe::write(
                    fd,
                    CUR_POS_OFFSET,
                    rem.as_ptr() as u64,
                    chunk as u32,
                    sqe_flags,
                    pack_user_data(batch_id, 0),
                ),
            );
            if link_fsync {
                ring.push_sqe(
                    1,
                    IoUringSqe::fsync(fd, IORING_FSYNC_DATASYNC, 0, pack_user_data(batch_id, 1)),
                );
            }

            let mut results = [0i32; 2];
            ring.submit_and_wait_batch(batch_id, sqe_count, |slot, res| {
                if slot < 2 {
                    results[slot] = res;
                }
            })?;

            let wres = results[0];
            if wres < 0 {
                let errno = -wres;
                if errno == libc::EINTR || errno == libc::EAGAIN {
                    continue;
                }
                return Err(io::Error::from_raw_os_error(errno));
            }
            if wres == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "io_uring write returned 0 bytes",
                ));
            }

            let n = (wres as usize).min(chunk);
            written += n;
            STATS.write_ops.fetch_add(1, Ordering::Relaxed);
            STATS.write_bytes.fetch_add(n as u64, Ordering::Relaxed);

            if link_fsync && n == chunk {
                let fres = results[1];
                if fres == 0 {
                    STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                let errno = -fres;
                if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
                    return fsync_one_ring(ring, fd, IORING_FSYNC_DATASYNC);
                }
                return Err(io::Error::from_raw_os_error(errno));
            }
            // If `n < chunk` (short write), linked fsync received -ECANCELED (or synced partial
            // data); loop continues to write remaining bytes and links a fresh fsync on completion.
        }

        Ok(())
    }

    pub(super) fn writev_all_and_sync_ring(
        ring: &mut Ring,
        fd: RawFd,
        header: &[u8],
        data: &[u8],
        fdatasync: bool,
    ) -> io::Result<()> {
        if header.is_empty() && data.is_empty() {
            return write_all_and_sync_ring(ring, fd, &[], fdatasync);
        }
        let mut h_off = 0usize;
        let mut d_off = 0usize;

        while h_off < header.len() || d_off < data.len() {
            if h_off >= header.len() {
                return write_all_and_sync_ring(ring, fd, &data[d_off..], fdatasync);
            }
            if d_off >= data.len() {
                return write_all_and_sync_ring(ring, fd, &header[h_off..], fdatasync);
            }

            let h_rem = &header[h_off..];
            let d_rem = &data[d_off..];
            let h_chunk = h_rem.len().min(MAX_IO_CHUNK);
            let d_chunk = d_rem.len().min(MAX_IO_CHUNK - h_chunk);
            let expected = h_chunk + d_chunk;
            let is_last = (h_off + h_chunk == header.len()) && (d_off + d_chunk == data.len());
            let link_fsync = fdatasync && is_last;

            let iovs = [
                libc::iovec {
                    iov_base: h_rem.as_ptr().cast_mut().cast(),
                    iov_len: h_chunk,
                },
                libc::iovec {
                    iov_base: d_rem.as_ptr().cast_mut().cast(),
                    iov_len: d_chunk,
                },
            ];
            let iov_cnt = if d_chunk > 0 { 2u32 } else { 1u32 };

            let sqe_count = if link_fsync { 2 } else { 1 };
            ring.ensure_cq_space(sqe_count)?;
            let batch_id = ring.next_batch_id();
            let sqe_flags = if link_fsync { IOSQE_IO_LINK } else { 0 };
            ring.push_sqe(
                0,
                IoUringSqe::writev(
                    fd,
                    CUR_POS_OFFSET,
                    iovs.as_ptr() as u64,
                    iov_cnt,
                    sqe_flags,
                    pack_user_data(batch_id, 0),
                ),
            );
            if link_fsync {
                ring.push_sqe(
                    1,
                    IoUringSqe::fsync(fd, IORING_FSYNC_DATASYNC, 0, pack_user_data(batch_id, 1)),
                );
            }

            let mut results = [0i32; 2];
            // `iovs` stays pinned on the stack until all CQEs are reaped inside `submit_and_wait_batch`.
            ring.submit_and_wait_batch(batch_id, sqe_count, |slot, res| {
                if slot < 2 {
                    results[slot] = res;
                }
            })?;

            let wres = results[0];
            if wres < 0 {
                let errno = -wres;
                if errno == libc::EINTR || errno == libc::EAGAIN {
                    continue;
                }
                return Err(io::Error::from_raw_os_error(errno));
            }
            if wres == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "io_uring writev returned 0 bytes",
                ));
            }

            let n = (wres as usize).min(expected);
            let h_adv = n.min(h_chunk);
            h_off += h_adv;
            d_off += n - h_adv;
            STATS.write_ops.fetch_add(1, Ordering::Relaxed);
            STATS.write_bytes.fetch_add(n as u64, Ordering::Relaxed);

            if link_fsync && n == expected {
                let fres = results[1];
                if fres == 0 {
                    STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                let errno = -fres;
                if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
                    return fsync_one_ring(ring, fd, IORING_FSYNC_DATASYNC);
                }
                return Err(io::Error::from_raw_os_error(errno));
            }
        }

        Ok(())
    }

    #[inline]
    pub(super) fn advance_pair<'a>(
        header: &'a [u8],
        data: &'a [u8],
        written: usize,
    ) -> (&'a [u8], &'a [u8]) {
        if written <= header.len() {
            (&header[written..], data)
        } else {
            (&[], &data[(written - header.len()).min(data.len())..])
        }
    }

    /// Outcome classifier for the 4-op linked chain
    /// `[WRITEV(defs), FSYNC(defs), WRITEV(wal), FSYNC(wal)]`, separated for exhaustive unit testing.
    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum DefsWalChainAction {
        /// All 4 ops completed cleanly.
        Complete,
        /// Nothing was written (transient EINTR/EAGAIN on op 0); retry full 4-op chain.
        RetryAll,
        /// Partial write on `defs` (`written < defs_total`): finish `defs` + fsync FIRST, then `wal` + fsync.
        FinishDefsThenWal {
            defs_written: usize,
        },
        /// `defs` fully written, `defs` fsync interrupted: finish `fdatasync(defs)` FIRST, then `wal` + fsync.
        FinishDefsSyncThenWal,
        /// `defs` fully written & durable; finish `wal` (starting from `wal_written`) + `fdatasync(wal)`.
        FinishWal {
            wal_written: usize,
        },
        /// `defs` durable and `wal` fully written; only `fdatasync(wal)` needs retry.
        FinishWalSync,
        /// Hard I/O failure (`errno` or `WriteZero`).
        Error(i32),
        WriteZero,
    }

    pub(super) fn classify_defs_wal_chain(
        results: [i32; 4],
        defs_total: usize,
        wal_total: usize,
    ) -> DefsWalChainAction {
        let [r0, r1, r2, r3] = results;

        // Op 0: WRITEV(defs)
        if r0 < 0 {
            let errno = -r0;
            return if errno == libc::EINTR || errno == libc::EAGAIN {
                DefsWalChainAction::RetryAll
            } else {
                DefsWalChainAction::Error(errno)
            };
        }
        if r0 == 0 {
            return DefsWalChainAction::WriteZero;
        }
        let d_written = (r0 as usize).min(defs_total);
        if d_written < defs_total {
            // Linux cancels linked ops 1..3 with -ECANCELED on short write.
            return DefsWalChainAction::FinishDefsThenWal {
                defs_written: d_written,
            };
        }

        // Op 1: FSYNC_DATASYNC(defs)
        if r1 < 0 {
            let errno = -r1;
            return if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
                DefsWalChainAction::FinishDefsSyncThenWal
            } else {
                DefsWalChainAction::Error(errno)
            };
        }

        // Op 2: WRITEV(wal) — defs is now durable!
        if r2 < 0 {
            let errno = -r2;
            return if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
                DefsWalChainAction::FinishWal { wal_written: 0 }
            } else {
                DefsWalChainAction::Error(errno)
            };
        }
        if r2 == 0 {
            return DefsWalChainAction::WriteZero;
        }
        let w_written = (r2 as usize).min(wal_total);
        if w_written < wal_total {
            return DefsWalChainAction::FinishWal {
                wal_written: w_written,
            };
        }

        // Op 3: FSYNC_DATASYNC(wal)
        if r3 == 0 {
            return DefsWalChainAction::Complete;
        }
        let errno = -r3;
        if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
            DefsWalChainAction::FinishWalSync
        } else {
            DefsWalChainAction::Error(errno)
        }
    }

    fn build_iovec_pair(header: &[u8], data: &[u8]) -> ([libc::iovec; 2], u32) {
        let mut iovs = [
            libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            },
            libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            },
        ];
        let mut n = 0usize;
        if !header.is_empty() {
            iovs[n] = libc::iovec {
                iov_base: header.as_ptr().cast_mut().cast(),
                iov_len: header.len(),
            };
            n += 1;
        }
        if !data.is_empty() {
            iovs[n] = libc::iovec {
                iov_base: data.as_ptr().cast_mut().cast(),
                iov_len: data.len(),
            };
            n += 1;
        }
        (iovs, n as u32)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn write_defs_then_wal_synced_ring(
        ring: &mut Ring,
        defs_fd: RawFd,
        defs_header: &[u8],
        defs_data: &[u8],
        wal_fd: RawFd,
        wal_header: &[u8],
        wal_data: &[u8],
    ) -> io::Result<()> {
        let defs_total = defs_header.len() + defs_data.len();
        let wal_total = wal_header.len() + wal_data.len();
        let (defs_iov, defs_cnt) = build_iovec_pair(defs_header, defs_data);
        let (wal_iov, wal_cnt) = build_iovec_pair(wal_header, wal_data);

        loop {
            ring.ensure_cq_space(4)?;
            let batch_id = ring.next_batch_id();
            ring.push_sqe(
                0,
                IoUringSqe::writev(
                    defs_fd,
                    CUR_POS_OFFSET,
                    defs_iov.as_ptr() as u64,
                    defs_cnt,
                    IOSQE_IO_LINK,
                    pack_user_data(batch_id, 0),
                ),
            );
            ring.push_sqe(
                1,
                IoUringSqe::fsync(
                    defs_fd,
                    IORING_FSYNC_DATASYNC,
                    IOSQE_IO_LINK,
                    pack_user_data(batch_id, 1),
                ),
            );
            ring.push_sqe(
                2,
                IoUringSqe::writev(
                    wal_fd,
                    CUR_POS_OFFSET,
                    wal_iov.as_ptr() as u64,
                    wal_cnt,
                    IOSQE_IO_LINK,
                    pack_user_data(batch_id, 2),
                ),
            );
            ring.push_sqe(
                3,
                IoUringSqe::fsync(
                    wal_fd,
                    IORING_FSYNC_DATASYNC,
                    0,
                    pack_user_data(batch_id, 3),
                ),
            );

            let mut results = [0i32; 4];
            // Both `defs_iov` and `wal_iov` stay alive on the stack until all 4 CQEs are reaped.
            ring.submit_and_wait_batch(batch_id, 4, |slot, res| {
                if slot < 4 {
                    results[slot] = res;
                }
            })?;

            // Record completed ops/bytes before classifying recovery actions.
            let defs_ok = results[0] > 0 && (results[0] as usize) == defs_total;
            if results[0] > 0 {
                let n = (results[0] as usize).min(defs_total);
                STATS.write_ops.fetch_add(1, Ordering::Relaxed);
                STATS.write_bytes.fetch_add(n as u64, Ordering::Relaxed);
            }
            if defs_ok && results[1] == 0 {
                STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
            }
            let wal_ok = results[2] > 0 && (results[2] as usize) == wal_total;
            if defs_ok && results[1] == 0 && results[2] > 0 {
                let n = (results[2] as usize).min(wal_total);
                STATS.write_ops.fetch_add(1, Ordering::Relaxed);
                STATS.write_bytes.fetch_add(n as u64, Ordering::Relaxed);
            }
            if defs_ok && results[1] == 0 && wal_ok && results[3] == 0 {
                STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
            }

            match classify_defs_wal_chain(results, defs_total, wal_total) {
                DefsWalChainAction::Complete => return Ok(()),
                DefsWalChainAction::RetryAll => continue,
                DefsWalChainAction::FinishDefsThenWal { defs_written } => {
                    let (rem_dh, rem_dd) = advance_pair(defs_header, defs_data, defs_written);
                    writev_all_and_sync_ring(ring, defs_fd, rem_dh, rem_dd, true)?;
                    return writev_all_and_sync_ring(ring, wal_fd, wal_header, wal_data, true);
                }
                DefsWalChainAction::FinishDefsSyncThenWal => {
                    fsync_one_ring(ring, defs_fd, IORING_FSYNC_DATASYNC)?;
                    return writev_all_and_sync_ring(ring, wal_fd, wal_header, wal_data, true);
                }
                DefsWalChainAction::FinishWal { wal_written } => {
                    let (rem_wh, rem_wd) = advance_pair(wal_header, wal_data, wal_written);
                    return writev_all_and_sync_ring(ring, wal_fd, rem_wh, rem_wd, true);
                }
                DefsWalChainAction::FinishWalSync => {
                    return fsync_one_ring(ring, wal_fd, IORING_FSYNC_DATASYNC);
                }
                DefsWalChainAction::Error(errno) => {
                    return Err(io::Error::from_raw_os_error(errno));
                }
                DefsWalChainAction::WriteZero => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "io_uring linked writev returned 0 bytes",
                    ));
                }
            }
        }
    }

    pub(super) fn fdatasync_ordered_pair_ring(
        ring: &mut Ring,
        first_fd: RawFd,
        second_fd: RawFd,
    ) -> io::Result<()> {
        loop {
            ring.ensure_cq_space(2)?;
            let batch_id = ring.next_batch_id();
            ring.push_sqe(
                0,
                IoUringSqe::fsync(
                    first_fd,
                    IORING_FSYNC_DATASYNC,
                    IOSQE_IO_LINK,
                    pack_user_data(batch_id, 0),
                ),
            );
            ring.push_sqe(
                1,
                IoUringSqe::fsync(
                    second_fd,
                    IORING_FSYNC_DATASYNC,
                    0,
                    pack_user_data(batch_id, 1),
                ),
            );

            let mut results = [0i32; 2];
            ring.submit_and_wait_batch(batch_id, 2, |slot, res| {
                if slot < 2 {
                    results[slot] = res;
                }
            })?;

            if results[0] < 0 {
                let errno = -results[0];
                if errno == libc::EINTR || errno == libc::EAGAIN {
                    continue;
                }
                return Err(io::Error::from_raw_os_error(errno));
            }
            STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);

            if results[1] == 0 {
                STATS.fsync_ops.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            let errno = -results[1];
            if errno == libc::EINTR || errno == libc::EAGAIN || errno == libc::ECANCELED {
                return fsync_one_ring(ring, second_fd, IORING_FSYNC_DATASYNC);
            }
            return Err(io::Error::from_raw_os_error(errno));
        }
    }

    pub(super) fn fsync_batch_ring(
        ring: &mut Ring,
        files: &[&File],
        datasync: bool,
    ) -> io::Result<()> {
        let fsync_flags = if datasync { IORING_FSYNC_DATASYNC } else { 0 };
        let mut wave_start = 0usize;
        while wave_start < files.len() {
            let wave_end = (wave_start + MAX_BATCH).min(files.len());
            let wave = &files[wave_start..wave_end];
            let mut pending = [true; MAX_BATCH];
            let mut active = [0usize; MAX_BATCH];
            let mut completed_ops = 0u64;

            loop {
                let mut active_len = 0usize;
                for (i, is_pending) in pending[..wave.len()].iter().enumerate() {
                    if *is_pending {
                        active[active_len] = i;
                        active_len += 1;
                    }
                }
                if active_len == 0 {
                    break;
                }

                ring.ensure_cq_space(active_len)?;
                let batch_id = ring.next_batch_id();
                for (slot_idx, &orig_idx) in active[..active_len].iter().enumerate() {
                    ring.push_sqe(
                        slot_idx as u32,
                        IoUringSqe::fsync(
                            wave[orig_idx].as_raw_fd(),
                            fsync_flags,
                            0,
                            pack_user_data(batch_id, slot_idx as u16),
                        ),
                    );
                }

                let mut first_err: Option<io::Error> = None;
                ring.submit_and_wait_batch(batch_id, active_len, |slot_idx, res| {
                    let orig_idx = active[slot_idx];
                    if res == 0 {
                        pending[orig_idx] = false;
                        completed_ops += 1;
                    } else {
                        let errno = -res;
                        if errno != libc::EINTR && errno != libc::EAGAIN {
                            pending[orig_idx] = false;
                            if first_err.is_none() {
                                first_err = Some(io::Error::from_raw_os_error(errno));
                            }
                        }
                    }
                })?;

                if let Some(err) = first_err {
                    if completed_ops > 0 {
                        STATS.fsync_ops.fetch_add(completed_ops, Ordering::Relaxed);
                    }
                    return Err(err);
                }
            }

            if completed_ops > 0 {
                STATS.fsync_ops.fetch_add(completed_ops, Ordering::Relaxed);
            }
            wave_start = wave_end;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::RwLock;
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;

    /// Serializes tests that switch process-wide `IoEngine` mode (`write`) vs tests that expect
    /// active `io_uring` (`read`), eliminating flakes under multi-threaded `cargo test`.
    static ENGINE_TEST_LOCK: RwLock<()> = RwLock::new(());
    static TEST_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempFile {
        path: PathBuf,
    }

    impl TempFile {
        fn new(prefix: &str) -> Self {
            let seq = TEST_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let dir = std::env::temp_dir();
            let path = dir.join(format!("zm_io_uring_test_{prefix}_{pid}_{seq}.bin"));
            Self { path }
        }

        fn create_with_bytes(prefix: &str, data: &[u8]) -> (Self, File) {
            let tf = Self::new(prefix);
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tf.path)
                .expect("create temp test file");
            f.write_all(data).expect("populate test file");
            f.flush().expect("flush test file");
            f.seek(SeekFrom::Start(0)).expect("rewind test file");
            (tf, f)
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    struct EngineGuard {
        prev: IoEngine,
    }

    impl EngineGuard {
        fn set(engine: IoEngine) -> Result<Self, String> {
            let prev = mode();
            configure(engine)?;
            Ok(Self { prev })
        }
    }

    impl Drop for EngineGuard {
        fn drop(&mut self) {
            let _ = configure(self.prev);
        }
    }

    fn make_pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 5) ^ (seed as usize)) & 0xff) as u8)
            .collect()
    }

    #[test]
    fn engine_enum_display_fromstr_and_serde() {
        assert_eq!(IoEngine::default(), IoEngine::Auto);
        for (e, s) in [
            (IoEngine::Auto, "auto"),
            (IoEngine::Uring, "uring"),
            (IoEngine::Posix, "posix"),
        ] {
            assert_eq!(e.to_string(), s);
            assert_eq!(IoEngine::from_str(s).unwrap(), e);
            assert_eq!(IoEngine::from_str(&s.to_uppercase()).unwrap(), e);
        }
        assert_eq!(IoEngine::from_str("io_uring").unwrap(), IoEngine::Uring);
        assert_eq!(IoEngine::from_str("io-uring").unwrap(), IoEngine::Uring);
        assert!(IoEngine::from_str("bogus").is_err());

        assert_eq!(parse_env_engine(None), IoEngine::Auto);
        assert_eq!(parse_env_engine(Some("")), IoEngine::Auto);
        assert_eq!(parse_env_engine(Some("posix")), IoEngine::Posix);
        assert_eq!(parse_env_engine(Some("uring")), IoEngine::Uring);
        assert_eq!(parse_env_engine(Some("invalid")), IoEngine::Auto);

        // Verify lowercase serde deserialization + aliases directly with zero extra crates.
        use serde::de::IntoDeserializer;
        for (raw, expected) in [
            ("auto", IoEngine::Auto),
            ("uring", IoEngine::Uring),
            ("io_uring", IoEngine::Uring),
            ("io-uring", IoEngine::Uring),
            ("posix", IoEngine::Posix),
        ] {
            let de: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
                raw.into_deserializer();
            assert_eq!(IoEngine::deserialize(de).unwrap(), expected);
        }
        let bad_de: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
            "unknown".into_deserializer();
        assert!(IoEngine::deserialize(bad_de).is_err());
    }

    #[test]
    fn probe_and_mode_switching_parity() {
        let _lock = ENGINE_TEST_LOCK.write();
        let prev = mode();

        // Posix always succeeds and disables io_uring.
        configure(IoEngine::Posix).unwrap();
        assert_eq!(mode(), IoEngine::Posix);
        assert!(!is_active());
        assert!(!metrics().enabled);

        // Auto always succeeds (enables io_uring on Linux 5.6+ with io_uring allowed).
        configure(IoEngine::Auto).unwrap();
        assert_eq!(mode(), IoEngine::Auto);

        #[cfg(target_os = "linux")]
        {
            assert!(
                is_active(),
                "expected Linux io_uring to be active in OrbStack Linux"
            );
            configure(IoEngine::Uring).unwrap();
            assert_eq!(mode(), IoEngine::Uring);
            assert!(is_active());
            assert!(metrics().enabled);
        }

        #[cfg(not(target_os = "linux"))]
        {
            assert!(!is_active());
            assert!(configure(IoEngine::Uring).is_err());
        }

        let _ = configure(prev);
    }

    #[test]
    fn read_batch_sizes_and_eof_uring_vs_posix() {
        let _lock = ENGINE_TEST_LOCK.write();
        let data = make_pattern(512 * 1024, 0x5a);
        let (_tf, file) = TempFile::create_with_bytes("read_batch", &data);

        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();
            for &count in &[1usize, 16, 128, 300] {
                let mut bufs: Vec<Vec<u8>> =
                    (0..count).map(|i| vec![0u8; 64 + (i % 19) * 37]).collect();
                let offsets: Vec<u64> = (0..count)
                    .map(|i| ((i * 1531) % (data.len() - 1024)) as u64)
                    .collect();
                let mut spans: Vec<ReadSpan<'_>> = bufs
                    .iter_mut()
                    .enumerate()
                    .map(|(i, b)| ReadSpan {
                        offset: offsets[i],
                        buf: b.as_mut_slice(),
                    })
                    .collect();

                read_batch(&file, &mut spans).unwrap();
                for (i, b) in bufs.iter().enumerate() {
                    let off = offsets[i] as usize;
                    assert_eq!(
                        b.as_slice(),
                        &data[off..off + b.len()],
                        "mismatch for engine={engine} count={count} idx={i}"
                    );
                }
            }

            // Out-of-bounds / EOF error handling
            let mut oob = vec![0u8; 64];
            let err = read_batch(
                &file,
                &mut [ReadSpan {
                    offset: data.len() as u64 - 16,
                    buf: &mut oob,
                }],
            )
            .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

            // Invalid huge offset (must never collide with io_uring CUR_POS u64::MAX)
            let mut small = [0u8; 4];
            let err = read_batch(
                &file,
                &mut [ReadSpan {
                    offset: u64::MAX,
                    buf: &mut small,
                }],
            )
            .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
        }
    }

    #[test]
    fn read_batch_multi_four_files_single_enter() {
        let _lock = ENGINE_TEST_LOCK.write();
        let payloads: Vec<Vec<u8>> = (0..4)
            .map(|k| make_pattern(32 * 1024, (k as u8 + 1) * 17))
            .collect();
        let files: Vec<(TempFile, File)> = payloads
            .iter()
            .enumerate()
            .map(|(k, p)| TempFile::create_with_bytes(&format!("multi_{k}"), p))
            .collect();

        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();
            let before = metrics();
            let mut out = [
                vec![0u8; 4096],
                vec![0u8; 2048],
                vec![0u8; 8192],
                vec![0u8; 1024],
            ];
            let offs = [123u64, 4096, 10_000, 30_000];
            let (b0, rest) = out.split_at_mut(1);
            let (b1, rest) = rest.split_at_mut(1);
            let (b2, b3) = rest.split_at_mut(1);
            let mut spans = [
                MultiReadSpan {
                    file: &files[0].1,
                    offset: offs[0],
                    buf: &mut b0[0],
                },
                MultiReadSpan {
                    file: &files[1].1,
                    offset: offs[1],
                    buf: &mut b1[0],
                },
                MultiReadSpan {
                    file: &files[2].1,
                    offset: offs[2],
                    buf: &mut b2[0],
                },
                MultiReadSpan {
                    file: &files[3].1,
                    offset: offs[3],
                    buf: &mut b3[0],
                },
            ];
            read_batch_multi(&mut spans).unwrap();

            for k in 0..4 {
                let off = offs[k] as usize;
                assert_eq!(out[k].as_slice(), &payloads[k][off..off + out[k].len()]);
            }
            if engine == IoEngine::Uring {
                let after = metrics();
                assert_eq!(after.enters - before.enters, 1);
                assert_eq!(after.submissions - before.submissions, 4);
                assert_eq!(after.read_ops - before.read_ops, 4);
                assert_eq!(
                    after.read_bytes - before.read_bytes,
                    (4096 + 2048 + 8192 + 1024) as u64
                );
            }
        }
    }

    #[test]
    fn pipelined_read_double_buffer_and_tail_waves() {
        let _lock = ENGINE_TEST_LOCK.write();
        let data = make_pattern(1024 * 1024, 0x33);
        let (_tf, file) = TempFile::create_with_bytes("pipelined", &data);

        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();

            // Multi-wave double-buffering with two reusable slabs, including waves > 64 spans
            // and concurrent fadvise interleaved while reads are in-flight.
            let waves: Vec<Vec<OwnedReadPlan>> = (0..4)
                .map(|w| {
                    let n = if w == 2 { 90 } else { 32 };
                    (0..n)
                        .map(|i| OwnedReadPlan {
                            offset: (((w * 97 + i * 2311) % (data.len() - 4096)) as u64),
                            len: if i == 5 { 0 } else { 256 + (i % 7) * 128 },
                        })
                        .collect()
                })
                .collect();

            let mut slab_a = Vec::new();
            let mut slab_b = Vec::new();
            let mut inflight =
                Some(submit_reads(&file, &waves[0], std::mem::take(&mut slab_a)).unwrap());
            if engine == IoEngine::Uring {
                assert_eq!(inflight.as_ref().unwrap().in_flight(), 31); // 1 zero-length plan skipped
            }

            for w in 0..waves.len() {
                // Interleave advisory fadvise on the SAME thread while `inflight` is active!
                fadvise_willneed_batch(&file, &[(0, 4096), (65536, 8192)]);

                // Start next wave overlapping with reaping current wave!
                let next_inflight = if w + 1 < waves.len() {
                    Some(submit_reads(&file, &waves[w + 1], std::mem::take(&mut slab_b)).unwrap())
                } else {
                    None
                };

                // Simulate CPU work overlapping kernel I/O.
                let mut acc = 0u64;
                for x in 0..1000u64 {
                    acc = acc.wrapping_add(x.wrapping_mul(3));
                }
                assert!(acc > 0);

                let completed = inflight.take().unwrap().finish().unwrap();
                assert_eq!(completed.len(), waves[w].len());
                for (i, plan) in waves[w].iter().enumerate() {
                    let off = plan.offset as usize;
                    assert_eq!(completed.slice(i), &data[off..off + plan.len]);
                }

                // Recycle slab back for the wave after next.
                slab_a = completed.into_slab();
                std::mem::swap(&mut slab_a, &mut slab_b);
                inflight = next_inflight;
            }

            // EOF error on PipelinedRead must cleanly drain and return UnexpectedEof.
            let eof_pr = submit_reads(
                &file,
                &[OwnedReadPlan {
                    offset: data.len() as u64 - 8,
                    len: 32,
                }],
                Vec::new(),
            )
            .unwrap();
            let err = eof_pr.finish().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[test]
    fn pipelined_read_drop_while_in_flight_stress() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();

        let data = make_pattern(512 * 1024, 0x77);
        let (_tf, file) = TempFile::create_with_bytes("drop_stress", &data);
        let plans: Vec<OwnedReadPlan> = (0..64)
            .map(|i| OwnedReadPlan {
                offset: (i * 4096) as u64,
                len: 4096,
            })
            .collect();

        // Submit 64 reads and immediately drop without calling finish(), 100x.
        for iter in 0..100 {
            let pr = submit_reads(&file, &plans, Vec::new()).unwrap();
            #[cfg(target_os = "linux")]
            assert_eq!(pr.in_flight(), 64);
            if iter % 2 == 0 {
                drop(pr);
            } else {
                let recycled = pr.take_slab();
                assert_eq!(recycled.len(), 64 * 4096);
            }
        }

        // Verify the ring is completely spotless and next ops return exact bytes.
        let completed = submit_reads(&file, &plans, Vec::new())
            .unwrap()
            .finish()
            .unwrap();
        for (i, plan) in plans.iter().enumerate() {
            let off = plan.offset as usize;
            assert_eq!(completed.slice(i), &data[off..off + plan.len]);
        }
    }

    #[test]
    fn write_and_writev_append_and_normal_files() {
        let _lock = ENGINE_TEST_LOCK.write();
        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();

            // 1. O_APPEND file (including after seeking to 0, mimicking Journal recovery -> append!)
            let tf_app = TempFile::new("append");
            let mut app = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_app.path)
                .unwrap();
            write_all_and_sync(&app, b"first-", false).unwrap();
            app.seek(SeekFrom::Start(0)).unwrap();

            let before_ws = metrics();
            write_all_and_sync(&app, b"second-", true).unwrap();
            if engine == IoEngine::Uring {
                let after_ws = metrics();
                assert_eq!(after_ws.enters - before_ws.enters, 1);
                assert_eq!(after_ws.submissions - before_ws.submissions, 2);
                assert_eq!(after_ws.write_ops - before_ws.write_ops, 1);
                assert_eq!(after_ws.write_bytes - before_ws.write_bytes, 7);
                assert_eq!(after_ws.fsync_ops - before_ws.fsync_ops, 1);
            }

            app.seek(SeekFrom::Start(0)).unwrap();
            let before_wvs = metrics();
            writev_all_and_sync(&app, b"HDR:", b"payload!", true).unwrap();
            if engine == IoEngine::Uring {
                let after_wvs = metrics();
                assert_eq!(after_wvs.enters - before_wvs.enters, 1);
                assert_eq!(after_wvs.submissions - before_wvs.submissions, 2);
                assert_eq!(after_wvs.write_ops - before_wvs.write_ops, 1);
                assert_eq!(after_wvs.write_bytes - before_wvs.write_bytes, 12);
                assert_eq!(after_wvs.fsync_ops - before_wvs.fsync_ops, 1);
            }

            writev_all_and_sync(&app, b"", b"tail", false).unwrap();
            writev_all_and_sync(&app, b"end", b"", true).unwrap();

            let mut got = Vec::new();
            app.seek(SeekFrom::Start(0)).unwrap();
            app.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"first-second-HDR:payload!tailend");

            // 2. Normal O_RDWR (non-O_APPEND) file
            let tf_rw = TempFile::new("normal_rw");
            let mut rw = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tf_rw.path)
                .unwrap();
            write_all_and_sync(&rw, b"alpha-", true).unwrap();
            assert_eq!(rw.stream_position().unwrap(), 6);
            writev_all_and_sync(&rw, b"beta-", b"gamma", true).unwrap();
            assert_eq!(rw.stream_position().unwrap(), 16);

            // Overwrite mid-file after explicit seek to verify current-pos semantics.
            rw.seek(SeekFrom::Start(6)).unwrap();
            write_all_and_sync(&rw, b"BETA!", false).unwrap();
            assert_eq!(rw.stream_position().unwrap(), 11);

            let mut got_rw = Vec::new();
            rw.seek(SeekFrom::Start(0)).unwrap();
            rw.read_to_end(&mut got_rw).unwrap();
            assert_eq!(got_rw, b"alpha-BETA!gamma");
        }
    }

    #[test]
    fn write_defs_then_wal_synced_happy_path_and_link_cancellation() {
        let _lock = ENGINE_TEST_LOCK.write();
        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();

            // Happy path on O_APPEND files (exact Journal configuration).
            let tf_defs = TempFile::new("defs");
            let tf_wal = TempFile::new("wal");
            let mut defs = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_defs.path)
                .unwrap();
            let mut wal = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_wal.path)
                .unwrap();

            let before = metrics();
            write_defs_then_wal_synced(
                &defs,
                b"DEFS_HDR|",
                b"series_def_1",
                &wal,
                b"WAL_HDR|",
                b"points_batch_1",
            )
            .unwrap();

            if engine == IoEngine::Uring {
                let after = metrics();
                assert_eq!(
                    after.enters - before.enters,
                    1,
                    "4-op chain must use 1 enter"
                );
                assert_eq!(after.submissions - before.submissions, 4);
                assert_eq!(after.write_ops - before.write_ops, 2);
                assert_eq!(after.fsync_ops - before.fsync_ops, 2);
                assert_eq!(
                    after.write_bytes - before.write_bytes,
                    (b"DEFS_HDR|".len()
                        + b"series_def_1".len()
                        + b"WAL_HDR|".len()
                        + b"points_batch_1".len()) as u64
                );
            }

            let mut got_defs = Vec::new();
            defs.seek(SeekFrom::Start(0)).unwrap();
            defs.read_to_end(&mut got_defs).unwrap();
            assert_eq!(got_defs, b"DEFS_HDR|series_def_1");

            let mut got_wal = Vec::new();
            wal.seek(SeekFrom::Start(0)).unwrap();
            wal.read_to_end(&mut got_wal).unwrap();
            assert_eq!(got_wal, b"WAL_HDR|points_batch_1");

            // Failure ordering invariant: if `defs` write fails (read-only fd), `wal` MUST NOT
            // be written (canceled via IOSQE_IO_LINK with -ECANCELED on io_uring).
            let (tf_ro, ro_defs_rw) = TempFile::create_with_bytes("ro_defs", b"init");
            drop(ro_defs_rw);
            let ro_defs = OpenOptions::new().read(true).open(&tf_ro.path).unwrap();
            let tf_wal2 = TempFile::new("wal_unwritten");
            let wal2 = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_wal2.path)
                .unwrap();

            let err = write_defs_then_wal_synced(
                &ro_defs,
                b"DH",
                b"DD",
                &wal2,
                b"WH",
                b"SHOULD_NOT_WRITE",
            )
            .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(libc::EBADF));
            assert_eq!(
                wal2.metadata().unwrap().len(),
                0,
                "WAL must remain untouched when defs write fails ({engine})"
            );
        }
    }

    #[test]
    fn fdatasync_ordered_pair_and_batch_syncs_and_fadvise() {
        let _lock = ENGINE_TEST_LOCK.write();
        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };

        for &engine in engines {
            let _g = EngineGuard::set(engine).unwrap();
            let files: Vec<(TempFile, File)> = (0..5)
                .map(|i| TempFile::create_with_bytes(&format!("sync_{i}"), b"durable_payload"))
                .collect();
            let refs: Vec<&File> = files.iter().map(|(_, f)| f).collect();

            let before = metrics();
            fdatasync_ordered_pair(refs[0], refs[1]).unwrap();
            fdatasync_batch(&refs).unwrap();
            fsync_batch(&refs).unwrap();
            fadvise_willneed_batch(refs[0], &[(0, 8), (8, 7), (0, 0)]);

            if engine == IoEngine::Uring {
                let after = metrics();
                // ordered_pair: 1 enter, 2 fsyncs
                // fdatasync_batch(5): 1 enter, 5 fsyncs
                // fsync_batch(5): 1 enter, 5 fsyncs
                // fadvise_willneed_batch(2 non-zero): 1 enter, 2 fadvise
                assert_eq!(after.enters - before.enters, 4);
                assert_eq!(after.submissions - before.submissions, 2 + 5 + 5 + 2);
                assert!(after.submissions >= after.enters);
                assert_eq!(after.fsync_ops - before.fsync_ops, 2 + 5 + 5);
                assert_eq!(after.fadvise_ops - before.fadvise_ops, 2);
            }
        }
    }

    #[test]
    fn multithreaded_ring_isolation_and_teardown() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();

        let threads: Vec<_> = (0..8)
            .map(|tid| {
                std::thread::spawn(move || {
                    let payload = make_pattern(64 * 1024, tid as u8 + 1);
                    let (_tf, mut f) = TempFile::create_with_bytes(&format!("mt_{tid}"), &payload);
                    let mut out = vec![0u8; 4096];
                    read_batch(
                        &f,
                        &mut [ReadSpan {
                            offset: 4096,
                            buf: &mut out,
                        }],
                    )
                    .unwrap();
                    assert_eq!(out.as_slice(), &payload[4096..8192]);

                    let pr = submit_reads(
                        &f,
                        &[
                            OwnedReadPlan {
                                offset: 0,
                                len: 1024,
                            },
                            OwnedReadPlan {
                                offset: 8192,
                                len: 2048,
                            },
                        ],
                        Vec::new(),
                    )
                    .unwrap();
                    let done = pr.finish().unwrap();
                    assert_eq!(done.slice(0), &payload[0..1024]);
                    assert_eq!(done.slice(1), &payload[8192..10240]);

                    f.seek(SeekFrom::End(0)).unwrap();
                    writev_all_and_sync(&f, b"MT:", b"done", true).unwrap();
                    fdatasync_ordered_pair(&f, &f).unwrap();
                })
            })
            .collect();

        for t in threads {
            t.join().expect("worker thread panicked");
        }
    }

    #[test]
    fn cq_saturation_out_of_order_reap_and_large_fadvise() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();

        let data = make_pattern(512 * 1024, 0x91);
        let (_tf, file) = TempFile::create_with_bytes("cq_sat", &data);

        // Stack 5 overlapping PipelinedRead handles of 64 reads each (320 > CQ depth 256!)
        // to exercise available_cq_capacity() saturation, ensure_cq_space(), and CQE stashing.
        let mut handles = Vec::new();
        let mut expected_plans = Vec::new();
        for wave in 0..5usize {
            let plans: Vec<OwnedReadPlan> = (0..64usize)
                .map(|i| OwnedReadPlan {
                    offset: (((wave * 64 + i) * 1024) % (data.len() - 1024)) as u64,
                    len: 512,
                })
                .collect();
            let pr = submit_reads(&file, &plans, Vec::new()).unwrap();
            handles.push(pr);
            expected_plans.push(plans);
        }

        // Interleave a synchronous read_batch + >64-range fadvise while CQ ring is saturated!
        let mut sync_buf_a = vec![0u8; 2048];
        let mut sync_buf_empty = Vec::new();
        let mut sync_buf_b = vec![0u8; 1024];
        read_batch(
            &file,
            &mut [
                ReadSpan {
                    offset: 128,
                    buf: &mut sync_buf_a,
                },
                ReadSpan {
                    offset: 0,
                    buf: &mut sync_buf_empty,
                },
                ReadSpan {
                    offset: 8192,
                    buf: &mut sync_buf_b,
                },
            ],
        )
        .unwrap();
        assert_eq!(sync_buf_a.as_slice(), &data[128..128 + 2048]);
        assert_eq!(sync_buf_b.as_slice(), &data[8192..8192 + 1024]);

        let fadvise_ranges: Vec<(u64, u64)> = (0..130u64).map(|i| (i * 2048, 2048)).collect();
        fadvise_willneed_batch(&file, &fadvise_ranges);
        // Huge range (> u32::MAX) must return immediately via single posix_fadvise without spinning.
        fadvise_willneed_batch(&file, &[(0, u64::MAX)]);

        // Reap all 5 overlapping handles in REVERSE order!
        for (pr, plans) in handles.into_iter().zip(expected_plans).rev() {
            let completed = pr.finish().unwrap();
            assert_eq!(completed.len(), plans.len());
            for (i, plan) in plans.iter().enumerate() {
                let off = plan.offset as usize;
                assert_eq!(completed.slice(i), &data[off..off + plan.len]);
            }
        }
    }

    #[test]
    fn pipelined_read_panic_unwind_drains_cleanly() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();

        let data = make_pattern(512 * 1024, 0xc3);
        let (_tf, file) = TempFile::create_with_bytes("panic_unwind", &data);
        let plans: Vec<OwnedReadPlan> = (0..64)
            .map(|i| OwnedReadPlan {
                offset: (i * 4096) as u64,
                len: 4096,
            })
            .collect();

        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let pr = submit_reads(&file, &plans, Vec::new()).unwrap();
            #[cfg(target_os = "linux")]
            assert_eq!(pr.in_flight(), 64);
            let _hold = pr;
            panic!("simulated caller panic while 64 io_uring reads are in-flight");
        }));
        assert!(caught.is_err());

        // Subsequent reads on the same thread must see a completely clean ring and exact bytes.
        let mut check_buf = vec![0u8; 8192];
        read_batch(
            &file,
            &mut [ReadSpan {
                offset: 16_384,
                buf: &mut check_buf,
            }],
        )
        .unwrap();
        assert_eq!(check_buf.as_slice(), &data[16_384..16_384 + 8192]);

        let completed = submit_reads(&file, &plans, Vec::new())
            .unwrap()
            .finish()
            .unwrap();
        for (i, plan) in plans.iter().enumerate() {
            let off = plan.offset as usize;
            assert_eq!(completed.slice(i), &data[off..off + plan.len]);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn defs_wal_chain_recovery_classifier_exhaustiveness() {
        use linux::{DefsWalChainAction, advance_pair, classify_defs_wal_chain};

        assert_eq!(
            classify_defs_wal_chain([10, 0, 20, 0], 10, 20),
            DefsWalChainAction::Complete
        );
        assert_eq!(
            classify_defs_wal_chain(
                [
                    -libc::EINTR,
                    -libc::ECANCELED,
                    -libc::ECANCELED,
                    -libc::ECANCELED
                ],
                10,
                20
            ),
            DefsWalChainAction::RetryAll
        );
        assert_eq!(
            classify_defs_wal_chain(
                [
                    -libc::EIO,
                    -libc::ECANCELED,
                    -libc::ECANCELED,
                    -libc::ECANCELED
                ],
                10,
                20
            ),
            DefsWalChainAction::Error(libc::EIO)
        );
        assert_eq!(
            classify_defs_wal_chain(
                [0, -libc::ECANCELED, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            DefsWalChainAction::WriteZero
        );
        assert_eq!(
            classify_defs_wal_chain(
                [4, -libc::ECANCELED, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            DefsWalChainAction::FinishDefsThenWal { defs_written: 4 }
        );
        assert_eq!(
            classify_defs_wal_chain(
                [10, -libc::EINTR, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            DefsWalChainAction::FinishDefsSyncThenWal
        );
        assert_eq!(
            classify_defs_wal_chain([10, -libc::EIO, -libc::ECANCELED, -libc::ECANCELED], 10, 20),
            DefsWalChainAction::Error(libc::EIO)
        );
        assert_eq!(
            classify_defs_wal_chain([10, 0, -libc::EINTR, -libc::ECANCELED], 10, 20),
            DefsWalChainAction::FinishWal { wal_written: 0 }
        );
        assert_eq!(
            classify_defs_wal_chain([10, 0, 7, -libc::ECANCELED], 10, 20),
            DefsWalChainAction::FinishWal { wal_written: 7 }
        );
        assert_eq!(
            classify_defs_wal_chain([10, 0, 20, -libc::EINTR], 10, 20),
            DefsWalChainAction::FinishWalSync
        );
        assert_eq!(
            classify_defs_wal_chain([10, 0, 20, -libc::EIO], 10, 20),
            DefsWalChainAction::Error(libc::EIO)
        );

        assert_eq!(
            advance_pair(b"abcd", b"12345", 0),
            (&b"abcd"[..], &b"12345"[..])
        );
        assert_eq!(
            advance_pair(b"abcd", b"12345", 2),
            (&b"cd"[..], &b"12345"[..])
        );
        assert_eq!(
            advance_pair(b"abcd", b"12345", 4),
            (&b""[..], &b"12345"[..])
        );
        assert_eq!(advance_pair(b"abcd", b"12345", 6), (&b""[..], &b"345"[..]));
        assert_eq!(advance_pair(b"abcd", b"12345", 9), (&b""[..], &b""[..]));
    }
}

//! Pure-`libc` native Linux `io_uring` I/O engine with graceful POSIX fallback.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::io::{self, IoSlice, Write};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::{fmt, fs::File, marker::PhantomData, mem, str::FromStr};

#[cfg(target_os = "linux")]
const MAX_IO_CHUNK: usize = 0x7fff_f000;
#[cfg(target_os = "linux")]
const MAX_BATCH: usize = 64;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IoEngine {
    #[default]
    Auto,
    #[serde(alias = "io_uring", alias = "io-uring")]
    Uring,
    Posix,
}
impl fmt::Display for IoEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(["auto", "uring", "posix"][*self as usize])
    }
}
impl FromStr for IoEngine {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "uring" | "io_uring" | "io-uring" => Ok(Self::Uring),
            "posix" => Ok(Self::Posix),
            o => Err(format!(
                "invalid io_engine {o:?}; expected: auto, uring, posix"
            )),
        }
    }
}

macro_rules! define_stats {
    ($($f:ident),+ $(,)?) => {
        #[derive(Debug, Default)]
        pub struct IoUringStats { $(pub $f: AtomicU64,)+ }
        #[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub struct IoUringMetrics { pub enabled: bool, $(pub $f: u64,)+ }
        impl IoUringStats {
            pub fn snapshot(&self) -> IoUringMetrics {
                IoUringMetrics { enabled: is_active(), $($f: self.$f.load(Ordering::Relaxed),)+ }
            }
        }
        static STATS: IoUringStats = IoUringStats { $($f: AtomicU64::new(0),)+ };
    };
}
define_stats! { submissions, enters, read_ops, read_bytes, write_ops, write_bytes, fsync_ops, fadvise_ops, fallbacks }

static ACTIVE: AtomicU8 = AtomicU8::new(0);
static ENGINE: Mutex<Option<IoEngine>> = Mutex::new(None);
pub fn stats() -> &'static IoUringStats {
    &STATS
}
pub fn metrics() -> IoUringMetrics {
    STATS.snapshot()
}
fn bump(a: &AtomicU64, n: u64) {
    if n > 0 {
        a.fetch_add(n, Ordering::Relaxed);
    }
}
fn parse_env_engine(raw: Option<&str>) -> IoEngine {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => IoEngine::Auto,
        Some(s) => IoEngine::from_str(s).unwrap_or_else(|err| {
            tracing::warn!(env = "ZM_IO_ENGINE", value = %s, %err, "invalid ZM_IO_ENGINE; using auto");
            IoEngine::Auto
        }),
    }
}
fn env_engine() -> IoEngine {
    parse_env_engine(std::env::var("ZM_IO_ENGINE").ok().as_deref())
}
fn resolve_engine(engine: IoEngine, strict: bool) -> Result<bool, String> {
    #[cfg(target_os = "linux")]
    let probed = linux::probe_kernel_cached().as_ref().map(|_| ());
    #[cfg(not(target_os = "linux"))]
    let probed: Result<(), String> = Err("io_uring is only supported on Linux".to_owned());
    let active = match (engine, probed) {
        (IoEngine::Posix, _) => false,
        (_, Ok(())) => true,
        (IoEngine::Uring, Err(r)) if strict => return Err(r.clone()),
        (_, Err(r)) => {
            tracing::info!(engine = %engine, reason = %r, "falling back to POSIX");
            false
        }
    };
    ACTIVE.store(1 + u8::from(active), Ordering::Release);
    Ok(active)
}
pub fn configure(engine: IoEngine) -> Result<(), String> {
    let mut g = ENGINE.lock();
    resolve_engine(engine, true)?;
    *g = Some(engine);
    Ok(())
}
pub fn mode() -> IoEngine {
    ENGINE.lock().unwrap_or_else(env_engine)
}
pub fn is_active() -> bool {
    let s = ACTIVE.load(Ordering::Relaxed);
    if s != 0 {
        return s == 2;
    }
    let g = ENGINE.lock();
    match ACTIVE.load(Ordering::Acquire) {
        0 => resolve_engine(g.unwrap_or_else(env_engine), false).unwrap_or(false),
        s => s == 2,
    }
}
#[cfg(target_os = "linux")]
fn raw_fd(f: &File) -> std::os::fd::RawFd {
    std::os::fd::AsRawFd::as_raw_fd(f)
}
fn pos_ok(off: u64, len: usize) -> io::Result<()> {
    let m = i64::MAX as u64;
    if off <= m && off.checked_add(len as u64).is_some_and(|e| e <= m) {
        return Ok(());
    }
    Err(io::Error::from_raw_os_error(libc::EINVAL))
}

macro_rules! io_dispatch {
    ($uring:expr, $posix:expr) => {{
        #[cfg(target_os = "linux")]
        if is_active() {
            if let Some(res) = linux::borrow_ring(true, $uring) {
                return res;
            }
            bump(&STATS.fallbacks, 1);
        }
        $posix
    }};
}

pub struct ReadSpan<'a> {
    pub offset: u64,
    pub buf: &'a mut [u8],
}
pub struct MultiReadSpan<'a> {
    pub file: &'a File,
    pub offset: u64,
    pub buf: &'a mut [u8],
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnedReadPlan {
    pub offset: u64,
    pub len: usize,
}
#[derive(Debug)]
pub struct CompletedReads {
    pub slab: Vec<u8>,
    pub slices: Vec<(usize, usize)>,
}
impl CompletedReads {
    pub fn slice(&self, i: usize) -> &[u8] {
        let (s, l) = self.slices[i];
        &self.slab[s..s + l]
    }
    pub fn len(&self) -> usize {
        self.slices.len()
    }
    pub fn is_empty(&self) -> bool {
        self.slices.is_empty()
    }
    pub fn into_slab(self) -> Vec<u8> {
        self.slab
    }
}

/// Drop-safe, thread-bound handle to in-flight asynchronous positional reads backed by an owned slab.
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
    spans: Vec<(u64, usize, usize)>,
    #[cfg(target_os = "linux")]
    inflight: Option<(u64, Vec<usize>)>,
    _not_send: PhantomData<*mut ()>,
}
impl<'a> PipelinedRead<'a> {
    pub fn in_flight(&self) -> usize {
        #[cfg(target_os = "linux")]
        return self.inflight.as_ref().map_or(0, |x| x.1.len());
        #[cfg(not(target_os = "linux"))]
        0
    }
    pub fn finish(mut self) -> io::Result<CompletedReads> {
        let mut done = vec![0usize; self.spans.len()];
        #[cfg(target_os = "linux")]
        if let Some((bid, sub)) = self.inflight.take() {
            let (mut ferr, mut st) = (None, (0u64, 0u64));
            let res = linux::borrow_ring(false, |r| {
                r.reap(Some(bid), sub.len(), false, true, &mut |s, res| {
                    if let Some(&i) = sub.get(s) {
                        linux::apply_read(res, self.spans[i].2, &mut done[i], &mut ferr, &mut st);
                    }
                })
            })
            .unwrap_or_else(|| Err(io::Error::other("io_uring unavailable")));
            bump(&STATS.read_ops, st.0);
            bump(&STATS.read_bytes, st.1);
            if let Err(e) = res {
                mem::forget(mem::take(&mut self.slab));
                return Err(e);
            }
            if let Some(e) = ferr {
                return Err(e);
            }
        }
        let (mut rs, mut cur, mut tail) = (Vec::new(), 0, self.slab.as_mut_slice());
        for (&(off, soff, len), &d) in self.spans.iter().zip(&done) {
            if d < len {
                let (buf, rest) = tail.split_at_mut(soff + d - cur).1.split_at_mut(len - d);
                rs.push(ReadSpan {
                    offset: off + d as u64,
                    buf,
                });
                (cur, tail) = (soff + len, rest);
            }
        }
        if !rs.is_empty() {
            read_batch(self.file, &mut rs)?;
        }
        let slices = self.spans.iter().map(|&(_, s, l)| (s, l)).collect();
        Ok(CompletedReads {
            slab: mem::take(&mut self.slab),
            slices,
        })
    }
    pub fn take_slab(mut self) -> Vec<u8> {
        self.drain();
        mem::take(&mut self.slab)
    }
    fn drain(&mut self) {
        #[cfg(target_os = "linux")]
        if let Some((bid, sub)) = self.inflight.take()
            && !linux::borrow_ring(false, |r| {
                r.reap(Some(bid), sub.len(), false, true, &mut |_, _| {})
                    .is_ok()
            })
            .unwrap_or(false)
        {
            mem::forget(mem::take(&mut self.slab));
        }
    }
}
impl Drop for PipelinedRead<'_> {
    fn drop(&mut self) {
        self.drain();
    }
}
pub fn submit_reads<'a>(
    file: &'a File,
    plans: &[OwnedReadPlan],
    mut slab: Vec<u8>,
) -> io::Result<PipelinedRead<'a>> {
    let (mut total, mut spans) = (0usize, Vec::with_capacity(plans.len()));
    for p in plans {
        pos_ok(p.offset, p.len)?;
        total = total
            .checked_add(p.len)
            .ok_or(io::ErrorKind::InvalidInput)?;
        spans.push((p.offset, total - p.len, p.len));
    }
    slab.resize(total, 0);
    let mut pr = PipelinedRead {
        file,
        slab,
        spans,
        #[cfg(target_os = "linux")]
        inflight: None,
        _not_send: PhantomData,
    };
    #[cfg(target_os = "linux")]
    if is_active() && total > 0 {
        let ptr = pr.slab.as_mut_ptr();
        match linux::borrow_ring(true, |r| r.submit_reads(raw_fd(file), ptr, &pr.spans)) {
            Some(Ok(sub)) => pr.inflight = sub,
            Some(Err((err, dr))) => {
                if !dr {
                    mem::forget(mem::take(&mut pr.slab));
                }
                return Err(err);
            }
            None => bump(&STATS.fallbacks, 1),
        }
    }
    Ok(pr)
}
pub fn read_batch(file: &File, spans: &mut [ReadSpan<'_>]) -> io::Result<()> {
    let mut m: SmallVec<[_; 32]> = spans
        .iter_mut()
        .map(|s| MultiReadSpan {
            file,
            offset: s.offset,
            buf: s.buf,
        })
        .collect();
    read_batch_multi(&mut m)
}
pub fn read_batch_multi(spans: &mut [MultiReadSpan<'_>]) -> io::Result<()> {
    spans
        .iter()
        .try_for_each(|s| pos_ok(s.offset, s.buf.len()))?;
    if spans.is_empty() {
        return Ok(());
    }
    io_dispatch!(
        |r| r.read_spans(spans),
        spans
            .iter_mut()
            .filter(|s| !s.buf.is_empty())
            .try_for_each(|s| {
                #[cfg(unix)]
                return std::os::unix::fs::FileExt::read_exact_at(s.file, s.buf, s.offset);
                #[cfg(not(unix))]
                Err(io::ErrorKind::Unsupported.into())
            })
    )
}
pub fn fadvise_willneed_batch(file: &File, ranges: &[(u64, u64)]) {
    #[cfg(target_os = "linux")]
    if !ranges.is_empty() {
        io_dispatch!(|r| r.fadvise(raw_fd(file), ranges), {
            let fd = raw_fd(file);
            ranges
                .iter()
                .for_each(|&(o, l)| posix_fadvise_one(fd, o, l));
        });
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, ranges);
}
pub fn write_all_and_sync(file: &File, data: &[u8], fdatasync: bool) -> io::Result<()> {
    writev_all_and_sync(file, data, &[], fdatasync)
}
pub fn writev_all_and_sync(file: &File, h: &[u8], d: &[u8], sync: bool) -> io::Result<()> {
    if h.is_empty() && d.is_empty() && !sync {
        return Ok(());
    }
    io_dispatch!(
        |r| r.write_parts(raw_fd(file), h, d, sync),
        posix_writev(file, h, d, sync)
    )
}
pub fn write_defs_then_wal_synced(
    defs: &File,
    dh: &[u8],
    dd: &[u8],
    wal: &File,
    wh: &[u8],
    wd: &[u8],
) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if (1..=MAX_IO_CHUNK).contains(&dh.len().saturating_add(dd.len()))
        && (1..=MAX_IO_CHUNK).contains(&wh.len().saturating_add(wd.len()))
    {
        return io_dispatch!(
            |r| r.write_defs_then_wal((raw_fd(defs), dh, dd), (raw_fd(wal), wh, wd)),
            posix_writev(defs, dh, dd, true).and_then(|()| posix_writev(wal, wh, wd, true))
        );
    }
    writev_all_and_sync(defs, dh, dd, true)?;
    writev_all_and_sync(wal, wh, wd, true)
}
pub fn fdatasync_ordered_pair(a: &File, b: &File) -> io::Result<()> {
    fsync_files(&[a, b], true, true)
}
pub fn fdatasync_batch(files: &[&File]) -> io::Result<()> {
    fsync_files(files, true, false)
}
pub fn fsync_batch(files: &[&File]) -> io::Result<()> {
    fsync_files(files, false, false)
}
fn fsync_files(files: &[&File], ds: bool, linked: bool) -> io::Result<()> {
    if files.is_empty() {
        return Ok(());
    }
    io_dispatch!(
        |r| {
            let fds: SmallVec<[_; 32]> = files.iter().map(|f| raw_fd(f)).collect();
            r.fsync(&fds, ds, linked)
        },
        files
            .iter()
            .try_for_each(|f| if ds { f.sync_data() } else { f.sync_all() })
    )
}
#[cfg(target_os = "linux")]
fn posix_fadvise_one(fd: std::os::fd::RawFd, off: u64, len: u64) {
    let cl = len.min((libc::off_t::MAX as u64).saturating_sub(off));
    if let (Ok(o), Ok(l)) = (libc::off_t::try_from(off), libc::off_t::try_from(cl))
        && l > 0
    {
        unsafe { libc::posix_fadvise(fd, o, l, libc::POSIX_FADV_WILLNEED) };
    }
}
fn posix_writev(mut file: &File, h: &[u8], d: &[u8], sync: bool) -> io::Result<()> {
    let mut iovs = [IoSlice::new(h), IoSlice::new(d)];
    let mut parts = &mut iovs[..];
    while !parts.is_empty() {
        if parts[0].is_empty() {
            parts = &mut parts[1..];
            continue;
        }
        match file.write_vectored(parts) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "write 0")),
            Ok(n) => IoSlice::advance_slices(&mut parts, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    if sync {
        file.sync_data()?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use core::mem::{align_of, offset_of, size_of};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::{cell::RefCell, ptr, sync::OnceLock, sync::atomic::AtomicU32};

    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    const _: () = assert!(
        libc::SYS_io_uring_setup == 425
            && libc::SYS_io_uring_enter == 426
            && libc::SYS_io_uring_register == 427
    );
    const TIERS: [u32; 3] = [(1 << 12) | (1 << 8) | (1 << 7), (1 << 8) | (1 << 7), 0];

    macro_rules! c_abi {
        ($($(#[$a:meta])* struct $n:ident { $($f:ident: $t:ty),* $(,)? })*) => {
            $($(#[$a])* #[repr(C)] struct $n { $($f: $t),* })*
        };
    }
    c_abi! {
        #[derive(Clone, Copy, Default)]
        struct Sqe { op: u8, flg: u8, _io: u16, fd: i32, off: u64, addr: u64, len: u32, opf: u32, ud: u64, _t: [u64; 3] }
        #[derive(Clone, Copy)]
        struct Cqe { ud: u64, res: i32, _f: u32 }
        #[derive(Clone, Copy, Default)]
        struct Offs { head: u32, tail: u32, mask: u32, entries: u32, _f4: u32, f5: u32, f6: u32, _p: [u32; 3] }
        #[derive(Clone, Copy, Default)]
        struct Params { sq_n: u32, cq_n: u32, flags: u32, _sq: [u32; 2], feat: u32, _r: [u32; 4], sq_off: Offs, cq_off: Offs }
    }
    const _: () = {
        assert!(size_of::<Sqe>() == 64 && offset_of!(Sqe, off) == 8 && offset_of!(Sqe, addr) == 16);
        assert!(
            offset_of!(Sqe, len) == 24 && offset_of!(Sqe, opf) == 28 && offset_of!(Sqe, ud) == 32
        );
        assert!(size_of::<Cqe>() == 16 && offset_of!(Cqe, res) == 8 && size_of::<Offs>() == 40);
        assert!(
            offset_of!(Offs, f5) == 20 && offset_of!(Offs, f6) == 24 && size_of::<Params>() == 120
        );
        assert!(offset_of!(Params, sq_off) == 40 && offset_of!(Params, cq_off) == 80);
    };

    fn sqe(op: u8, fd: RawFd, off: u64, addr: u64, len: u32) -> Sqe {
        Sqe {
            op,
            fd,
            off,
            addr,
            len,
            ..Default::default()
        }
    }
    fn fsync_sqe(fd: RawFd, ds: bool, link: bool) -> Sqe {
        Sqe {
            op: 3,
            flg: u8::from(link) * 4,
            fd,
            opf: u32::from(ds),
            ..Default::default()
        }
    }
    fn writev_sqe(fd: RawFd, iov: &[libc::iovec; 2], n: u32, link: bool) -> Sqe {
        Sqe {
            op: 2,
            flg: u8::from(link) * 4,
            fd,
            off: u64::MAX,
            addr: iov.as_ptr() as u64,
            len: n,
            ..Default::default()
        }
    }
    fn enter(fd: RawFd, sub: u32, min_c: u32, flg: u32) -> io::Result<()> {
        let r =
            unsafe { libc::syscall(libc::SYS_io_uring_enter, fd as u32, sub, min_c, flg, 0, 0) };
        if r < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
    fn setup_fd(entries: u32, tiers: &[u32]) -> io::Result<(OwnedFd, Params)> {
        let mut err = io::Error::from_raw_os_error(libc::EINVAL);
        for &flags in tiers {
            let mut p = Params {
                flags,
                ..Default::default()
            };
            let r =
                unsafe { libc::syscall(libc::SYS_io_uring_setup, entries, &mut p as *mut Params) };
            if r >= 0 {
                return Ok((unsafe { OwnedFd::from_raw_fd(r as RawFd) }, p));
            }
            err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EINVAL) {
                break;
            }
        }
        Err(err)
    }
    fn retryable(e: i32, c: bool) -> bool {
        e == libc::EINTR || e == libc::EAGAIN || (c && e == libc::ECANCELED)
    }
    pub(super) fn apply_read(
        res: i32,
        tot: usize,
        done: &mut usize,
        err: &mut Option<io::Error>,
        st: &mut (u64, u64),
    ) {
        if res > 0 {
            let k = (res as usize).min(tot - *done);
            *done += k;
            st.0 += 1;
            st.1 += k as u64;
        } else if res == 0 || !retryable(-res, false) {
            *done = tot;
            err.get_or_insert_with(|| {
                if res == 0 {
                    io::Error::new(io::ErrorKind::UnexpectedEof, "EOF")
                } else {
                    io::Error::from_raw_os_error(-res)
                }
            });
        }
    }
    pub(super) fn advance_pair<'a>(h: &'a [u8], d: &'a [u8], n: usize) -> (&'a [u8], &'a [u8]) {
        if n <= h.len() {
            (&h[n..], d)
        } else {
            (&[], &d[(n - h.len()).min(d.len())..])
        }
    }

    struct Map(*mut u8, usize);
    impl Map {
        fn new(fd: RawFd, len: usize, off: libc::off_t) -> io::Result<Self> {
            let p = libc::PROT_READ | libc::PROT_WRITE;
            let f = libc::MAP_SHARED | libc::MAP_POPULATE;
            let r = unsafe { libc::mmap(ptr::null_mut(), len, p, f, fd, off) };
            if r == libc::MAP_FAILED {
                Err(io::Error::last_os_error())
            } else {
                Ok(Self(r.cast(), len))
            }
        }
        fn at<T>(&self, off: u32, cnt: usize) -> io::Result<*mut T> {
            let o = off as usize;
            let sp = cnt
                .checked_mul(size_of::<T>())
                .ok_or(io::ErrorKind::InvalidData)?;
            if !o.is_multiple_of(align_of::<T>()) || o.checked_add(sp).is_none_or(|e| e > self.1) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok(unsafe { self.0.add(o).cast() })
        }
    }
    impl Drop for Map {
        fn drop(&mut self) {
            unsafe { libc::munmap(self.0.cast(), self.1) };
        }
    }
    static PROBE: OnceLock<Result<u32, String>> = OnceLock::new();
    pub(super) fn probe_kernel_cached() -> &'static Result<u32, String> {
        PROBE.get_or_init(|| {
            let (fd, p) = setup_fd(8, &[0]).map_err(|e| format!("io_uring_setup failed: {e}"))?;
            if p.feat & 8 == 0 {
                return Err(format!("missing RW_CUR_POS ({:#x})", p.feat));
            }
            loop {
                match enter(fd.as_raw_fd(), 0, 0, 0) {
                    Ok(()) => return Ok(p.feat),
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                    Err(e) => return Err(format!("io_uring_enter probe: {e}")),
                }
            }
        })
    }
    pub(super) fn reap_with_retry<S>(
        expected: usize,
        must: bool,
        state: &mut S,
        mut poll: impl FnMut(&mut S) -> (usize, usize),
        mut wait: impl FnMut(&mut S, u32) -> io::Result<()>,
    ) -> io::Result<bool> {
        let (mut got, mut busy, lim) = (0, 0, if must { 65_536 } else { 1_024 });
        while got < expected {
            let (n, infl) = poll(state);
            got += n;
            if got >= expected {
                return Ok(true);
            }
            if infl == 0 {
                return Err(io::Error::other("io_uring in-flight exhausted"));
            }
            match wait(state, (expected - got).min(infl) as u32) {
                Ok(()) => busy = 0,
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e)
                    if matches!(e.raw_os_error(), Some(libc::EAGAIN | libc::EBUSY))
                        && busy < lim =>
                {
                    busy += 1;
                    std::thread::yield_now();
                }
                Err(_) if got + poll(state).0 >= expected => return Ok(true),
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }
    type Q = (*const AtomicU32, *const AtomicU32, u32, usize, u32);
    pub(super) type SubRes = Result<Option<(u64, Vec<usize>)>, (io::Error, bool)>;
    fn load_q(m: &Map, o: &Offs, n: usize, sq: bool) -> io::Result<Q> {
        let mask = unsafe { *m.at::<u32>(o.mask, 1)? };
        let re = unsafe { *m.at::<u32>(o.entries, 1)? } as usize;
        if re != n || mask as usize != n - 1 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let (h, t) = (m.at::<AtomicU32>(o.head, 1)?, m.at::<AtomicU32>(o.tail, 1)?);
        let cur = unsafe { (*(if sq { t } else { h })).load(Ordering::Relaxed) };
        Ok((h, t, mask, n, cur))
    }
    pub(super) struct Ring {
        _maps: (Map, Option<Map>, Map),
        fd: OwnedFd,
        sq: Q,
        cq: Q,
        ptrs: (*mut u32, *mut Sqe, *const Cqe),
        bid: u64,
        in_flight: usize,
        stashed: Vec<(u64, i32)>,
        broken: bool,
    }
    impl Ring {
        fn new() -> io::Result<Self> {
            let (fd, p) = setup_fd(128, &TIERS)?;
            let (sn, cn, rfd) = (p.sq_n as usize, p.cq_n as usize, fd.as_raw_fd());
            let ok = |n: usize| n.is_power_of_two() && n >= MAX_BATCH;
            if p.feat & 8 == 0 || !ok(sn) || !ok(cn) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let sp = |o: u32, n: usize, sz: usize| {
                n.checked_mul(sz)
                    .and_then(|x| (o as usize).checked_add(x))
                    .ok_or(io::ErrorKind::InvalidData)
            };
            let (rsq, rcq, single) = (
                sp(p.sq_off.f6, sn, 4)?,
                sp(p.cq_off.f5, cn, 16)?,
                p.feat & 1 != 0,
            );
            let sq_m = Map::new(rfd, if single { rsq.max(rcq) } else { rsq }, 0)?;
            let cq_m = (!single)
                .then(|| Map::new(rfd, rcq, 0x0800_0000))
                .transpose()?;
            let sqes_m = Map::new(rfd, sp(0, sn, 64)?, 0x1000_0000)?;
            let cq_r = cq_m.as_ref().unwrap_or(&sq_m);
            let sq = load_q(&sq_m, &p.sq_off, sn, true)?;
            let cq = load_q(cq_r, &p.cq_off, cn, false)?;
            let ptrs = (
                sq_m.at::<u32>(p.sq_off.f6, sn)?,
                sqes_m.0.cast(),
                cq_r.at::<Cqe>(p.cq_off.f5, cn)?.cast_const(),
            );
            Ok(Self {
                _maps: (sq_m, cq_m, sqes_m),
                fd,
                sq,
                cq,
                ptrs,
                bid: 0,
                in_flight: 0,
                stashed: Vec::new(),
                broken: false,
            })
        }
        fn next_bid(&mut self) -> u64 {
            self.bid = ((self.bid + 1) & 0x0000_ffff_ffff_ffff).max(1);
            self.bid
        }
        fn push_sqe(&mut self, off: u32, bid: u64, mut s: Sqe) {
            s.ud = (bid << 16) | off as u64;
            let i = (self.sq.4.wrapping_add(off) & self.sq.2) as usize;
            unsafe {
                ptr::write(self.ptrs.1.add(i), s);
                ptr::write(self.ptrs.0.add(i), i as u32);
            }
        }
        fn drain_cqes(&mut self, filter: Option<u64>, mut on_cqe: impl FnMut(usize, i32)) -> usize {
            let (mut head, tail) = (self.cq.4, unsafe { (*self.cq.1).load(Ordering::Acquire) });
            let (mut matched, mut popped) = (0, 0);
            while head != tail {
                let cqe = unsafe { ptr::read(self.ptrs.2.add((head & self.cq.2) as usize)) };
                (head, popped) = (head.wrapping_add(1), popped + 1);
                if filter == Some(cqe.ud >> 16) {
                    on_cqe((cqe.ud & 0xffff) as usize, cqe.res);
                    matched += 1;
                } else {
                    self.stashed.push((cqe.ud, cqe.res));
                }
            }
            if popped > 0 {
                self.cq.4 = head;
                unsafe { (*self.cq.0).store(head, Ordering::Release) };
                self.in_flight = self.in_flight.saturating_sub(popped);
            }
            if filter.is_some() { matched } else { popped }
        }
        fn submit_sqes(&mut self, k: usize, min_c: u32, flags: u32) -> (usize, Option<io::Error>) {
            let (old, new) = (self.sq.4, self.sq.4.wrapping_add(k as u32));
            let sq_head = |q: Q| unsafe { (*q.0).load(Ordering::Acquire) };
            self.sq.4 = new;
            unsafe { (*self.sq.1).store(new, Ordering::Release) };
            let mut err = None;
            while let Some(pend) = Some(new.wrapping_sub(sq_head(self.sq))).filter(|&p| p > 0) {
                bump(&STATS.enters, 1);
                let Err(e) = enter(self.fd.as_raw_fd(), pend, min_c, flags) else {
                    break;
                };
                if e.raw_os_error() == Some(libc::EINTR) && sq_head(self.sq) == old {
                    continue;
                }
                if e.raw_os_error() != Some(libc::EINTR) {
                    err = Some(e);
                }
                break;
            }
            let head = sq_head(self.sq);
            let consumed = head.wrapping_sub(old) as usize;
            if consumed < k {
                self.sq.4 = head;
                unsafe { (*self.sq.1).store(head, Ordering::Release) };
            }
            self.in_flight += consumed;
            bump(&STATS.submissions, consumed as u64);
            (consumed, err)
        }
        pub(super) fn reap(
            &mut self,
            bid: Option<u64>,
            exp: usize,
            must: bool,
            count: bool,
            on_cqe: &mut impl FnMut(usize, i32),
        ) -> io::Result<()> {
            let mut got = 0;
            if let Some(b) = bid {
                self.stashed.retain(|&(ud, res)| {
                    let keep = (ud >> 16) != b;
                    if !keep {
                        on_cqe((ud & 0xffff) as usize, res);
                        got += 1;
                    }
                    keep
                });
            }
            if got >= exp {
                return Ok(());
            }
            let res = reap_with_retry(
                exp - got,
                must,
                self,
                |r| (r.drain_cqes(bid, &mut *on_cqe), r.in_flight),
                |r, w| {
                    bump(&STATS.enters, u64::from(count));
                    enter(r.fd.as_raw_fd(), 0, w.min(r.cq.3 as u32).max(1), 1)
                },
            );
            self.broken |= res.is_err();
            res.map(|_| ())
        }
        /// Submits borrowed/stack SQEs and guarantees every consumed SQE is reaped before returning.
        fn run_batch(
            &mut self,
            sqes: &[Sqe],
            mut on_cqe: impl FnMut(usize, i32),
        ) -> io::Result<()> {
            self.drain_cqes(None, |_, _| {});
            let over = (self.in_flight + sqes.len()).saturating_sub(self.cq.3);
            if over > 0 {
                self.reap(None, over, false, true, &mut |_, _| {})?;
            }
            let bid = self.next_bid();
            sqes.iter()
                .enumerate()
                .for_each(|(i, &s)| self.push_sqe(i as u32, bid, s));
            let (consumed, submit_err) = self.submit_sqes(sqes.len(), sqes.len() as u32, 1);
            if consumed > 0
                && let Err(e) = self.reap(Some(bid), consumed, true, true, &mut on_cqe)
            {
                tracing::error!(%e, consumed, "fatal unrecoverable io_uring reap; aborting");
                std::process::abort();
            }
            match (submit_err, consumed < sqes.len()) {
                (Some(e), _) => Err(e),
                (None, true) => Err(io::Error::other("io_uring short SQE submit")),
                _ => Ok(()),
            }
        }
        fn run_fixed<const N: usize>(&mut self, sqes: &[Sqe]) -> io::Result<[i32; N]> {
            let mut out = [0i32; N];
            self.run_batch(sqes, |s, r| {
                if let Some(slot) = out.get_mut(s) {
                    *slot = r;
                }
            })?;
            Ok(out)
        }
        fn run_wave<T>(
            &mut self,
            items: &mut [T],
            mut next: impl FnMut(&T) -> Option<Sqe>,
            mut on: impl FnMut(&mut T, i32, &mut Option<io::Error>),
        ) -> io::Result<()> {
            for wave in items.chunks_mut(MAX_BATCH) {
                let (mut act, mut sqes) = ([0; MAX_BATCH], [Sqe::default(); MAX_BATCH]);
                loop {
                    let mut alen = 0;
                    for (i, it) in wave.iter().enumerate() {
                        if let Some(s) = next(it) {
                            (sqes[alen], act[alen], alen) = (s, i, alen + 1);
                        }
                    }
                    if alen == 0 {
                        break;
                    }
                    let mut err = None;
                    self.run_batch(&sqes[..alen], |s, r| on(&mut wave[act[s]], r, &mut err))?;
                    if let Some(e) = err {
                        return Err(e);
                    }
                }
            }
            Ok(())
        }
        pub(super) fn submit_reads(
            &mut self,
            fd: RawFd,
            base: *mut u8,
            spans: &[(u64, usize, usize)],
        ) -> SubRes {
            self.drain_cqes(None, |_, _| {});
            let cap = self
                .cq
                .3
                .saturating_sub(self.in_flight)
                .min(self.sq.3)
                .min(MAX_BATCH);
            let (bid, mut sub) = (self.next_bid(), Vec::new());
            for (idx, &(off, boff, len)) in
                spans.iter().enumerate().filter(|(_, s)| s.2 > 0).take(cap)
            {
                let s = sqe(
                    22,
                    fd,
                    off,
                    unsafe { base.add(boff) } as u64,
                    len.min(MAX_IO_CHUNK) as u32,
                );
                self.push_sqe(sub.len() as u32, bid, s);
                sub.push(idx);
            }
            if sub.is_empty() {
                return Ok(None);
            }
            let (consumed, err) = self.submit_sqes(sub.len(), 0, 0);
            if let Some(err) = err {
                let dr = consumed == 0
                    || self
                        .reap(Some(bid), consumed, false, true, &mut |_, _| {})
                        .is_ok();
                return Err((err, dr));
            }
            sub.truncate(consumed);
            Ok((!sub.is_empty()).then_some((bid, sub)))
        }
        pub(super) fn read_spans(&mut self, spans: &mut [MultiReadSpan<'_>]) -> io::Result<()> {
            let mut items: SmallVec<[_; 32]> = spans
                .iter_mut()
                .map(|s| (raw_fd(s.file), s.offset, s.buf.as_mut_ptr(), s.buf.len(), 0))
                .collect();
            let mut st = (0u64, 0u64);
            let next = |&(fd, off, p, len, d): &(RawFd, u64, *mut u8, usize, usize)| {
                let rem = len.saturating_sub(d).min(MAX_IO_CHUNK) as u32;
                (rem > 0).then(|| sqe(22, fd, off + d as u64, unsafe { p.add(d) } as u64, rem))
            };
            let r = self.run_wave(&mut items, next, |it, res, err| {
                apply_read(res, it.3, &mut it.4, err, &mut st)
            });
            bump(&STATS.read_ops, st.0);
            bump(&STATS.read_bytes, st.1);
            r
        }
        pub(super) fn fadvise(&mut self, fd: RawFd, ranges: &[(u64, u64)]) {
            let mut ops = 0u64;
            for ch in ranges.chunks(MAX_BATCH) {
                let mut sqes = SmallVec::<[Sqe; MAX_BATCH]>::new();
                for &(off, raw) in ch {
                    let len = raw.min((i64::MAX as u64).saturating_sub(off))
                        * u64::from(off <= i64::MAX as u64);
                    if len > MAX_IO_CHUNK as u64 {
                        posix_fadvise_one(fd, off, len);
                    } else if len > 0 {
                        let mut s = sqe(24, fd, off, 0, len as u32);
                        s.opf = libc::POSIX_FADV_WILLNEED as u32;
                        sqes.push(s);
                    }
                }
                if !sqes.is_empty() && self.run_batch(&sqes, |_, _| {}).is_ok() {
                    ops += sqes.len() as u64;
                }
            }
            bump(&STATS.fadvise_ops, ops);
        }
        fn finish_sync(&mut self, fd: RawFd, ds: bool, res: i32) -> io::Result<()> {
            if res == 0 {
                bump(&STATS.fsync_ops, 1);
                Ok(())
            } else if retryable(-res, true) {
                self.fsync(&[fd], ds, false)
            } else {
                Err(io::Error::from_raw_os_error(-res))
            }
        }
        pub(super) fn fsync(&mut self, fds: &[RawFd], ds: bool, linked: bool) -> io::Result<()> {
            if linked {
                let sqes = [fsync_sqe(fds[0], ds, true), fsync_sqe(fds[1], ds, false)];
                loop {
                    let [r0, r1] = self.run_fixed(&sqes)?;
                    if r0 < 0 {
                        if retryable(-r0, false) {
                            continue;
                        }
                        return Err(io::Error::from_raw_os_error(-r0));
                    }
                    bump(&STATS.fsync_ops, 1);
                    return self.finish_sync(fds[1], ds, r1);
                }
            }
            let mut items: SmallVec<[_; 32]> = fds.iter().map(|&fd| (fd, true)).collect();
            let mut ops = 0u64;
            let r = self.run_wave(
                &mut items,
                |&(fd, p)| p.then(|| fsync_sqe(fd, ds, false)),
                |it, res, err| {
                    if res == 0 {
                        (it.1, ops) = (false, ops + 1);
                    } else if !retryable(-res, false) {
                        it.1 = false;
                        err.get_or_insert_with(|| io::Error::from_raw_os_error(-res));
                    }
                },
            );
            bump(&STATS.fsync_ops, ops);
            r
        }
        pub(super) fn write_parts<'a>(
            &mut self,
            fd: RawFd,
            mut a: &'a [u8],
            mut b: &'a [u8],
            sync: bool,
        ) -> io::Result<()> {
            if a.is_empty() && b.is_empty() {
                return if sync {
                    self.fsync(&[fd], true, false)
                } else {
                    Ok(())
                };
            }
            while !a.is_empty() || !b.is_empty() {
                if a.is_empty() {
                    (a, b) = (b, a);
                }
                let ac = a.len().min(MAX_IO_CHUNK);
                let bc = b.len().min(MAX_IO_CHUNK - ac);
                let link = sync && ac == a.len() && bc == b.len();
                let (iov, n) = iovecs(&a[..ac], &b[..bc]);
                let pair = [writev_sqe(fd, &iov, n, link), fsync_sqe(fd, true, false)];
                let [r0, r1] = self.run_fixed(&pair[..1 + usize::from(link)])?;
                match r0 {
                    r if r < 0 && retryable(-r, false) => continue,
                    r if r < 0 => return Err(io::Error::from_raw_os_error(-r)),
                    0 => return Err(io::Error::new(io::ErrorKind::WriteZero, "write 0")),
                    r => {
                        let w = (r as usize).min(ac + bc);
                        (a, b) = advance_pair(a, b, w);
                        bump(&STATS.write_ops, 1);
                        bump(&STATS.write_bytes, w as u64);
                        if link && w == ac + bc {
                            return self.finish_sync(fd, true, r1);
                        }
                    }
                }
            }
            Ok(())
        }
        pub(super) fn write_defs_then_wal(
            &mut self,
            (dfd, dh, dd): (RawFd, &[u8], &[u8]),
            (wfd, wh, wd): (RawFd, &[u8], &[u8]),
        ) -> io::Result<()> {
            use DefsWalChainAction::*;
            let (dt, wt) = (dh.len() + dd.len(), wh.len() + wd.len());
            let ((di, dc), (wi, wc)) = (iovecs(dh, dd), iovecs(wh, wd));
            let sqes = [
                writev_sqe(dfd, &di, dc, true),
                fsync_sqe(dfd, true, true),
                writev_sqe(wfd, &wi, wc, true),
                fsync_sqe(wfd, true, false),
            ];
            let clamp = |r: i32, t: usize| (r.max(0) as usize).min(t);
            loop {
                let r = self.run_fixed::<4>(&sqes)?;
                let (w0, d_ok) = (clamp(r[0], dt), r[0] as usize == dt && r[1] == 0);
                let w2 = if d_ok { clamp(r[2], wt) } else { 0 };
                let w_ok = d_ok && r[2] as usize == wt && r[3] == 0;
                bump(&STATS.write_ops, u64::from(w0 > 0) + u64::from(w2 > 0));
                bump(&STATS.write_bytes, (w0 + w2) as u64);
                bump(&STATS.fsync_ops, u64::from(d_ok) + u64::from(w_ok));
                match classify_defs_wal_chain(r, dt, wt) {
                    Complete => return Ok(()),
                    RetryAll => continue,
                    FinishDefsThenWal { .. } | FinishDefsSyncThenWal => {
                        let (a, b) = advance_pair(dh, dd, w0);
                        self.write_parts(dfd, a, b, true)?;
                        return self.write_parts(wfd, wh, wd, true);
                    }
                    FinishWal { .. } | FinishWalSync => {
                        let (a, b) = advance_pair(wh, wd, w2);
                        return self.write_parts(wfd, a, b, true);
                    }
                    Error(e) => return Err(io::Error::from_raw_os_error(e)),
                    WriteZero => return Err(io::Error::new(io::ErrorKind::WriteZero, "writev 0")),
                }
            }
        }
    }
    impl Drop for Ring {
        fn drop(&mut self) {
            let _ = self.reap(None, self.in_flight, false, false, &mut |_, _| {});
        }
    }
    thread_local! { static RING: RefCell<Option<Option<Ring>>> = const { RefCell::new(None) }; }
    pub(super) fn borrow_ring<R>(init: bool, f: impl FnOnce(&mut Ring) -> R) -> Option<R> {
        RING.try_with(|c| {
            let mut s = c.try_borrow_mut().ok()?;
            if init && matches!(&*s, Some(Some(r)) if r.broken) {
                *s = Some(None);
            }
            if init && s.is_none() {
                *s = Some(
                    Ring::new()
                        .map_err(|e| tracing::warn!(%e, "io_uring setup failed; falling back"))
                        .ok(),
                );
            }
            s.as_mut().and_then(Option::as_mut).map(f)
        })
        .ok()
        .flatten()
    }

    fn iovecs(a: &[u8], b: &[u8]) -> ([libc::iovec; 2], u32) {
        let mk = |s: &[u8]| libc::iovec {
            iov_base: s.as_ptr().cast_mut().cast(),
            iov_len: s.len(),
        };
        match (a.is_empty(), b.is_empty()) {
            (false, false) => ([mk(a), mk(b)], 2),
            (false, true) => ([mk(a), mk(&[])], 1),
            (true, false) => ([mk(b), mk(&[])], 1),
            (true, true) => ([mk(&[]), mk(&[])], 0),
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum DefsWalChainAction {
        Complete,
        RetryAll,
        FinishDefsThenWal { defs_written: usize },
        FinishDefsSyncThenWal,
        FinishWal { wal_written: usize },
        FinishWalSync,
        Error(i32),
        WriteZero,
    }
    pub(super) fn classify_defs_wal_chain(
        [r0, r1, r2, r3]: [i32; 4],
        dt: usize,
        wt: usize,
    ) -> DefsWalChainAction {
        use DefsWalChainAction::*;
        let e = |r: i32, l: bool, ret| if retryable(-r, l) { ret } else { Error(-r) };
        match (r0, r1, r2, r3) {
            (r, _, _, _) if r < 0 => e(r, false, RetryAll),
            (0, _, _, _) => WriteZero,
            (r, _, _, _) if (r as usize) < dt => FinishDefsThenWal {
                defs_written: r as usize,
            },
            (_, r, _, _) if r < 0 => e(r, true, FinishDefsSyncThenWal),
            (_, _, r, _) if r < 0 => e(r, true, FinishWal { wal_written: 0 }),
            (_, _, 0, _) => WriteZero,
            (_, _, r, _) if (r as usize) < wt => FinishWal {
                wal_written: r as usize,
            },
            (_, _, _, 0) => Complete,
            (_, _, _, r) => e(r, true, FinishWalSync),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prop;
    use parking_lot::RwLock;
    use std::fs::OpenOptions;
    use std::io::{Read, Seek, SeekFrom};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;

    static ENGINE_TEST_LOCK: RwLock<()> = RwLock::new(());
    static TEST_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

    struct TempFile {
        path: PathBuf,
    }
    impl TempFile {
        fn new(prefix: &str) -> Self {
            let seq = TEST_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
            Self {
                path: std::env::temp_dir().join(format!(
                    "zm_io_uring_test_{prefix}_{}_{seq}.bin",
                    std::process::id()
                )),
            }
        }
        fn create_with_bytes(prefix: &str, data: &[u8]) -> (Self, File) {
            let tf = Self::new(prefix);
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tf.path)
                .unwrap();
            f.write_all(data).unwrap();
            f.flush().unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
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
        let bad: serde::de::value::StrDeserializer<'_, serde::de::value::Error> =
            "unknown".into_deserializer();
        assert!(IoEngine::deserialize(bad).is_err());
    }

    #[test]
    fn probe_and_mode_switching_parity() {
        let _lock = ENGINE_TEST_LOCK.write();
        let prev = mode();
        configure(IoEngine::Posix).unwrap();
        assert!(!is_active() && !metrics().enabled && mode() == IoEngine::Posix);
        configure(IoEngine::Auto).unwrap();
        assert_eq!(mode(), IoEngine::Auto);
        #[cfg(target_os = "linux")]
        {
            assert!(is_active());
            configure(IoEngine::Uring).unwrap();
            assert!(is_active() && metrics().enabled && mode() == IoEngine::Uring);
        }
        #[cfg(not(target_os = "linux"))]
        {
            assert!(!is_active() && configure(IoEngine::Uring).is_err());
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
                let mut spans: Vec<_> = bufs
                    .iter_mut()
                    .enumerate()
                    .map(|(i, b)| ReadSpan {
                        offset: offsets[i],
                        buf: b,
                    })
                    .collect();
                read_batch(&file, &mut spans).unwrap();
                for (i, b) in bufs.iter().enumerate() {
                    assert_eq!(
                        b.as_slice(),
                        &data[offsets[i] as usize..offsets[i] as usize + b.len()]
                    );
                }
            }
            let mut oob = vec![0u8; 64];
            assert_eq!(
                read_batch(
                    &file,
                    &mut [ReadSpan {
                        offset: data.len() as u64 - 16,
                        buf: &mut oob
                    }]
                )
                .unwrap_err()
                .kind(),
                io::ErrorKind::UnexpectedEof
            );
            let mut small = [0u8; 4];
            assert_eq!(
                read_batch(
                    &file,
                    &mut [ReadSpan {
                        offset: u64::MAX,
                        buf: &mut small
                    }]
                )
                .unwrap_err()
                .raw_os_error(),
                Some(libc::EINVAL)
            );
        }
    }

    #[test]
    fn read_batch_multi_four_files_single_enter() {
        let _lock = ENGINE_TEST_LOCK.write();
        let payloads: Vec<_> = (0..4)
            .map(|k| make_pattern(32 * 1024, (k as u8 + 1) * 17))
            .collect();
        let files: Vec<_> = payloads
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
            let (b0, r) = out.split_at_mut(1);
            let (b1, r) = r.split_at_mut(1);
            let (b2, b3) = r.split_at_mut(1);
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
                assert_eq!(
                    out[k].as_slice(),
                    &payloads[k][offs[k] as usize..offs[k] as usize + out[k].len()]
                );
            }
            if engine == IoEngine::Uring {
                let after = metrics();
                assert_eq!(
                    (
                        after.enters - before.enters,
                        after.submissions - before.submissions,
                        after.read_ops - before.read_ops,
                        after.read_bytes - before.read_bytes
                    ),
                    (1, 4, 4, 15360)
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
            let waves: Vec<Vec<_>> = (0..4)
                .map(|w| {
                    (0..if w == 2 { 90 } else { 32 })
                        .map(|i| OwnedReadPlan {
                            offset: (((w * 97 + i * 2311) % (data.len() - 4096)) as u64),
                            len: if i == 5 { 0 } else { 256 + (i % 7) * 128 },
                        })
                        .collect()
                })
                .collect();
            let (mut slab_a, mut slab_b) = (Vec::new(), Vec::new());
            let mut inflight =
                Some(submit_reads(&file, &waves[0], mem::take(&mut slab_a)).unwrap());
            if engine == IoEngine::Uring {
                assert_eq!(inflight.as_ref().unwrap().in_flight(), 31);
            }
            for w in 0..waves.len() {
                fadvise_willneed_batch(&file, &[(0, 4096), (65536, 8192)]);
                let next = (w + 1 < waves.len())
                    .then(|| submit_reads(&file, &waves[w + 1], mem::take(&mut slab_b)).unwrap());
                let done = inflight.take().unwrap().finish().unwrap();
                for (i, p) in waves[w].iter().enumerate() {
                    assert_eq!(
                        done.slice(i),
                        &data[p.offset as usize..p.offset as usize + p.len]
                    );
                }
                slab_a = done.into_slab();
                mem::swap(&mut slab_a, &mut slab_b);
                inflight = next;
            }
            let eof = submit_reads(
                &file,
                &[OwnedReadPlan {
                    offset: data.len() as u64 - 8,
                    len: 32,
                }],
                Vec::new(),
            )
            .unwrap();
            assert_eq!(
                eof.finish().unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
        }
    }

    #[test]
    fn pipelined_read_drop_while_in_flight_stress() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();
        let data = make_pattern(512 * 1024, 0x77);
        let (_tf, file) = TempFile::create_with_bytes("drop_stress", &data);
        let plans: Vec<_> = (0..64)
            .map(|i| OwnedReadPlan {
                offset: (i * 4096) as u64,
                len: 4096,
            })
            .collect();
        for iter in 0..100 {
            let pr = submit_reads(&file, &plans, Vec::new()).unwrap();
            #[cfg(target_os = "linux")]
            assert_eq!(pr.in_flight(), 64);
            if iter % 2 == 0 {
                drop(pr);
            } else {
                assert_eq!(pr.take_slab().len(), 64 * 4096);
            }
        }
        let done = submit_reads(&file, &plans, Vec::new())
            .unwrap()
            .finish()
            .unwrap();
        for (i, p) in plans.iter().enumerate() {
            assert_eq!(
                done.slice(i),
                &data[p.offset as usize..p.offset as usize + p.len]
            );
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
            let tf_app = TempFile::new("append");
            let mut app = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_app.path)
                .unwrap();
            write_all_and_sync(&app, b"first-", false).unwrap();
            app.seek(SeekFrom::Start(0)).unwrap();
            let b0 = metrics();
            write_all_and_sync(&app, b"second-", true).unwrap();
            if engine == IoEngine::Uring {
                let a0 = metrics();
                assert_eq!(
                    (
                        a0.enters - b0.enters,
                        a0.submissions - b0.submissions,
                        a0.write_ops - b0.write_ops,
                        a0.write_bytes - b0.write_bytes,
                        a0.fsync_ops - b0.fsync_ops
                    ),
                    (1, 2, 1, 7, 1)
                );
            }
            app.seek(SeekFrom::Start(0)).unwrap();
            let b1 = metrics();
            writev_all_and_sync(&app, b"HDR:", b"payload!", true).unwrap();
            if engine == IoEngine::Uring {
                let a1 = metrics();
                assert_eq!(
                    (
                        a1.enters - b1.enters,
                        a1.submissions - b1.submissions,
                        a1.write_ops - b1.write_ops,
                        a1.write_bytes - b1.write_bytes,
                        a1.fsync_ops - b1.fsync_ops
                    ),
                    (1, 2, 1, 12, 1)
                );
            }
            writev_all_and_sync(&app, b"", b"tail", false).unwrap();
            writev_all_and_sync(&app, b"end", b"", true).unwrap();
            let mut got = Vec::new();
            app.seek(SeekFrom::Start(0)).unwrap();
            app.read_to_end(&mut got).unwrap();
            assert_eq!(got, b"first-second-HDR:payload!tailend");

            let tf_rw = TempFile::new("normal_rw");
            let mut rw = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tf_rw.path)
                .unwrap();
            write_all_and_sync(&rw, b"alpha-", true).unwrap();
            writev_all_and_sync(&rw, b"beta-", b"gamma", true).unwrap();
            rw.seek(SeekFrom::Start(6)).unwrap();
            write_all_and_sync(&rw, b"BETA!", false).unwrap();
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
            let (tf_d, tf_w) = (TempFile::new("defs"), TempFile::new("wal"));
            let mut defs = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_d.path)
                .unwrap();
            let mut wal = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_w.path)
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
                let a = metrics();
                assert_eq!(
                    (
                        a.enters - before.enters,
                        a.submissions - before.submissions,
                        a.write_ops - before.write_ops,
                        a.fsync_ops - before.fsync_ops,
                        a.write_bytes - before.write_bytes
                    ),
                    (1, 4, 2, 2, 43)
                );
            }
            let (mut gd, mut gw) = (Vec::new(), Vec::new());
            defs.seek(SeekFrom::Start(0)).unwrap();
            defs.read_to_end(&mut gd).unwrap();
            wal.seek(SeekFrom::Start(0)).unwrap();
            wal.read_to_end(&mut gw).unwrap();
            assert_eq!(
                (gd.as_slice(), gw.as_slice()),
                (
                    &b"DEFS_HDR|series_def_1"[..],
                    &b"WAL_HDR|points_batch_1"[..]
                )
            );

            let (tf_ro, ro_rw) = TempFile::create_with_bytes("ro_defs", b"init");
            drop(ro_rw);
            let ro_defs = OpenOptions::new().read(true).open(&tf_ro.path).unwrap();
            let tf_w2 = TempFile::new("wal_unwritten");
            let wal2 = OpenOptions::new()
                .read(true)
                .append(true)
                .create(true)
                .open(&tf_w2.path)
                .unwrap();
            assert_eq!(
                write_defs_then_wal_synced(&ro_defs, b"DH", b"DD", &wal2, b"WH", b"NO")
                    .unwrap_err()
                    .raw_os_error(),
                Some(libc::EBADF)
            );
            assert_eq!(wal2.metadata().unwrap().len(), 0);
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
            let files: Vec<_> = (0..5)
                .map(|i| TempFile::create_with_bytes(&format!("sync_{i}"), b"durable_payload"))
                .collect();
            let refs: Vec<&File> = files.iter().map(|(_, f)| f).collect();
            let before = metrics();
            fdatasync_ordered_pair(refs[0], refs[1]).unwrap();
            fdatasync_batch(&refs).unwrap();
            fsync_batch(&refs).unwrap();
            fadvise_willneed_batch(refs[0], &[(0, 8), (8, 7), (0, 0)]);
            if engine == IoEngine::Uring {
                let a = metrics();
                assert_eq!(
                    (
                        a.enters - before.enters,
                        a.submissions - before.submissions,
                        a.fsync_ops - before.fsync_ops,
                        a.fadvise_ops - before.fadvise_ops
                    ),
                    (4, 14, 12, 2)
                );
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
                    let done = submit_reads(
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
                    .unwrap()
                    .finish()
                    .unwrap();
                    assert_eq!(
                        (done.slice(0), done.slice(1)),
                        (&payload[0..1024], &payload[8192..10240])
                    );
                    f.seek(SeekFrom::End(0)).unwrap();
                    writev_all_and_sync(&f, b"MT:", b"done", true).unwrap();
                    fdatasync_ordered_pair(&f, &f).unwrap();
                })
            })
            .collect();
        for t in threads {
            t.join().expect("worker panicked");
        }
    }

    #[test]
    fn cq_saturation_out_of_order_reap_and_large_fadvise() {
        let _lock = ENGINE_TEST_LOCK.write();
        #[cfg(target_os = "linux")]
        let _g = EngineGuard::set(IoEngine::Uring).unwrap();
        let data = make_pattern(512 * 1024, 0x91);
        let (_tf, file) = TempFile::create_with_bytes("cq_sat", &data);
        let mut handles = Vec::new();
        let mut expected_plans = Vec::new();
        for wave in 0..5usize {
            let plans: Vec<_> = (0..64usize)
                .map(|i| OwnedReadPlan {
                    offset: (((wave * 64 + i) * 1024) % (data.len() - 1024)) as u64,
                    len: 512,
                })
                .collect();
            handles.push(submit_reads(&file, &plans, Vec::new()).unwrap());
            expected_plans.push(plans);
        }
        let (mut a, mut empty, mut b) = (vec![0u8; 2048], Vec::new(), vec![0u8; 1024]);
        read_batch(
            &file,
            &mut [
                ReadSpan {
                    offset: 128,
                    buf: &mut a,
                },
                ReadSpan {
                    offset: 0,
                    buf: &mut empty,
                },
                ReadSpan {
                    offset: 8192,
                    buf: &mut b,
                },
            ],
        )
        .unwrap();
        assert_eq!(
            (a.as_slice(), b.as_slice()),
            (&data[128..2176], &data[8192..9216])
        );
        fadvise_willneed_batch(
            &file,
            &(0..130u64).map(|i| (i * 2048, 2048)).collect::<Vec<_>>(),
        );
        fadvise_willneed_batch(&file, &[(0, u64::MAX)]);
        for (pr, plans) in handles.into_iter().zip(expected_plans).rev() {
            let done = pr.finish().unwrap();
            for (i, p) in plans.iter().enumerate() {
                assert_eq!(
                    done.slice(i),
                    &data[p.offset as usize..p.offset as usize + p.len]
                );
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
        let plans: Vec<_> = (0..64)
            .map(|i| OwnedReadPlan {
                offset: (i * 4096) as u64,
                len: 4096,
            })
            .collect();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _hold = submit_reads(&file, &plans, Vec::new()).unwrap();
                panic!("simulated panic while reads in-flight");
            }))
            .is_err()
        );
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
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn defs_wal_chain_recovery_classifier_exhaustiveness() {
        use linux::{DefsWalChainAction::*, advance_pair, classify_defs_wal_chain as cls};
        assert_eq!(cls([10, 0, 20, 0], 10, 20), Complete);
        assert_eq!(
            cls(
                [
                    -libc::EINTR,
                    -libc::ECANCELED,
                    -libc::ECANCELED,
                    -libc::ECANCELED
                ],
                10,
                20
            ),
            RetryAll
        );
        assert_eq!(
            cls(
                [
                    -libc::EIO,
                    -libc::ECANCELED,
                    -libc::ECANCELED,
                    -libc::ECANCELED
                ],
                10,
                20
            ),
            Error(libc::EIO)
        );
        assert_eq!(
            cls(
                [0, -libc::ECANCELED, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            WriteZero
        );
        assert_eq!(
            cls(
                [4, -libc::ECANCELED, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            FinishDefsThenWal { defs_written: 4 }
        );
        assert_eq!(
            cls(
                [10, -libc::EINTR, -libc::ECANCELED, -libc::ECANCELED],
                10,
                20
            ),
            FinishDefsSyncThenWal
        );
        assert_eq!(
            cls([10, -libc::EIO, -libc::ECANCELED, -libc::ECANCELED], 10, 20),
            Error(libc::EIO)
        );
        assert_eq!(
            cls([10, 0, -libc::EINTR, -libc::ECANCELED], 10, 20),
            FinishWal { wal_written: 0 }
        );
        assert_eq!(
            cls([10, 0, 7, -libc::ECANCELED], 10, 20),
            FinishWal { wal_written: 7 }
        );
        assert_eq!(cls([10, 0, 20, -libc::EINTR], 10, 20), FinishWalSync);
        assert_eq!(cls([10, 0, 20, -libc::EIO], 10, 20), Error(libc::EIO));
        assert_eq!(
            advance_pair(b"abcd", b"12345", 0),
            (&b"abcd"[..], &b"12345"[..])
        );
        assert_eq!(
            advance_pair(b"abcd", b"12345", 4),
            (&b""[..], &b"12345"[..])
        );
        assert_eq!(advance_pair(b"abcd", b"12345", 6), (&b""[..], &b"345"[..]));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn prop_i7_reap_retry_and_u32_wraparound_invariants() {
        prop::check(
            "i7_reap_retry_drains_all_under_eintr_eagain_ebusy",
            256,
            |r| {
                (
                    1 + r.next_usize(32),
                    r.vec(12, |r| {
                        *r.choose(&[0, libc::EINTR, libc::EAGAIN, libc::EBUSY, libc::EIO])
                    }),
                )
            },
            |(exp, errs)| {
                let mut out = Vec::new();
                if *exp > 1 {
                    out.push((*exp - 1, errs.clone()));
                }
                for se in prop::shrink_vec(errs, |_| vec![]) {
                    out.push((*exp, se));
                }
                out
            },
            |(expected, errs)| {
                let mut state = (*expected, 0usize, 0usize);
                let has_hard_err = errs.contains(&libc::EIO);
                let res = linux::reap_with_retry(
                    *expected,
                    true,
                    &mut state,
                    |(in_flight, ready, _)| {
                        let take = *ready;
                        *ready = 0;
                        *in_flight -= take;
                        (take, *in_flight)
                    },
                    |(in_flight, ready, step), want| {
                        let code = if *step < errs.len() { errs[*step] } else { 0 };
                        *step += 1;
                        if code == 0 {
                            *ready += (want as usize).min(*in_flight).max(1).min(*in_flight);
                            Ok(())
                        } else {
                            Err(io::Error::from_raw_os_error(code))
                        }
                    },
                );
                if !has_hard_err && (res.is_err() || state.0 != 0) {
                    return Err(format!(
                        "failed to drain under transient errors: res={res:?} in_flight={}",
                        state.0
                    ));
                }
                if has_hard_err && res.is_ok() && state.0 != 0 {
                    return Err("returned Ok with unreaped in_flight CQEs".to_owned());
                }
                Ok(())
            },
        );
        prop::check(
            "i7_ring_u32_wraparound_slots",
            256,
            |r| {
                (
                    u32::MAX.wrapping_sub(r.next_usize(32) as u32),
                    r.vec(32, |r| 1 + r.next_usize(64) as u32),
                )
            },
            |(s, b)| {
                prop::shrink_vec(b, |_| vec![])
                    .into_iter()
                    .map(|nb| (*s, nb))
                    .collect()
            },
            |(start, batches)| {
                let (mut sq_head, mut sq_tail) = (*start, *start);
                for &k in batches {
                    let (old, new) = (sq_tail, sq_tail.wrapping_add(k));
                    if new.wrapping_sub(sq_head) != k {
                        return Err("pending mismatch".to_owned());
                    }
                    let mut slots: Vec<_> = (0..k).map(|o| old.wrapping_add(o) & 127).collect();
                    slots.sort_unstable();
                    slots.dedup();
                    if slots.len() != k as usize {
                        return Err("duplicate SQE slot across wrap".to_owned());
                    }
                    sq_head = old.wrapping_add(k / 2);
                    sq_tail = sq_head;
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i7_uring_vs_posix_parity_and_empty_plans() {
        let _lock = ENGINE_TEST_LOCK.write();
        let data = make_pattern(64 * 1024, 0xab);
        let (_tf, file) = TempFile::create_with_bytes("prop_parity", &data);
        let engines: &[IoEngine] = if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        };
        for &eng in engines {
            let _g = EngineGuard::set(eng).unwrap();
            let done = submit_reads(&file, &[], vec![1, 2, 3])
                .unwrap()
                .finish()
                .unwrap();
            assert!(done.is_empty() && done.slab.is_empty());
            let done_z = submit_reads(
                &file,
                &[
                    OwnedReadPlan { offset: 0, len: 0 },
                    OwnedReadPlan { offset: 10, len: 0 },
                ],
                Vec::new(),
            )
            .unwrap()
            .finish()
            .unwrap();
            assert_eq!(done_z.len(), 2);
            read_batch(&file, &mut []).unwrap();
            read_batch_multi(&mut []).unwrap();
            fdatasync_batch(&[]).unwrap();
            fsync_batch(&[]).unwrap();
            fadvise_willneed_batch(&file, &[]);
        }
        #[cfg(target_os = "linux")]
        prop::check(
            "i7_uring_vs_posix_parity",
            64,
            |r| {
                (
                    r.vec(20, |r| OwnedReadPlan {
                        offset: r.next_usize(data.len() - 1024) as u64,
                        len: if r.next_usize(6) == 0 {
                            0
                        } else {
                            1 + r.next_usize(1024)
                        },
                    }),
                    r.vec(32, |r| r.next_u32() as u8),
                    r.vec(64, |r| r.next_u32() as u8),
                    r.vec(32, |r| r.next_u32() as u8),
                    r.vec(64, |r| r.next_u32() as u8),
                )
            },
            |(reads, dh, dd, wh, wd)| {
                prop::shrink_vec(reads, |_| vec![])
                    .into_iter()
                    .map(|nr| (nr, dh.clone(), dd.clone(), wh.clone(), wd.clone()))
                    .collect()
            },
            |(reads, dh, dd, wh, wd)| {
                let run = |eng: IoEngine| -> io::Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
                    let _g = EngineGuard::set(eng).map_err(io::Error::other)?;
                    let done = submit_reads(&file, reads, Vec::new())?.finish()?;
                    let (tfd, tfw) = (TempFile::new("p_d"), TempFile::new("p_w"));
                    let mut d = OpenOptions::new()
                        .read(true)
                        .append(true)
                        .create(true)
                        .open(&tfd.path)?;
                    let mut w = OpenOptions::new()
                        .read(true)
                        .append(true)
                        .create(true)
                        .open(&tfw.path)?;
                    write_defs_then_wal_synced(&d, dh, dd, &w, wh, wd)?;
                    let (mut bd, mut bw) = (Vec::new(), Vec::new());
                    d.seek(SeekFrom::Start(0))?;
                    d.read_to_end(&mut bd)?;
                    w.seek(SeekFrom::Start(0))?;
                    w.read_to_end(&mut bw)?;
                    Ok((done.slab, bd, bw))
                };
                if run(IoEngine::Uring).map_err(|e| e.to_string())?
                    != run(IoEngine::Posix).map_err(|e| e.to_string())?
                {
                    return Err("Uring vs Posix diverged".to_owned());
                }
                Ok(())
            },
        );
    }
}

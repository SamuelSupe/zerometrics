//! Framing shared by the append-only series dictionary and the rotating WAL.
use anyhow::{Context, Result, ensure};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, IoSlice, Read, Seek, SeekFrom, Write},
    path::Path,
};

const HEADER: usize = 20;
pub(super) const MAX_FRAME: usize = 256 * 1024 * 1024;
const RECOVER_PIPELINE_MIN: u64 = 256 * 1024;
const RECOVER_CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub const SERIES: [u8; 4] = *b"ZMS3";
pub const WAL: [u8; 4] = *b"ZMW3";

/// Returns `true` when fault-injection hooks targeting individual journal write/sync
/// boundaries are armed, so fused multi-op `io_uring` chains fall back to the
/// step-by-step path and every crash point fires at its exact original boundary.
#[inline]
pub(super) fn fault_injection_active() -> bool {
    #[cfg(feature = "fault-injection")]
    {
        std::env::var_os("ZM_TEST_FAIL_SERIES_SYNC").is_some()
            || matches!(
                std::env::var("ZM_TEST_KILL_AT").as_deref(),
                Ok("dictionary_before_sync" | "wal_header" | "wal_before_publish")
            )
    }
    #[cfg(not(feature = "fault-injection"))]
    {
        false
    }
}

struct PipelinedChunkReader<'a> {
    file: &'a File,
    size: u64,
    next_offset: u64,
    chunk_bytes: usize,
    cur: Vec<u8>,
    pos: usize,
    in_flight: Option<zm_core::io_uring::PipelinedRead<'a>>,
    spare: Vec<u8>,
}

impl<'a> PipelinedChunkReader<'a> {
    fn new(file: &'a File, size: u64, chunk_bytes: usize) -> std::io::Result<Self> {
        let mut reader = Self {
            file,
            size,
            next_offset: 0,
            chunk_bytes,
            cur: Vec::new(),
            pos: 0,
            in_flight: None,
            spare: Vec::new(),
        };
        if size > 0 {
            let first_len = size.min(chunk_bytes as u64) as usize;
            let plan = [zm_core::io_uring::OwnedReadPlan {
                offset: 0,
                len: first_len,
            }];
            let completed = zm_core::io_uring::submit_reads(file, &plan, Vec::new())?.finish()?;
            reader.cur = completed.into_slab();
            reader.next_offset = first_len as u64;
            reader.submit_next()?;
        }
        Ok(reader)
    }

    fn submit_next(&mut self) -> std::io::Result<()> {
        if self.next_offset >= self.size {
            return Ok(());
        }
        let rem = (self.size - self.next_offset).min(self.chunk_bytes as u64) as usize;
        let plan = [zm_core::io_uring::OwnedReadPlan {
            offset: self.next_offset,
            len: rem,
        }];
        let slab = std::mem::take(&mut self.spare);
        self.in_flight = Some(zm_core::io_uring::submit_reads(self.file, &plan, slab)?);
        self.next_offset += rem as u64;
        Ok(())
    }

    fn refill(&mut self) -> std::io::Result<()> {
        let prev = std::mem::take(&mut self.cur);
        self.pos = 0;
        if let Some(flight) = self.in_flight.take() {
            let completed = flight.finish()?;
            self.cur = completed.into_slab();
            self.spare = prev;
            self.submit_next()?;
        } else {
            self.spare = prev;
        }
        Ok(())
    }

    fn read_exact(&mut self, mut dst: &mut [u8]) -> std::io::Result<()> {
        while !dst.is_empty() {
            if self.pos == self.cur.len() {
                self.refill()?;
                if self.cur.is_empty() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF reading journal",
                    ));
                }
            }
            let avail = self.cur.len() - self.pos;
            let take = avail.min(dst.len());
            dst[..take].copy_from_slice(&self.cur[self.pos..self.pos + take]);
            self.pos += take;
            dst = &mut dst[take..];
        }
        Ok(())
    }
}

enum JournalReader<'a> {
    Buffered(BufReader<&'a File>),
    Pipelined(PipelinedChunkReader<'a>),
}

impl<'a> JournalReader<'a> {
    fn open(file: &'a File, size: u64) -> std::io::Result<Self> {
        if zm_core::io_uring::is_active() && size >= RECOVER_PIPELINE_MIN {
            Ok(Self::Pipelined(PipelinedChunkReader::new(
                file,
                size,
                RECOVER_CHUNK_BYTES,
            )?))
        } else {
            Ok(Self::Buffered(BufReader::with_capacity(1024 * 1024, file)))
        }
    }

    #[inline]
    fn read_exact(&mut self, dst: &mut [u8]) -> std::io::Result<()> {
        match self {
            Self::Buffered(r) => r.read_exact(dst),
            Self::Pipelined(r) => r.read_exact(dst),
        }
    }
}

pub struct RawFrame {
    pub offset: u64,
    pub crc: u32,
    pub data: Vec<u8>,
}

fn domain(identity: Option<&crate::tenant::Identity>) -> Vec<u8> {
    identity
        .map(|id| {
            let mut bytes = id.tenant.get().to_le_bytes().to_vec();
            bytes.extend_from_slice(&id.shard.to_le_bytes());
            bytes.extend_from_slice(&id.dictionary.to_le_bytes());
            bytes
        })
        .unwrap_or_default()
}
fn checksum(header: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&header[..16]);
    crc.update(&header[HEADER..]);
    crc.finalize()
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub fn atomic_file(
    dir: &Path,
    name: &str,
    write: impl FnOnce(&mut File) -> Result<()>,
) -> Result<()> {
    let tmp = dir.join(format!(".{name}.tmp"));
    let mut file = File::create(&tmp)?;
    if let Err(e) = write(&mut file) {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    file.sync_all()?;
    std::fs::rename(&tmp, dir.join(name))?;
    sync_dir(dir)
}

pub struct Journal {
    file: File,
    magic: [u8; 4],
    pub length: u64,
    pub frames: u64,
    domain: Vec<u8>,
}

impl Journal {
    #[cfg(test)]
    pub fn new(dir: &Path, name: &str, magic: [u8; 4]) -> Result<Self> {
        Self::new_bound(dir, name, magic, None)
    }
    pub fn new_bound(
        dir: &Path,
        name: &str,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
    ) -> Result<Self> {
        Self::create(dir, name, magic, identity, true)
    }
    // A replica's working tree is discarded before log replay. Its dictionary
    // is copied into a separately fsynced image before the log can be pruned.
    pub(super) fn create(
        dir: &Path,
        name: &str,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        durable: bool,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(dir.join(name))?;
        if durable {
            sync_dir(dir)?;
        }
        Ok(Self {
            file,
            magic,
            length: 0,
            frames: 0,
            domain: domain(identity),
        })
    }

    /// An incomplete final append may be discarded only in the active journal.
    /// Checksums distinguish corrupted lengths and bodies from short writes.
    #[cfg(test)]
    pub fn recover(
        path: &Path,
        magic: [u8; 4],
        active: bool,
        apply: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        Self::recover_bound(path, magic, None, active, apply)
    }
    pub fn recover_bound(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        active: bool,
        mut apply: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        let domain = domain(identity);
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open journal {}", path.display()))?;
        let size = file.metadata()?.len();
        let mut r = JournalReader::open(&file, size)?;
        let mut length = 0u64;
        let mut frames = 0;
        let mut header = vec![0u8; HEADER + domain.len()];
        let mut data = Vec::new();
        while size - length >= header.len() as u64 {
            r.read_exact(&mut header)?;
            ensure!(
                header[..4] == magic
                    && header[HEADER..] == domain
                    && checksum(&header) == le_u32(&header[16..]),
                "journal header corrupt at {length}"
            );
            let n = le_u32(&header[4..]) as usize;
            ensure!(
                n <= MAX_FRAME && le_u32(&header[8..]) == frames as u32,
                "invalid journal length or sequence at {length}"
            );
            if size - length < (n + header.len()) as u64 {
                break;
            }
            data.resize(n, 0);
            r.read_exact(&mut data)?;
            ensure!(
                crc32fast::hash(&data) == le_u32(&header[12..]),
                "journal checksum mismatch at {length}"
            );
            apply(&data).with_context(|| format!("invalid frame at {length}"))?;
            frames += 1;
            length += (header.len() + n) as u64;
        }
        drop(r);
        if length != size {
            ensure!(active, "truncated sealed journal at {length}");
            tracing::warn!(
                ?path,
                removed_bytes = size - length,
                "discarding incomplete journal tail"
            );
            file.set_len(length)?;
            file.sync_all()?;
        }
        Ok(Self {
            file,
            magic,
            length,
            frames,
            domain,
        })
    }

    /// Read framed journal payloads in bounded batches so callers can verify CRCs,
    /// decompress, and parse independent frames in parallel while preserving exact
    /// sequential framing, error reporting, and active-tail truncation semantics.
    pub fn recover_bound_batched(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        active: bool,
        batch_bytes: usize,
        mut apply_batch: impl FnMut(Vec<RawFrame>) -> Result<()>,
    ) -> Result<Self> {
        let domain = domain(identity);
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open journal {}", path.display()))?;
        let size = file.metadata()?.len();
        let mut r = JournalReader::open(&file, size)?;
        let mut length = 0u64;
        let mut frames = 0;
        let mut header = vec![0u8; HEADER + domain.len()];
        let mut batch: Vec<RawFrame> = Vec::new();
        let mut queued_bytes = 0usize;
        while size - length >= header.len() as u64 {
            r.read_exact(&mut header)?;
            ensure!(
                header[..4] == magic
                    && header[HEADER..] == domain
                    && checksum(&header) == le_u32(&header[16..]),
                "journal header corrupt at {length}"
            );
            let n = le_u32(&header[4..]) as usize;
            ensure!(
                n <= MAX_FRAME && le_u32(&header[8..]) == frames as u32,
                "invalid journal length or sequence at {length}"
            );
            if size - length < (n + header.len()) as u64 {
                break;
            }
            let crc = le_u32(&header[12..]);
            let mut data = vec![0u8; n];
            r.read_exact(&mut data)?;
            batch.push(RawFrame {
                offset: length,
                crc,
                data,
            });
            queued_bytes += n;
            frames += 1;
            length += (header.len() + n) as u64;
            if queued_bytes >= batch_bytes || batch.len() >= 64 {
                apply_batch(std::mem::take(&mut batch))?;
                queued_bytes = 0;
            }
        }
        if !batch.is_empty() {
            apply_batch(batch)?;
        }
        drop(r);
        if length != size {
            ensure!(active, "truncated sealed journal at {length}");
            tracing::warn!(
                ?path,
                removed_bytes = size - length,
                "discarding incomplete journal tail"
            );
            file.set_len(length)?;
            file.sync_all()?;
        }
        Ok(Self {
            file,
            magic,
            length,
            frames,
            domain,
        })
    }

    fn encode_header<'a>(&self, data: &[u8], buf: &'a mut [u8; HEADER + 20]) -> Result<&'a [u8]> {
        ensure!(data.len() <= MAX_FRAME, "frame is too large");
        ensure!(
            self.frames <= u32::MAX as u64,
            "journal frame sequence overflow"
        );
        let header = &mut buf[..HEADER + self.domain.len()];
        header[HEADER..].copy_from_slice(&self.domain);
        header[..4].copy_from_slice(&self.magic);
        header[4..8].copy_from_slice(&(data.len() as u32).to_le_bytes());
        header[8..12].copy_from_slice(&(self.frames as u32).to_le_bytes());
        header[12..16].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
        let crc = checksum(header);
        header[16..20].copy_from_slice(&crc.to_le_bytes());
        Ok(header)
    }

    pub fn append(&mut self, data: &[u8]) -> Result<()> {
        let mut buf = [0u8; HEADER + 20];
        let header = self.encode_header(data, &mut buf)?;
        #[cfg(feature = "fault-injection")]
        if self.magic == WAL && std::env::var("ZM_TEST_KILL_AT").as_deref() == Ok("wal_header") {
            self.file.write_all(header)?;
            super::crash_at("wal_header");
            anyhow::bail!("failed to inject WAL interruption");
        }
        if let Err(err) = write_frame(&mut self.file, header, data) {
            let _ = self.file.set_len(self.length);
            return Err(err.into());
        }
        self.length += (data.len() + header.len()) as u64;
        self.frames += 1;
        Ok(())
    }

    /// Appends a single framed record and durably `fdatasync`s it in one `io_uring_enter`
    /// (`IORING_OP_WRITEV` + `IOSQE_IO_LINK` -> `IORING_OP_FSYNC(DATASYNC)`).
    pub fn append_and_sync(&mut self, data: &[u8]) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if fault_injection_active() {
            self.append(data)?;
            return self.sync();
        }
        let mut buf = [0u8; HEADER + 20];
        let header = self.encode_header(data, &mut buf)?;
        if let Err(err) = zm_core::io_uring::writev_all_and_sync(&self.file, header, data, true) {
            let _ = self.file.set_len(self.length);
            return Err(err.into());
        }
        self.length += (data.len() + header.len()) as u64;
        self.frames += 1;
        Ok(())
    }

    /// Strictly ordered 4-op durable commit: appends and `fdatasync`s `defs` strictly before
    /// appending and `fdatasync`ing `wal` in one `IOSQE_IO_LINK` `io_uring_enter` syscall.
    pub fn append_pair_synced(
        defs: &mut Journal,
        defs_data: &[u8],
        wal: &mut Journal,
        wal_data: &[u8],
    ) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if fault_injection_active() {
            defs.append(defs_data)?;
            defs.sync()?;
            wal.append(wal_data)?;
            return wal.sync();
        }
        let mut defs_buf = [0u8; HEADER + 20];
        let defs_header = defs.encode_header(defs_data, &mut defs_buf)?;
        let mut wal_buf = [0u8; HEADER + 20];
        let wal_header = wal.encode_header(wal_data, &mut wal_buf)?;
        if let Err(err) = zm_core::io_uring::write_defs_then_wal_synced(
            &defs.file,
            defs_header,
            defs_data,
            &wal.file,
            wal_header,
            wal_data,
        ) {
            rollback_pair(defs, wal);
            return Err(err.into());
        }
        defs.length += (defs_data.len() + defs_header.len()) as u64;
        defs.frames += 1;
        wal.length += (wal_data.len() + wal_header.len()) as u64;
        wal.frames += 1;
        Ok(())
    }

    /// Durably `fdatasync`s `self` strictly before `other` in one linked `io_uring_enter`.
    pub(super) fn sync_pair_with(&self, other: &Journal) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if fault_injection_active() {
            self.sync()?;
            return other.sync();
        }
        zm_core::io_uring::fdatasync_ordered_pair(&self.file, &other.file)?;
        Ok(())
    }
    pub(super) fn create_temp(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(Self {
            file,
            magic,
            length: 0,
            frames: 0,
            domain: domain(identity),
        })
    }

    pub(super) fn open_existing(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        length: u64,
        frames: u64,
    ) -> Result<Self> {
        let file = OpenOptions::new().read(true).append(true).open(path)?;
        Ok(Self {
            file,
            magic,
            length,
            frames,
            domain: domain(identity),
        })
    }

    pub(super) fn sync_all(&self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if self.magic == SERIES && std::env::var_os("ZM_TEST_FAIL_SERIES_SYNC").is_some() {
            return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
        }
        self.file.sync_data()?;
        Ok(())
    }
    pub fn sync_handle(&self) -> Result<File> {
        Ok(self.file.try_clone()?)
    }
}

fn rollback_pair(defs: &Journal, wal: &Journal) {
    // Always roll back `wal` first. Only roll back `defs` when `wal` never grew
    // beyond `wal.length`; if `wal` already received bytes (e.g. `FSYNC(wal)` failed
    // after `defs` was durably synced), keeping `defs` intact guarantees `wal` can
    // never reference truncated series definitions even across a power cut.
    let wal_grew = wal
        .file
        .metadata()
        .map(|m| m.len() != wal.length)
        .unwrap_or(true);
    let _ = wal.file.set_len(wal.length);
    if !wal_grew {
        let _ = defs.file.set_len(defs.length);
    }
}

fn write_frame(file: &mut impl Write, header: &[u8], data: &[u8]) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    let mut parts = &mut [IoSlice::new(header), IoSlice::new(data)][..];
    while !parts.is_empty() {
        match file.write_vectored(parts) {
            Ok(0) => return Err(Error::from(ErrorKind::WriteZero)),
            Ok(n) => IoSlice::advance_slices(&mut parts, n),
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[inline]
pub fn le_u32(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}
#[inline]
pub fn le_u64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

pub fn read_tail(f: &mut File, n: usize) -> Result<Vec<u8>> {
    f.seek(SeekFrom::End(-(n as i64)))?;
    let mut b = vec![0; n];
    f.read_exact(&mut b)?;
    Ok(b)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn short_writes_and_interrupts_never_duplicate_part_of_a_frame() {
        struct Short(Vec<u8>, bool);
        impl Write for Short {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.1 = !self.1;
                if self.1 {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let len = buf.len().min(3);
                self.0.extend_from_slice(&buf[..len]);
                Ok(len)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut sink = Short(vec![], false);
        write_frame(&mut sink, b"header!", b"first").unwrap();
        write_frame(&mut sink, b"header!", b"").unwrap();
        assert_eq!(&sink.0, b"header!firstheader!");
        assert_eq!(
            write_frame(&mut &mut [0u8; 3][..], b"abcd", b"123")
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::WriteZero
        );
    }
    #[test]
    fn torn_append_does_not_discard_prior_acks_or_hide_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal");
        let mut j = Journal::new(dir.path(), "wal", WAL).unwrap();
        j.append(b"accepted").unwrap();
        j.sync().unwrap();
        let safe = j.length;
        j.append(b"torn").unwrap();
        j.file.set_len(j.length - 1).unwrap();
        drop(j);
        assert!(Journal::recover(&path, WAL, false, |_| Ok(())).is_err());
        let mut replayed = Vec::new();
        let mut j = Journal::recover(&path, WAL, true, |d| {
            replayed.extend_from_slice(d);
            Ok(())
        })
        .unwrap();
        assert_eq!(replayed, b"accepted");
        assert_eq!(j.length, safe);
        j.append(b"next").unwrap();
        drop(j);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[HEADER] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        assert!(Journal::recover(&path, WAL, true, |_| Ok(())).is_err());
    }

    #[test]
    fn batched_recovery_matches_active_tail_truncation_and_domain_binding() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("series.log");
        let id = crate::tenant::Identity {
            cluster: "c".into(),
            tenant: "42".parse().unwrap(),
            shard: 1,
            dictionary: 7,
        };
        let wrong_id = crate::tenant::Identity {
            shard: 2,
            ..id.clone()
        };
        let mut j = Journal::new_bound(dir.path(), "series.log", SERIES, Some(&id)).unwrap();
        j.append(b"frame-0").unwrap();
        j.append(b"frame-1").unwrap();
        let safe = j.length;
        j.append(b"torn-tail").unwrap();
        j.file.set_len(j.length - 3).unwrap();
        drop(j);

        // Wrong domain must be rejected.
        assert!(
            Journal::recover_bound_batched(&path, SERIES, Some(&wrong_id), true, 16, |_| Ok(()))
                .is_err()
        );
        // Sealed recovery must reject torn tail.
        assert!(
            Journal::recover_bound_batched(&path, SERIES, Some(&id), false, 16, |_| Ok(()))
                .is_err()
        );
        // Active recovery truncates torn tail and allows clean subsequent appends.
        let mut seen = Vec::new();
        let mut j = Journal::recover_bound_batched(&path, SERIES, Some(&id), true, 4, |batch| {
            for frame in batch {
                ensure!(crc32fast::hash(&frame.data) == frame.crc);
                seen.push(frame.data);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, vec![b"frame-0".to_vec(), b"frame-1".to_vec()]);
        assert_eq!(j.length, safe);
        j.append(b"frame-2").unwrap();
        drop(j);
        let mut replayed = Vec::new();
        Journal::recover_bound(&path, SERIES, Some(&id), false, |d| {
            replayed.push(d.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(
            replayed,
            vec![
                b"frame-0".to_vec(),
                b"frame-1".to_vec(),
                b"frame-2".to_vec()
            ]
        );
    }

    #[test]
    fn append_pair_synced_rollback_never_truncates_synced_defs_when_wal_grew() {
        let dir = tempfile::tempdir().unwrap();

        // 1. If `defs` fails (read-only fd), IOSQE_IO_LINK cancels `wal` untouched.
        let mut defs_ok = Journal::new(dir.path(), "defs1.log", SERIES).unwrap();
        defs_ok.append(b"d0").unwrap();
        defs_ok.sync().unwrap();
        let defs1_safe = defs_ok.length;
        drop(defs_ok);
        let mut defs_ro = Journal {
            file: File::open(dir.path().join("defs1.log")).unwrap(),
            magic: SERIES,
            length: defs1_safe,
            frames: 1,
            domain: Vec::new(),
        };
        let mut wal1 = Journal::new(dir.path(), "wal1.log", WAL).unwrap();
        assert!(Journal::append_pair_synced(&mut defs_ro, b"d1", &mut wal1, b"w0").is_err());
        assert_eq!(wal1.file.metadata().unwrap().len(), 0);
        assert_eq!(wal1.length, 0);

        // 2. If `defs` succeeds and `wal` fails without growing (read-only fd), `defs` rolls back.
        let mut defs2 = Journal::new(dir.path(), "defs2.log", SERIES).unwrap();
        defs2.append(b"d0").unwrap();
        defs2.sync().unwrap();
        let defs2_safe = defs2.length;
        let wal2_init = Journal::new(dir.path(), "wal2.log", WAL).unwrap();
        drop(wal2_init);
        let mut wal2_ro = Journal {
            file: File::open(dir.path().join("wal2.log")).unwrap(),
            magic: WAL,
            length: 0,
            frames: 0,
            domain: Vec::new(),
        };
        assert!(Journal::append_pair_synced(&mut defs2, b"d1", &mut wal2_ro, b"w0").is_err());
        assert_eq!(defs2.file.metadata().unwrap().len(), defs2_safe);
        assert_eq!(defs2.length, defs2_safe);

        // 3. If `defs` was synced and `wal` ALREADY grew past `wal.length` (e.g. FSYNC(wal) EIO),
        //    `rollback_pair` truncates `wal` first and leaves `defs` intact so `wal` can never
        //    reference truncated definitions.
        let mut defs3 = Journal::new(dir.path(), "defs3.log", SERIES).unwrap();
        let wal3 = Journal::new(dir.path(), "wal3.log", WAL).unwrap();
        defs3.append(b"d0").unwrap();
        defs3.sync().unwrap();
        let defs3_base = defs3.length;
        // Simulate writes that landed on disk before `FSYNC(wal)` returned EIO (lengths not yet bumped).
        let mut defs3_writer = defs3.file.try_clone().unwrap();
        defs3_writer.write_all(b"synced-defs-frame").unwrap();
        defs3_writer.sync_data().unwrap();
        let defs3_after_write = defs3.file.metadata().unwrap().len();
        assert!(defs3_after_write > defs3_base);
        let mut wal3_writer = wal3.file.try_clone().unwrap();
        wal3_writer.write_all(b"partial-wal-frame").unwrap();
        assert!(wal3.file.metadata().unwrap().len() > wal3.length);

        rollback_pair(&defs3, &wal3);
        assert_eq!(wal3.file.metadata().unwrap().len(), wal3.length);
        assert_eq!(
            defs3.file.metadata().unwrap().len(),
            defs3_after_write,
            "defs must stay intact when wal grew before error"
        );
    }
}

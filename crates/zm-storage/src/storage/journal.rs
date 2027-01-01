//! Framing shared by the append-only series dictionary and the rotating WAL.
use anyhow::{Context, Result, bail, ensure};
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
    next: u64,
    cur: Vec<u8>,
    pos: usize,
    in_flight: Option<zm_core::io_uring::PipelinedRead<'a>>,
    spare: Vec<u8>,
}

impl<'a> PipelinedChunkReader<'a> {
    fn new(file: &'a File, size: u64) -> std::io::Result<Self> {
        let mut r = Self {
            file,
            size,
            next: 0,
            cur: Vec::new(),
            pos: 0,
            in_flight: None,
            spare: Vec::new(),
        };
        if size > 0 {
            r.submit_next()?;
            r.cur = r.in_flight.take().unwrap().finish()?.into_slab();
            r.submit_next()?;
        }
        Ok(r)
    }
    fn submit_next(&mut self) -> std::io::Result<()> {
        if self.next < self.size {
            let len = (self.size - self.next).min(RECOVER_CHUNK_BYTES as u64) as usize;
            let plan = [zm_core::io_uring::OwnedReadPlan {
                offset: self.next,
                len,
            }];
            self.in_flight = Some(zm_core::io_uring::submit_reads(
                self.file,
                &plan,
                std::mem::take(&mut self.spare),
            )?);
            self.next += len as u64;
        }
        Ok(())
    }
    fn read_exact(&mut self, mut dst: &mut [u8]) -> std::io::Result<()> {
        while !dst.is_empty() {
            if self.pos == self.cur.len() {
                self.spare = std::mem::take(&mut self.cur);
                self.pos = 0;
                let Some(flight) = self.in_flight.take() else {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF reading journal",
                    ));
                };
                self.cur = flight.finish()?.into_slab();
                self.submit_next()?;
            }
            let take = (self.cur.len() - self.pos).min(dst.len());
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
            Ok(Self::Pipelined(PipelinedChunkReader::new(file, size)?))
        } else {
            Ok(Self::Buffered(BufReader::with_capacity(1 << 20, file)))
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
    identity.map_or_else(Vec::new, |id| {
        [
            &id.tenant.get().to_le_bytes()[..],
            &id.shard.to_le_bytes(),
            &id.dictionary.to_le_bytes(),
        ]
        .concat()
    })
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

fn is_torn_active_header(
    r: &mut JournalReader<'_>,
    header: &[u8],
    magic: [u8; 4],
    domain: &[u8],
    mut rem: u64,
) -> Result<bool> {
    if header[..4] == magic
        && header[HEADER..] != *domain
        && checksum(header) == le_u32(&header[16..])
    {
        return Ok(false);
    }
    let prefix_ok = header.iter().all(|&b| b == 0)
        || (header.last() == Some(&0)
            && (header[..4] == magic
                || header
                    .iter()
                    .take_while(|&&b| b != 0)
                    .enumerate()
                    .all(|(i, &b)| i < 4 && b == magic[i])));
    if !prefix_ok {
        return Ok(false);
    }
    let mut chunk = [0u8; 8192];
    while rem > 0 {
        let take = (rem as usize).min(chunk.len());
        r.read_exact(&mut chunk[..take])?;
        if !chunk[..take].iter().all(|&b| b == 0) {
            return Ok(false);
        }
        rem -= take as u64;
    }
    Ok(true)
}

pub struct Journal {
    file: File,
    magic: [u8; 4],
    pub length: u64,
    pub frames: u64,
    domain: Vec<u8>,
}

impl Journal {
    pub fn new_bound(
        dir: &Path,
        name: &str,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
    ) -> Result<Self> {
        Self::create(dir, name, magic, identity, true)
    }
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
    pub fn recover_bound(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        active: bool,
        mut apply: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        Self::recover_inner(path, magic, identity, active, |length, crc, data| {
            ensure!(
                crc32fast::hash(&data) == crc,
                "journal checksum mismatch at {length}"
            );
            apply(&data).with_context(|| format!("invalid frame at {length}"))
        })
    }
    pub fn recover_bound_batched(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        active: bool,
        batch_bytes: usize,
        mut apply_batch: impl FnMut(Vec<RawFrame>) -> Result<()>,
    ) -> Result<Self> {
        let (mut batch, mut queued) = (Vec::new(), 0usize);
        let j = Self::recover_inner(path, magic, identity, active, |offset, crc, data| {
            queued += data.len();
            batch.push(RawFrame { offset, crc, data });
            if queued >= batch_bytes || batch.len() >= 64 {
                apply_batch(std::mem::take(&mut batch))?;
                queued = 0;
            }
            Ok(())
        })?;
        if !batch.is_empty() {
            apply_batch(batch)?;
        }
        Ok(j)
    }
    fn recover_inner(
        path: &Path,
        magic: [u8; 4],
        identity: Option<&crate::tenant::Identity>,
        active: bool,
        mut on_frame: impl FnMut(u64, u32, Vec<u8>) -> Result<()>,
    ) -> Result<Self> {
        let domain = domain(identity);
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open journal {}", path.display()))?;
        let size = file.metadata()?.len();
        let mut r = JournalReader::open(&file, size)?;
        let (mut length, mut frames, mut pos, mut tail) =
            (0u64, 0u64, 0u64, None::<(u64, u64, u32, Vec<u8>)>);
        let mut header = vec![0u8; HEADER + domain.len()];
        while size - pos >= header.len() as u64 {
            r.read_exact(&mut header)?;
            if !(header[..4] == magic
                && header[HEADER..] == domain
                && checksum(&header) == le_u32(&header[16..]))
            {
                if active
                    && is_torn_active_header(
                        &mut r,
                        &header,
                        magic,
                        &domain,
                        size - pos - header.len() as u64,
                    )?
                {
                    break;
                }
                bail!("journal header corrupt at {pos}");
            }
            let n = le_u32(&header[4..]) as usize;
            let expected_seq = frames + u64::from(tail.is_some());
            ensure!(
                n <= MAX_FRAME && le_u32(&header[8..]) == expected_seq as u32,
                "invalid journal length or sequence at {pos}"
            );
            if let Some((off, end, crc, data)) = tail.take() {
                on_frame(off, crc, data)?;
                (length, frames) = (end, frames + 1);
            }
            let frame_len = (header.len() + n) as u64;
            if size - pos < frame_len {
                break;
            }
            let mut data = vec![0u8; n];
            r.read_exact(&mut data)?;
            tail = Some((pos, pos + frame_len, le_u32(&header[12..]), data));
            pos += frame_len;
        }
        if let Some((off, end, crc, data)) = tail {
            if crc32fast::hash(&data) == crc {
                on_frame(off, crc, data)?;
                (length, frames) = (end, frames + 1);
            } else if !active {
                bail!("journal checksum mismatch at {off}");
            }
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
        let h = &mut buf[..HEADER + self.domain.len()];
        h[HEADER..].copy_from_slice(&self.domain);
        h[..4].copy_from_slice(&self.magic);
        h[4..8].copy_from_slice(&(data.len() as u32).to_le_bytes());
        h[8..12].copy_from_slice(&(self.frames as u32).to_le_bytes());
        h[12..16].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
        let crc = checksum(h);
        h[16..20].copy_from_slice(&crc.to_le_bytes());
        Ok(h)
    }
    fn commit_frame(&mut self, hlen: usize, dlen: usize) {
        self.length += (dlen + hlen) as u64;
        self.frames += 1;
    }
    pub fn append(&mut self, data: &[u8]) -> Result<()> {
        let mut buf = [0u8; HEADER + 20];
        let header = self.encode_header(data, &mut buf)?;
        #[cfg(feature = "fault-injection")]
        if self.magic == WAL && std::env::var("ZM_TEST_KILL_AT").as_deref() == Ok("wal_header") {
            self.file.write_all(header)?;
            super::crash_at("wal_header");
            bail!("failed to inject WAL interruption");
        }
        if let Err(err) = write_frame(&mut self.file, header, data) {
            let _ = self.file.set_len(self.length);
            return Err(err.into());
        }
        self.commit_frame(header.len(), data.len());
        Ok(())
    }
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
        self.commit_frame(header.len(), data.len());
        Ok(())
    }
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
        let (mut db, mut wb) = ([0u8; HEADER + 20], [0u8; HEADER + 20]);
        let (dh, wh) = (
            defs.encode_header(defs_data, &mut db)?,
            wal.encode_header(wal_data, &mut wb)?,
        );
        if let Err(err) = zm_core::io_uring::write_defs_then_wal_synced(
            &defs.file, dh, defs_data, &wal.file, wh, wal_data,
        ) {
            rollback_pair(defs, wal);
            return Err(err.into());
        }
        defs.commit_frame(dh.len(), defs_data.len());
        wal.commit_frame(wh.len(), wal_data.len());
        Ok(())
    }
    pub(super) fn sync_pair_with(&self, other: &Journal) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if fault_injection_active() {
            self.sync()?;
            return other.sync();
        }
        Ok(zm_core::io_uring::fdatasync_ordered_pair(
            &self.file,
            &other.file,
        )?)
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
        Ok(self.file.sync_all()?)
    }
    pub fn sync(&self) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        if self.magic == SERIES && std::env::var_os("ZM_TEST_FAIL_SERIES_SYNC").is_some() {
            return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
        }
        Ok(self.file.sync_data()?)
    }
    pub fn sync_handle(&self) -> Result<File> {
        Ok(self.file.try_clone()?)
    }
}

fn rollback_pair(defs: &Journal, wal: &Journal) {
    let wal_grew = wal.file.metadata().map_or(true, |m| m.len() != wal.length);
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
impl Journal {
    pub fn new(dir: &Path, name: &str, magic: [u8; 4]) -> Result<Self> {
        Self::new_bound(dir, name, magic, None)
    }
    pub fn recover(
        path: &Path,
        magic: [u8; 4],
        active: bool,
        apply: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<Self> {
        Self::recover_bound(path, magic, None, active, apply)
    }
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

        assert!(
            Journal::recover_bound_batched(&path, SERIES, Some(&wrong_id), true, 16, |_| Ok(()))
                .is_err()
        );
        assert!(
            Journal::recover_bound_batched(&path, SERIES, Some(&id), false, 16, |_| Ok(()))
                .is_err()
        );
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

        let mut defs3 = Journal::new(dir.path(), "defs3.log", SERIES).unwrap();
        let wal3 = Journal::new(dir.path(), "wal3.log", WAL).unwrap();
        defs3.append(b"d0").unwrap();
        defs3.sync().unwrap();
        let defs3_base = defs3.length;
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

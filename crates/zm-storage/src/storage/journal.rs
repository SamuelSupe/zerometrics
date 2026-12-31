//! Framing shared by the append-only series dictionary and the rotating WAL.
use anyhow::{Context, Result, ensure};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, IoSlice, Read, Seek, SeekFrom, Write},
    path::Path,
};

const HEADER: usize = 20;
pub(super) const MAX_FRAME: usize = 256 * 1024 * 1024;
pub const SERIES: [u8; 4] = *b"ZMS3";
pub const WAL: [u8; 4] = *b"ZMW3";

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
        let mut r = BufReader::with_capacity(1024 * 1024, &file);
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
        let mut r = BufReader::with_capacity(1024 * 1024, &file);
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
    pub fn append(&mut self, data: &[u8]) -> Result<()> {
        ensure!(data.len() <= MAX_FRAME, "frame is too large");
        ensure!(
            self.frames <= u32::MAX as u64,
            "journal frame sequence overflow"
        );
        let mut buf = [0u8; HEADER + 20];
        let header = &mut buf[..HEADER + self.domain.len()];
        header[HEADER..].copy_from_slice(&self.domain);
        header[..4].copy_from_slice(&self.magic);
        header[4..8].copy_from_slice(&(data.len() as u32).to_le_bytes());
        header[8..12].copy_from_slice(&(self.frames as u32).to_le_bytes());
        header[12..16].copy_from_slice(&crc32fast::hash(data).to_le_bytes());
        let crc = checksum(header);
        header[16..20].copy_from_slice(&crc.to_le_bytes());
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
}

use super::{
    head::Last,
    journal::{self, atomic_file, le_u32, le_u64},
    segment::{Part, Segment},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
    sync::Arc,
};

/// Smooth large background files in small increments so their writeback
/// does not monopolize the device used for quorum commits.
pub struct Pacer {
    rate: usize,
    bytes: usize,
    dirty: usize,
    since: std::time::Instant,
}
impl Pacer {
    pub fn new(mib: usize) -> Self {
        Self {
            rate: mib.saturating_mul(1 << 20),
            bytes: 0,
            dirty: 0,
            since: std::time::Instant::now(),
        }
    }
    pub fn chunk_size(&self) -> usize {
        if self.rate == 0 {
            usize::MAX
        } else {
            512 << 10
        }
    }
    pub fn account(&mut self, file: &File, bytes: usize) -> std::io::Result<()> {
        self.pace(Some(file), bytes)
    }
    pub fn account_read(&mut self, bytes: usize) -> std::io::Result<()> {
        self.pace(None, bytes)
    }
    /// Drain dirty pages of an unpublished file without forcing a device
    /// cache flush per chunk. This is only backpressure. The final file and
    /// directory fsyncs are mandatory before publishing any reference.
    pub fn writeback(file: &File) -> std::io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER;
            // SAFETY: the descriptor is borrowed for the duration of the
            // syscall. A zero length selects all dirty pages up to EOF.
            if unsafe { libc::sync_file_range(file.as_raw_fd(), 0, 0, flags) } == 0 {
                return Ok(());
            }
            let error = std::io::Error::last_os_error();
            if !matches!(
                error.raw_os_error(),
                Some(libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL | libc::EPERM)
            ) {
                return Err(error);
            }
        }
        file.sync_data()
    }
    fn pace(&mut self, file: Option<&File>, bytes: usize) -> std::io::Result<()> {
        if self.rate == 0 {
            return Ok(());
        }
        // Space out writes more often than we drain the page cache. This
        // cuts the burst size without multiplying fallback fdatasyncs.
        if let Some(file) = file {
            self.dirty += bytes;
            if self.dirty >= 2 << 20 {
                Self::writeback(file)?;
                self.dirty = 0;
            }
        }
        self.bytes += bytes;
        if self.bytes >= self.chunk_size() {
            let interval = std::time::Duration::from_secs_f64(self.bytes as f64 / self.rate as f64);
            if let Some(wait) = interval.checked_sub(self.since.elapsed()) {
                std::thread::sleep(wait);
            }
            self.since = std::time::Instant::now();
            self.bytes = 0;
        }
        Ok(())
    }
}

pub const MANIFEST: &str = "MANIFEST";
const LAST_V2: &[u8; 8] = b"ZMLAST02";
const LAST_ROWS: usize = 65_536;
pub fn wal_name(n: u64) -> String {
    format!("wal-{n:016x}.log")
}
pub fn last_name(n: u64) -> String {
    format!("latest-{n:016x}.idx")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    format: u32,
    pub identity: Option<crate::tenant::Identity>,
    pub through: u64,
    pub count: u64,
    pub series: usize,
    pub parts: Vec<Part>,
    #[serde(default)]
    pub tiers: super::rollup::Stored,
    pub book: super::object::Book,
    pub births: (i64, u64),
    #[serde(default)]
    pub retained_from: Option<i64>,
    #[serde(default)]
    pub boundary: Option<Part>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            format: 3,
            identity: None,
            through: 0,
            count: 0,
            series: 0,
            parts: vec![],
            tiers: Default::default(),
            book: Default::default(),
            births: (0, 0),
            retained_from: None,
            boundary: None,
        }
    }
}

impl Manifest {
    pub(super) fn empty(identity: Option<crate::tenant::Identity>) -> Self {
        Self {
            identity,
            ..Default::default()
        }
    }
    pub fn open(dir: &Path) -> Result<Self> {
        Self::open_for(dir, None)
    }
    pub fn open_for(dir: &Path, identity: Option<&crate::tenant::Identity>) -> Result<Self> {
        let path = dir.join(MANIFEST);
        if !path.try_exists()? {
            let fresh = Self::empty(identity.cloned());
            ensure!(
                !dir.join("series.log").exists() && wals(dir, 0)?.is_empty(),
                "missing manifest in existing database"
            );
            fresh.publish(dir)?;
            return Ok(fresh);
        }
        let bytes = fs::read(&path)?;
        ensure!(
            bytes.len() >= 4 && crc32fast::hash(&bytes[4..]) == le_u32(&bytes),
            "bad manifest checksum"
        );
        let m: Self = serde_json::from_slice(&bytes[4..])?;
        ensure!(m.format == 3, "unsupported storage format {}", m.format);
        Ok(m)
    }
    pub(super) fn encoded(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![0; 4];
        serde_json::to_writer(&mut bytes, self)?;
        let crc = crc32fast::hash(&bytes[4..]);
        bytes[..4].copy_from_slice(&crc.to_le_bytes());
        Ok(bytes)
    }
    pub fn publish(&self, dir: &Path) -> Result<()> {
        let bytes = self.encoded()?;
        atomic_file(dir, MANIFEST, |f| {
            f.write_all(&bytes)?;
            Ok(())
        })
    }
    pub(super) fn mount(&self, config: &crate::config::Config) -> Result<Vec<Arc<Segment>>> {
        if self.book.raw.is_empty() {
            return self.load_parts(&config.data_dir);
        }
        let mut seen = 0;
        let mut out = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            let segment = if let Some(remote) = self.book.raw.get(&part.file) {
                seen += 1;
                let src = super::object::raw::Source::new(config, remote.clone())?;
                Segment::remote(part.clone(), src)?
            } else {
                Segment::open(&config.data_dir, part.clone())?
            };
            out.push(Arc::new(segment));
        }
        ensure!(seen == self.book.raw.len(), "dangling raw manifest entry");
        Ok(out)
    }
    pub fn load_parts(&self, dir: &Path) -> Result<Vec<Arc<Segment>>> {
        self.parts
            .iter()
            .cloned()
            .map(|p| Segment::open(dir, p).map(Arc::new))
            .collect()
    }
    pub fn load_latest(&self, dir: &Path, series: usize) -> Result<Vec<Last>> {
        ensure!(self.series <= series, "series dictionary is incomplete");
        let mut out = Vec::with_capacity(series);
        if self.through != 0 {
            let mut f = File::open(dir.join(last_name(self.through)))?;
            // Version 1 had no header, just fixed-width entries and one CRC.
            let mut magic = [0; 8];
            let compressed = f.read_exact(&mut magic).is_ok() && &magic == LAST_V2;
            if !compressed {
                let expected = (self.series as u64)
                    .checked_mul(12)
                    .and_then(|v| v.checked_add(4))
                    .context("latest index length overflow")?;
                ensure!(f.metadata()?.len() == expected, "bad latest index length");
                std::io::Seek::rewind(&mut f)?;
            }
            let mut buf = vec![0; 12 * LAST_ROWS];
            let mut packed = Vec::new();
            let mut crc = crc32fast::Hasher::new();
            while out.len() < self.series {
                let n = (self.series - out.len()).min(LAST_ROWS);
                let chunk = &mut buf[..n * 12];
                if compressed {
                    let mut length = [0; 4];
                    f.read_exact(&mut length)?;
                    let size = le_u32(&length) as usize;
                    ensure!(
                        size <= lz4_flex::block::get_maximum_output_size(chunk.len()),
                        "invalid latest index block length"
                    );
                    packed.resize(size, 0);
                    f.read_exact(&mut packed)?;
                    ensure!(
                        lz4_flex::block::decompress_into(&packed, chunk)? == chunk.len(),
                        "short latest index block"
                    );
                } else {
                    f.read_exact(chunk)?;
                }
                crc.update(chunk);
                for item in chunk.as_chunks::<12>().0 {
                    let meta = le_u32(&item[8..]);
                    out.push(Last {
                        ts: le_u64(item) as i64,
                        sub_ns: meta & 0xffffff,
                        flags: meta >> 24,
                    });
                }
            }
            f.read_exact(&mut buf[..4])?;
            ensure!(crc.finalize() == le_u32(&buf), "bad latest index checksum");
            ensure!(f.read(&mut buf[..1])? == 0, "trailing latest index bytes");
        }
        out.resize(series, Last::default());
        Ok(out)
    }
}

pub fn write_latest(dir: &Path, n: u64, last: &[Last]) -> Result<()> {
    atomic_file(dir, &last_name(n), |file| {
        let mut crc = crc32fast::Hasher::new();
        file.write_all(LAST_V2)?;
        let mut buf = Vec::with_capacity(12 * LAST_ROWS);
        let mut packed = vec![0; lz4_flex::block::get_maximum_output_size(12 * LAST_ROWS)];
        for chunk in last.chunks(LAST_ROWS) {
            buf.clear();
            for l in chunk {
                buf.extend_from_slice(&l.ts.to_le_bytes());
                buf.extend_from_slice(&(l.sub_ns | l.flags << 24).to_le_bytes());
            }
            crc.update(&buf);
            let n = lz4_flex::block::compress_into(&buf, &mut packed)?;
            file.write_all(&(n as u32).to_le_bytes())?;
            file.write_all(&packed[..n])?;
        }
        file.write_all(&crc.finalize().to_le_bytes())?;
        Ok(())
    })
}

pub fn wals(dir: &Path, through: u64) -> Result<Vec<u64>> {
    let mut ids = vec![];
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(s) = name
            .to_str()
            .and_then(|s| s.strip_prefix("wal-"))
            .and_then(|s| s.strip_suffix(".log"))
        else {
            continue;
        };
        let id = u64::from_str_radix(s, 16).context("invalid WAL filename")?;
        if id > through {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    for (i, id) in ids.iter().enumerate() {
        ensure!(
            through.checked_add(i as u64 + 1) == Some(*id),
            "gap in WAL sequence after checkpoint {through}"
        );
    }
    Ok(ids)
}

/// All newly published files are fsynced before the manifest. Unlink is safe
/// afterwards because existing readers hold open file descriptors.
pub fn remove(dir: &Path, name: &str) {
    if let Err(e) = fs::remove_file(dir.join(name))
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%e,name,"cannot reclaim obsolete file");
    }
}

pub fn cleanup(dir: &Path, m: &Manifest, durable: bool) -> Result<()> {
    let live: std::collections::HashSet<_> = m
        .parts
        .iter()
        .filter(|p| !m.book.raw.contains_key(&p.file))
        .chain(m.boundary.iter())
        .chain(m.tiers.values().flat_map(|t| t.windows.values().flatten()))
        .map(|p| p.file.as_str())
        .collect();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(stem) = s.strip_suffix(".zms")
            && !live.contains(s)
            && let Some((kind, body)) = stem.split_once('-')
            && matches!(kind, "part" | "tier" | "prefix" | "retained")
            && body.split('-').all(|part| {
                !part.is_empty()
                    && (part == "restore" || part.bytes().all(|b| b.is_ascii_hexdigit()))
            })
        {
            remove(dir, s);
        }
        for (prefix, suffix, limit) in [
            ("wal-", ".log", m.through),
            ("latest-", ".idx", m.through.saturating_sub(1)),
        ] {
            if s.strip_prefix(prefix)
                .and_then(|x| x.strip_suffix(suffix))
                .is_some_and(|x| {
                    x.len() == 16 && u64::from_str_radix(x, 16).is_ok_and(|id| id <= limit)
                })
            {
                remove(dir, s);
            }
        }
    }
    if durable {
        journal::sync_dir(dir)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_reclaims_restore_and_hex_segments_while_preserving_live_files() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = Manifest {
            through: 3,
            ..Default::default()
        };
        m.parts.push(Part {
            file: "part-0000000000000003-0.zms".into(),
            level: 0,
            late: false,
            count: 1,
            min: 1,
            max: 1,
            size: 20,
        });
        let obsolete = [
            "part-0000000000000001-0.zms",
            "part-restore-0-1.zms",
            "prefix-restore.zms",
            "retained-restore.zms",
            "tier-restore-1.zms",
            "prefix-0.zms",
            "retained-0.zms",
            "wal-0000000000000003.log",
            "latest-0000000000000002.idx",
        ];
        let keep = [
            "part-0000000000000003-0.zms",
            "wal-0000000000000004.log",
            "latest-0000000000000003.idx",
            "unrelated.txt",
        ];
        for name in obsolete.iter().chain(keep.iter()) {
            fs::write(dir.path().join(name), b"x").unwrap();
        }
        cleanup(dir.path(), &m, false).unwrap();
        for name in obsolete {
            assert!(!dir.path().join(name).exists(), "{name} should be removed");
        }
        for name in keep {
            assert!(dir.path().join(name).exists(), "{name} should remain");
        }
    }

    #[test]
    fn corrupt_manifest_latest_and_wal_gaps_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        // Corrupt manifest checksum.
        fs::write(dir.path().join(MANIFEST), b"bad").unwrap();
        assert!(Manifest::open(dir.path()).is_err());

        // WAL sequence gap after checkpoint 2 (missing wal-3, present wal-4).
        let gap_dir = tempfile::tempdir().unwrap();
        fs::write(gap_dir.path().join(wal_name(4)), b"").unwrap();
        assert!(wals(gap_dir.path(), 2).is_err());

        // Corrupt latest index checksum and trailing bytes.
        let latest_dir = tempfile::tempdir().unwrap();
        let rows = [Last {
            ts: 100,
            sub_ns: 7,
            flags: 2,
        }];
        write_latest(latest_dir.path(), 1, &rows).unwrap();
        let m = Manifest {
            through: 1,
            series: 1,
            ..Default::default()
        };
        assert_eq!(m.load_latest(latest_dir.path(), 2).unwrap()[0], rows[0]);

        let idx_path = latest_dir.path().join(last_name(1));
        let mut bytes = fs::read(&idx_path).unwrap();
        bytes.push(0);
        fs::write(&idx_path, &bytes).unwrap();
        assert!(m.load_latest(latest_dir.path(), 1).is_err());
        bytes.pop();
        let last_pos = bytes.len() - 1;
        bytes[last_pos] ^= 1;
        fs::write(&idx_path, &bytes).unwrap();
        assert!(m.load_latest(latest_dir.path(), 1).is_err());
    }
}

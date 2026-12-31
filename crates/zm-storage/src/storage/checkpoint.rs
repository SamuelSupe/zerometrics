use super::{
    head::{LAST_PAGE, Last, LatestSummary},
    journal::{self, atomic_file, le_u32, le_u64},
    segment::{Part, Segment},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::Write,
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
const LAST_V3: &[u8; 8] = b"ZMLAST03";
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
    pub fn load_latest(&self, dir: &Path, series: usize) -> Result<LatestSummary> {
        ensure!(self.series <= series, "series dictionary is incomplete");
        let mut summary = LatestSummary::new(series);
        if self.through != 0 {
            let bytes = fs::read(dir.join(last_name(self.through)))?;
            ensure!(bytes.len() >= 24, "short latest index");
            ensure!(&bytes[..8] == LAST_V3, "unsupported latest index format");
            let payload = &bytes[8..bytes.len() - 4];
            let expected_crc = le_u32(&bytes[bytes.len() - 4..]);
            ensure!(
                crc32fast::hash(payload) == expected_crc,
                "bad latest index checksum"
            );
            let mut pos = 0usize;
            ensure!(payload.len() >= 12, "truncated latest index header");
            let stored_series = le_u64(&payload[pos..]) as usize;
            pos += 8;
            ensure!(stored_series == self.series, "latest index series mismatch");
            let num_pages = le_u32(&payload[pos..]) as usize;
            pos += 4;
            ensure!(
                num_pages == stored_series.div_ceil(LAST_PAGE),
                "latest index page count mismatch"
            );
            let page_bytes = num_pages
                .checked_mul(8)
                .context("latest index page length overflow")?;
            ensure!(
                payload.len() >= pos + page_bytes + 4,
                "truncated latest index pages"
            );
            for i in 0..num_pages {
                summary.page_max_ts[i] = le_u64(&payload[pos + i * 8..]) as i64;
            }
            pos += page_bytes;
            let num_special = le_u32(&payload[pos..]) as usize;
            pos += 4;
            let special_bytes = num_special
                .checked_mul(16)
                .context("latest index special length overflow")?;
            ensure!(
                payload.len() == pos + special_bytes,
                "trailing or truncated latest index bytes"
            );
            summary.special.reserve(num_special);
            for i in 0..num_special {
                let rec = &payload[pos + i * 16..pos + (i + 1) * 16];
                let id = le_u32(rec);
                let ts = le_u64(&rec[4..]) as i64;
                let meta = le_u32(&rec[12..]);
                ensure!(
                    (id as usize) < stored_series,
                    "latest index series id out of bounds"
                );
                summary.special.insert(
                    id,
                    Last {
                        ts,
                        sub_ns: meta & 0x00ff_ffff,
                        flags: meta >> 24,
                    },
                );
            }
        }
        Ok(summary)
    }
}

pub fn write_latest(dir: &Path, n: u64, summary: &LatestSummary) -> Result<()> {
    let num_pages = summary.series.div_ceil(LAST_PAGE);
    let mut special: Vec<(u32, Last)> = summary.special.iter().map(|(&id, &l)| (id, l)).collect();
    special.sort_unstable_by_key(|&(id, _)| id);

    let payload_len = 8 + 4 + num_pages * 8 + 4 + special.len() * 16;
    let mut buf = Vec::with_capacity(8 + payload_len + 4);
    buf.extend_from_slice(LAST_V3);
    buf.extend_from_slice(&(summary.series as u64).to_le_bytes());
    buf.extend_from_slice(&(num_pages as u32).to_le_bytes());
    for i in 0..num_pages {
        let ts = summary.page_max_ts.get(i).copied().unwrap_or(i64::MIN);
        buf.extend_from_slice(&ts.to_le_bytes());
    }
    buf.extend_from_slice(&(special.len() as u32).to_le_bytes());
    for (id, l) in special {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&l.ts.to_le_bytes());
        buf.extend_from_slice(&(l.sub_ns | (l.flags << 24)).to_le_bytes());
    }
    let crc = crc32fast::hash(&buf[8..]);
    buf.extend_from_slice(&crc.to_le_bytes());

    atomic_file(dir, &last_name(n), |file| {
        file.write_all(&buf)?;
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
        let mut summary = LatestSummary::new(1);
        let row = Last {
            ts: 100,
            sub_ns: 7,
            flags: 2,
        };
        summary.record(0, row);
        write_latest(latest_dir.path(), 1, &summary).unwrap();
        let m = Manifest {
            through: 1,
            series: 1,
            ..Default::default()
        };
        let loaded = m.load_latest(latest_dir.path(), 2).unwrap();
        assert_eq!(loaded.page_max_ts[0], 100);
        assert_eq!(loaded.get_persisted(0), row);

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

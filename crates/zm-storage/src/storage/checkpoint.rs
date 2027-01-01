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

/// Smooth background file writes so writeback never monopolizes quorum commits.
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
    pub fn writeback(file: &File) -> std::io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                | libc::SYNC_FILE_RANGE_WRITE
                | libc::SYNC_FILE_RANGE_WAIT_AFTER;
            // SAFETY: descriptor is borrowed for the syscall; len=0 selects up to EOF.
            if unsafe { libc::sync_file_range(file.as_raw_fd(), 0, 0, flags) } == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if !matches!(
                err.raw_os_error(),
                Some(libc::ENOSYS | libc::EOPNOTSUPP | libc::EINVAL | libc::EPERM)
            ) {
                return Err(err);
            }
        }
        file.sync_data()
    }
    fn pace(&mut self, file: Option<&File>, bytes: usize) -> std::io::Result<()> {
        if self.rate == 0 {
            return Ok(());
        }
        if let Some(f) = file {
            self.dirty += bytes;
            if self.dirty >= 2 << 20 {
                Self::writeback(f)?;
                self.dirty = 0;
            }
        }
        self.bytes += bytes;
        if self.bytes >= self.chunk_size() {
            if let Some(wait) =
                std::time::Duration::from_secs_f64(self.bytes as f64 / self.rate as f64)
                    .checked_sub(self.since.elapsed())
            {
                std::thread::sleep(wait);
            }
            (self.since, self.bytes) = (std::time::Instant::now(), 0);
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
        atomic_file(dir, MANIFEST, |f| Ok(f.write_all(&bytes)?))
    }
    pub(super) fn mount(&self, config: &crate::config::Config) -> Result<Vec<Arc<Segment>>> {
        if self.book.raw.is_empty() {
            return self.load_parts(&config.data_dir);
        }
        let (mut seen, mut out) = (0, Vec::with_capacity(self.parts.len()));
        for part in &self.parts {
            let seg = match self.book.raw.get(&part.file) {
                Some(remote) => {
                    seen += 1;
                    Segment::remote(
                        part.clone(),
                        super::object::raw::Source::new(config, remote.clone())?,
                    )?
                }
                None => Segment::open(&config.data_dir, part.clone())?,
            };
            out.push(Arc::new(seg));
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
        if self.through == 0 {
            return Ok(summary);
        }
        let bytes = fs::read(dir.join(last_name(self.through)))?;
        ensure!(
            bytes.len() >= 24 && &bytes[..8] == LAST_V3,
            "invalid latest index"
        );
        let payload = &bytes[8..bytes.len() - 4];
        ensure!(
            crc32fast::hash(payload) == le_u32(&bytes[bytes.len() - 4..]) && payload.len() >= 12,
            "bad latest index"
        );
        let (stored_series, num_pages) = (le_u64(payload) as usize, le_u32(&payload[8..]) as usize);
        ensure!(
            stored_series == self.series && num_pages == stored_series.div_ceil(LAST_PAGE),
            "latest index header mismatch"
        );
        let page_end = num_pages
            .checked_mul(8)
            .and_then(|n| n.checked_add(12))
            .context("latest index overflow")?;
        ensure!(
            payload.len() >= page_end + 4,
            "truncated latest index pages"
        );
        for (i, chunk) in payload[12..page_end].as_chunks::<8>().0.iter().enumerate() {
            summary.page_max_ts[i] = le_u64(chunk) as i64;
        }
        let num_special = le_u32(&payload[page_end..]) as usize;
        ensure!(
            payload.len()
                == page_end
                    + 4
                    + num_special
                        .checked_mul(16)
                        .context("latest index overflow")?,
            "invalid latest index length"
        );
        summary.special.reserve(num_special);
        for rec in payload[page_end + 4..].as_chunks::<16>().0 {
            let (id, ts, meta) = (le_u32(rec), le_u64(&rec[4..]) as i64, le_u32(&rec[12..]));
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
        Ok(summary)
    }
}

pub fn write_latest(dir: &Path, n: u64, summary: &LatestSummary) -> Result<()> {
    let num_pages = summary.series.div_ceil(LAST_PAGE);
    let mut special: Vec<_> = summary.special.iter().map(|(&id, &l)| (id, l)).collect();
    special.sort_unstable_by_key(|&(id, _)| id);
    let mut buf = Vec::with_capacity(28 + num_pages * 8 + special.len() * 16);
    buf.extend_from_slice(LAST_V3);
    buf.extend_from_slice(&(summary.series as u64).to_le_bytes());
    buf.extend_from_slice(&(num_pages as u32).to_le_bytes());
    for i in 0..num_pages {
        buf.extend_from_slice(
            &summary
                .page_max_ts
                .get(i)
                .copied()
                .unwrap_or(i64::MIN)
                .to_le_bytes(),
        );
    }
    buf.extend_from_slice(&(special.len() as u32).to_le_bytes());
    for (id, l) in special {
        buf.extend_from_slice(&id.to_le_bytes());
        buf.extend_from_slice(&l.ts.to_le_bytes());
        buf.extend_from_slice(&(l.sub_ns | (l.flags << 24)).to_le_bytes());
    }
    buf.extend_from_slice(&crc32fast::hash(&buf[8..]).to_le_bytes());
    atomic_file(dir, &last_name(n), |file| Ok(file.write_all(&buf)?))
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
    for (i, &id) in ids.iter().enumerate() {
        ensure!(
            through.checked_add(i as u64 + 1) == Some(id),
            "gap in WAL sequence after checkpoint {through}"
        );
    }
    Ok(ids)
}

pub fn remove(dir: &Path, name: &str) {
    if let Err(e) = fs::remove_file(dir.join(name))
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%e, name, "cannot reclaim obsolete file");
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
            && body.split('-').all(|p| {
                !p.is_empty() && (p == "restore" || p.bytes().all(|b| b.is_ascii_hexdigit()))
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
        fs::write(dir.path().join(MANIFEST), b"bad").unwrap();
        assert!(Manifest::open(dir.path()).is_err());

        let gap_dir = tempfile::tempdir().unwrap();
        fs::write(gap_dir.path().join(wal_name(4)), b"").unwrap();
        assert!(wals(gap_dir.path(), 2).is_err());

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

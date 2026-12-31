//! v6 Content-Addressed Storage (CAS) Blob Pool + Lightweight Manifest checkpoints.
//! Immutable `.zms` and `.idx` files are stored once in `root/blobs/<sha256>` and
//! hardlinked zero-copy both on checkpoint publication and on crash recovery.
//! Only lightweight manifests (`ZMSN06CS`) live in `root/snapshots/<sha256>`.
mod members;
use super::machine::tenant_path;
use super::{
    Orders,
    config::{Deployment, Shard, VERSION},
    machine::{Machine, State},
    wire::{self, Digest, Image, Order},
};
use crate::{storage::replica::Shared, tenant::TenantId};
use anyhow::{Context, Result, ensure};
use hashbrown::{HashMap, HashSet};
use ring::digest::{Context as ShaContext, SHA256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::{NamedTempFile, TempDir};

pub const PIECE: usize = 1024 * 1024;
const MAGIC_V6: &[u8; 8] = b"ZMSN06CS";

pub fn name(hash: &Digest) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn hash(path: &Path) -> Result<Digest> {
    let mut file = File::open(path)?;
    let mut h = ShaContext::new(&SHA256);
    let mut buf = vec![0; 256 << 10];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finish().as_ref().try_into()?)
}

fn hash_paced(path: &Path, pacer: &mut crate::storage::Pacer) -> Result<Digest> {
    let mut file = File::open(path)?;
    let mut h = ShaContext::new(&SHA256);
    let mut buf = vec![0; 256 << 10];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        pacer.account_read(n)?;
    }
    Ok(h.finish().as_ref().try_into()?)
}

struct ImageWriter<'a> {
    file: &'a mut NamedTempFile,
    sha: &'a mut ShaContext,
    pacer: crate::storage::Pacer,
}
impl Write for ImageWriter<'_> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let n = self
            .file
            .write(&data[..data.len().min(self.pacer.chunk_size())])?;
        self.sha.update(&data[..n]);
        self.pacer.account(self.file.as_file(), n)?;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub fn atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let dir = path.parent().context("missing parent")?;
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let mut f = NamedTempFile::new_in(dir)?;
    f.write_all(bytes)?;
    f.as_file().sync_all()?;
    f.persist(path)?;
    sync_dir(dir)
}

#[derive(Serialize, Deserialize)]
struct BlobRef {
    tenant: TenantId,
    name: String,
    digest: Digest,
    len: u64,
}

#[derive(Serialize, Deserialize)]
struct Header {
    version: u32,
    layout: Digest,
    shard: Shard,
    index: u64,
    #[serde(with = "wire::buffer")]
    state: Vec<u8>,
    series: BTreeMap<TenantId, u64>,
    manifests: BTreeMap<TenantId, Vec<u8>>,
    blobs: Vec<BlobRef>,
}

fn allowed(f: &str) -> bool {
    !f.is_empty()
        && f.len() <= 160
        && f.bytes()
            .all(|v| v.is_ascii_alphanumeric() || b".-_".contains(&v))
        && (matches!(f, "MANIFEST" | "series.log")
            || f.ends_with(".zms")
            || f.starts_with("latest-") && f.ends_with(".idx"))
}

pub(super) struct Cut {
    work: Option<Arc<TempDir>>,
    header: Header,
    parts: BTreeMap<TenantId, TenantCut>,
}

struct TenantCut {
    orders: Arc<parking_lot::RwLock<Orders>>,
    dictionary_bytes: u64,
    frozen: crate::storage::replica::ImageCut,
}

#[cfg(unix)]
fn file_identity(meta: &fs::Metadata) -> Option<(u64, u64, u64, i64, i64)> {
    use std::os::unix::fs::MetadataExt;
    Some((
        meta.dev(),
        meta.ino(),
        meta.len(),
        meta.mtime(),
        meta.mtime_nsec(),
    ))
}

#[cfg(not(unix))]
fn file_identity(_: &fs::Metadata) -> Option<(u64, u64, u64, i64, i64)> {
    None
}

type BlobKey = (u64, u64, u64, i64, i64);

pub struct Images {
    pub dir: PathBuf,
    blobs: PathBuf,
    cache: PathBuf,
    cfg: Arc<Deployment>,
    shared: Shared,
    windows: Arc<crate::query::WindowCache>,
    /// Cache `(dev, ino, len, mtime, mtime_nsec) -> Digest` for immutable `.zms`/`.idx` blobs
    /// so repeated checkpoints skip re-hashing and re-linking unchanged SSTables.
    blob_hashes: parking_lot::Mutex<HashMap<BlobKey, Digest>>,
}

impl Images {
    pub fn new(root: &Path, cfg: Arc<Deployment>, node: &str) -> Result<Arc<Self>> {
        let dir = root.join("snapshots");
        let blobs = root.join("blobs");
        fs::create_dir_all(&dir)?;
        fs::create_dir_all(&blobs)?;
        let cache = root.join("working");
        // Only called after validating the durable node identity and taking
        // the exclusive store lock. This directory contains no authority.
        if cache.exists() {
            fs::remove_dir_all(&cache)?;
        }
        fs::create_dir(&cache)?;
        sync_dir(root)?;
        let windows_mib = (cfg.resources.block_cache_mib / 2).min(128);
        let windows = Arc::new(crate::query::WindowCache::new(windows_mib << 20));
        let shared = Shared::new(
            cfg.resources.block_cache_mib,
            crate::storage::object::Pool::scoped(&cfg.platform, &cfg.cluster_id, root, Some(node)),
            windows.clone(),
        );
        Ok(Arc::new(Self {
            dir,
            blobs,
            cache,
            cfg,
            shared,
            windows,
            blob_hashes: parking_lot::Mutex::new(HashMap::new()),
        }))
    }

    pub fn clear_cache(&self, id: TenantId) -> Result<()> {
        self.shared.clear(id)
    }
    pub fn windows(&self) -> Arc<crate::query::WindowCache> {
        self.windows.clone()
    }
    pub fn shared_bytes(&self) -> usize {
        self.shared.bytes()
    }
    pub async fn drain_archives(&self) {
        self.shared.1.drain_workers().await;
    }
    pub fn path(&self, digest: &Digest) -> PathBuf {
        self.dir.join(name(digest))
    }
    fn blob_path(&self, digest: &Digest) -> PathBuf {
        self.blobs.join(name(digest))
    }

    pub fn empty(&self, shard: Shard) -> Result<Machine> {
        // Lazy slot instantiation: zero TempDir / mkdir overhead for empty or unowned slots!
        Machine::open(
            shard,
            self.cfg.clone(),
            &self.shared,
            self.cache.clone(),
            None,
            State::new(&self.cfg)?,
            Default::default(),
        )
    }

    pub fn save(&self, machine: &mut Machine, index: u64) -> Result<Image> {
        self.write_cut(self.freeze(machine, index)?, 0)
    }

    pub(super) fn freeze(&self, machine: &mut Machine, index: u64) -> Result<Cut> {
        // Pin the window directory, archive manifest, admission and both
        // dictionary lengths before allowing the next applied command.
        let mut parts = BTreeMap::new();
        let mut series = BTreeMap::new();
        for (&id, live) in &mut machine.live {
            let work = machine
                .work
                .as_ref()
                .context("live tenant missing work directory")?;
            let dictionary_bytes = tenant_path(work.path(), id)
                .join("series.log")
                .metadata()?
                .len();
            series.insert(id, live.orders.read().len() as u64);
            parts.insert(
                id,
                TenantCut {
                    orders: live.orders.clone(),
                    dictionary_bytes,
                    frozen: live.db.image_cut(),
                },
            );
        }
        let header = Header {
            version: VERSION,
            layout: self.cfg.layout(),
            shard: machine.shard,
            index,
            state: machine.encode_state()?,
            series,
            manifests: BTreeMap::new(),
            blobs: Vec::new(),
        };
        Ok(Cut {
            header,
            work: machine.work.clone(),
            parts,
        })
    }

    /// Publish an immutable file (`.zms` / `latest-*.idx`) into `root/blobs/<sha256>`
    /// using hardlinks for O(1) zero-copy incremental checkpoints.
    fn publish_immutable_blob(
        &self,
        src: &Path,
        pacer: &mut crate::storage::Pacer,
    ) -> Result<(Digest, u64, bool)> {
        let meta = src.metadata()?;
        let len = meta.len();
        let id_key = file_identity(&meta);
        if let Some(key) = id_key
            && let Some(&cached) = self.blob_hashes.lock().get(&key)
            && self.blob_path(&cached).try_exists()?
        {
            return Ok((cached, len, false));
        }
        let digest = hash_paced(src, pacer)?;
        if let Some(key) = id_key {
            let mut cache = self.blob_hashes.lock();
            if cache.len() > 65_536 {
                cache.clear();
            }
            cache.insert(key, digest);
        }
        let dst = self.blob_path(&digest);
        if dst.try_exists()? {
            return Ok((digest, len, false));
        }
        // Prefer O(1) zero-copy hardlink on the same filesystem.
        match fs::hard_link(src, &dst) {
            Ok(()) => {
                // Ensure the underlying file data is synced before referencing it.
                File::open(&dst)
                    .and_then(|f| f.sync_all())
                    .with_context(|| format!("syncing CAS blob {}", dst.display()))?;
                return Ok((digest, len, true));
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Ok((digest, len, false));
            }
            Err(_) => {}
        }
        // Fallback: copy atomically into blob pool.
        let mut tmp = NamedTempFile::new_in(&self.blobs)?;
        let mut sha = ShaContext::new(&SHA256);
        let mut scratch = vec![0; 256 << 10];
        {
            let mut writer = BufWriter::with_capacity(
                256 << 10,
                ImageWriter {
                    file: &mut tmp,
                    sha: &mut sha,
                    pacer: crate::storage::Pacer::new(0),
                },
            );
            members::write(&mut writer, File::open(src)?, len, false, &mut scratch)?;
            writer.flush()?;
        }
        tmp.as_file().sync_all()?;
        match tmp.persist_noclobber(&dst) {
            Ok(_) => Ok((digest, len, true)),
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok((digest, len, false))
            }
            Err(e) => Err(e.error.into()),
        }
    }

    /// Publish an immutable `len`-byte prefix of growing `series.log` into `root/blobs/<sha256>`.
    fn publish_prefix_blob(&self, src: &Path, len: u64, rate: usize) -> Result<(Digest, bool)> {
        let mut tmp = NamedTempFile::new_in(&self.blobs)?;
        let mut sha = ShaContext::new(&SHA256);
        let mut scratch = vec![0; 256 << 10];
        {
            let mut writer = BufWriter::with_capacity(
                256 << 10,
                ImageWriter {
                    file: &mut tmp,
                    sha: &mut sha,
                    pacer: crate::storage::Pacer::new(rate),
                },
            );
            members::write(&mut writer, File::open(src)?, len, false, &mut scratch)?;
            writer.flush()?;
        }
        let digest: Digest = sha.finish().as_ref().try_into()?;
        let dst = self.blob_path(&digest);
        if dst.try_exists()? {
            return Ok((digest, false));
        }
        tmp.as_file().sync_all()?;
        match tmp.persist_noclobber(&dst) {
            Ok(_) => Ok((digest, true)),
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => Ok((digest, false)),
            Err(e) => Err(e.error.into()),
        }
    }

    pub(super) fn write_cut(&self, mut cut: Cut, rate: usize) -> Result<Image> {
        let mut h = cut.header;
        #[cfg(feature = "fault-injection")]
        super::pause_before(
            self.dir.parent().unwrap_or(Path::new(".")),
            &format!("DATA_IMAGE_{}", h.shard),
            h.index,
        )?;
        let mut pacer = crate::storage::Pacer::new(rate);
        let mut blobs_added = false;
        if let Some(work) = &cut.work {
            let source = work.path();
            for (&id, part) in &mut cut.parts {
                let dir = tenant_path(source, id);
                let (manifest, files) = part.frozen.files(rate)?;
                h.manifests.insert(id, manifest);
                for file in files {
                    ensure!(allowed(&file), "unexpected checkpoint filename");
                    let src = dir.join(&file);
                    if file == "series.log" {
                        let len = part.dictionary_bytes;
                        let (digest, added) = self.publish_prefix_blob(&src, len, rate)?;
                        blobs_added |= added;
                        h.blobs.push(BlobRef {
                            tenant: id,
                            name: file,
                            digest,
                            len,
                        });
                    } else {
                        let (digest, len, added) = self.publish_immutable_blob(&src, &mut pacer)?;
                        blobs_added |= added;
                        h.blobs.push(BlobRef {
                            tenant: id,
                            name: file,
                            digest,
                            len,
                        });
                    }
                }
            }
        }
        if blobs_added {
            sync_dir(&self.blobs)?;
        }

        let body = wire::encode(&h)?;
        let mut f = NamedTempFile::new_in(&self.dir)?;
        let mut sha = ShaContext::new(&SHA256);
        {
            let mut writer = BufWriter::with_capacity(
                256 * 1024,
                ImageWriter {
                    file: &mut f,
                    sha: &mut sha,
                    pacer: crate::storage::Pacer::new(rate),
                },
            );
            writer.write_all(MAGIC_V6)?;
            writer.write_all(&u32::try_from(body.len())?.to_le_bytes())?;
            writer.write_all(&body)?;
            for (&tenant, &count) in &h.series {
                for start in (0..count as usize).step_by(8192) {
                    let end = (start + 8192).min(count as usize);
                    let orders = cut.parts[&tenant].orders.read().block(start..end);
                    let b = lz4_flex::block::compress(&wire::encode(&orders)?);
                    writer.write_all(&u32::try_from(b.len())?.to_le_bytes())?;
                    writer.write_all(&b)?;
                }
            }
            writer.flush()?;
        }
        f.as_file().sync_all()?;
        let size = f.as_file().metadata()?.len();
        let hash: Digest = sha.finish().as_ref().try_into()?;
        match f.persist_noclobber(self.path(&hash)) {
            Ok(_) => {}
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.error.into()),
        }
        sync_dir(&self.dir)?;
        Ok(Image {
            hash,
            size,
            index: h.index,
            shard: h.shard,
        })
    }

    /// Verify both the lightweight manifest and all referenced CAS blobs on disk.
    pub fn verify(&self, img: &Image) -> Result<()> {
        let path = self.path(&img.hash);
        ensure!(
            path.try_exists()? && path.metadata()?.len() == img.size && hash(&path)? == img.hash,
            "snapshot digest mismatch"
        );
        let head = read_header(&path)?;
        ensure!(
            head.version == VERSION
                && head.layout == self.cfg.layout()
                && head.shard == img.shard
                && head.index == img.index,
            "snapshot identity mismatch"
        );
        for b in &head.blobs {
            let bp = self.blob_path(&b.digest);
            ensure!(
                bp.try_exists()? && bp.metadata()?.len() == b.len && hash(&bp)? == b.digest,
                "snapshot blob digest mismatch"
            );
        }
        Ok(())
    }

    pub fn load(&self, img: &Image) -> Result<Machine> {
        let path = self.path(&img.hash);
        ensure!(
            path.metadata()?.len() == img.size && hash(&path)? == img.hash,
            "snapshot digest mismatch"
        );
        let mut input = BufReader::with_capacity(256 * 1024, File::open(path)?);
        let mut magic = [0; 8];
        input.read_exact(&mut magic)?;
        ensure!(&magic == MAGIC_V6, "unknown snapshot format");
        let mut bytes = vec![];
        read_bytes(&mut input, &mut bytes, 256 << 20)?;
        let head: Header = wire::decode(&bytes)?;
        ensure!(
            head.version == VERSION
                && head.layout == self.cfg.layout()
                && head.shard == img.shard
                && head.index == img.index,
            "snapshot identity mismatch"
        );
        let state: State = wire::decode(&head.state)?;
        let work = (!head.series.is_empty())
            .then(|| TempDir::new_in(&self.cache))
            .transpose()?;
        let mut all = BTreeMap::new();
        let mut decoded = vec![];
        for (&id, &series) in &head.series {
            ensure!(
                state.tenants.contains_key(&id)
                    && series <= self.cfg.policy.max_series_per_shard as u64,
                "unknown tenant or oversized dictionary"
            );
            let work_dir = work.as_ref().context("missing snapshot work directory")?;
            fs::create_dir_all(tenant_path(work_dir.path(), id))?;
            let mut orders = Orders::with_capacity((series as usize).min(1 << 20));
            while orders.len() < series as usize {
                read_bytes(&mut input, &mut bytes, 1 << 20)?;
                decoded.resize(1 << 20, 0);
                let n = lz4_flex::block::decompress_into(&bytes, &mut decoded)?;
                let block: Vec<Order> = wire::decode(&decoded[..n])?;
                ensure!(
                    !block.is_empty()
                        && block.len() <= 8192
                        && orders.len() + block.len() <= series as usize,
                    "invalid ordering block"
                );
                for order in block {
                    orders.push(order);
                }
            }
            all.insert(id, orders);
        }
        ensure!(input.read(&mut [0])? == 0, "trailing checkpoint data");

        if let Some(work_dir) = &work {
            for (&id, manifest_bytes) in &head.manifests {
                ensure!(all.contains_key(&id), "invalid snapshot manifest");
                let mut dst = File::create_new(tenant_path(work_dir.path(), id).join("MANIFEST"))?;
                dst.write_all(manifest_bytes)?;
            }
            for b in head.blobs {
                ensure!(
                    allowed(&b.name) && all.contains_key(&b.tenant),
                    "invalid snapshot member"
                );
                let bp = self.blob_path(&b.digest);
                ensure!(
                    bp.metadata()?.len() == b.len && hash(&bp)? == b.digest,
                    "snapshot blob digest mismatch"
                );
                let dst = tenant_path(work_dir.path(), b.tenant).join(&b.name);
                if b.name == "series.log" {
                    // `series.log` is mutated by subsequent live dictionary appends: never hardlink.
                    fs::copy(&bp, &dst)?;
                } else {
                    // Immutable `.zms` and `.idx` files recover in O(1) via hardlink!
                    if fs::hard_link(&bp, &dst).is_err() {
                        fs::copy(&bp, &dst)?;
                    }
                }
            }
            for &id in all.keys() {
                let dir = tenant_path(work_dir.path(), id);
                ensure!(
                    dir.join("MANIFEST").is_file() && dir.join("series.log").is_file(),
                    "missing tenant manifest or dictionary"
                );
                let mut target = state.tenants[&id].record.engine(
                    &self.cfg.engine(),
                    img.shard,
                    self.cfg.shard_count,
                );
                self.shared
                    .1
                    .attach(&mut target, &state.tenants[&id].record)?;
                crate::storage::replica::validate_scope(&dir, &target)?;
            }
        }
        Machine::open(
            img.shard,
            self.cfg.clone(),
            &self.shared,
            self.cache.clone(),
            work,
            state,
            all,
        )
    }

    /// Only called while no cut is being published. Every committed WAL
    /// reference is protected until its replacement is durable.
    pub fn reclaim(&self, protected: Vec<Digest>) -> Result<()> {
        let (removed, bytes, blobs_removed, blob_bytes) =
            reclaim_dirs(&self.dir, &self.blobs, &protected)?;
        if blobs_removed != 0 {
            self.blob_hashes.lock().clear();
        }
        if removed != 0 || blobs_removed != 0 {
            tracing::debug!(
                removed,
                bytes,
                blobs_removed,
                blob_bytes,
                "reclaimed expired v6 CAS snapshots"
            );
        }
        Ok(())
    }

    /// Account for all immutable headers before acknowledging deletion.
    pub(super) fn retained(&self, tenant: TenantId) -> Result<bool> {
        for item in fs::read_dir(&self.dir)? {
            let file = item?;
            let name = file.file_name();
            let name = name.to_string_lossy();
            let base = name.strip_suffix(".partial").unwrap_or(&name);
            if base.len() != 64 || !base.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            let h = read_header(&file.path())?;
            if h.series.contains_key(&tenant) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn reclaim_dirs(
    dir: &Path,
    blobs: &Path,
    protected: &[Digest],
) -> Result<(usize, u64, usize, u64)> {
    let keep = protected.iter().map(name).collect::<HashSet<_>>();
    let mut removed = 0;
    let mut bytes = 0_u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        let base = file.strip_suffix(".partial").unwrap_or(file);
        if base.len() != 64 || !base.bytes().all(|v| v.is_ascii_hexdigit()) || keep.contains(base) {
            continue;
        }
        let metadata = entry.metadata()?;
        fs::remove_file(entry.path())?;
        removed += 1;
        bytes += metadata.len();
    }
    if removed != 0 {
        sync_dir(dir)?;
    }

    // Sweep unreferenced CAS blobs across all surviving manifests.
    // Never skip an unreadable protected manifest, or live blobs could be deleted.
    let mut live_blobs = HashSet::<String>::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        if file.len() != 64 || !file.bytes().all(|v| v.is_ascii_hexdigit()) {
            continue;
        }
        let h = read_header(&entry.path())
            .with_context(|| format!("reading surviving snapshot manifest {file}"))?;
        for b in h.blobs {
            live_blobs.insert(name(&b.digest));
        }
    }
    let mut blobs_removed = 0;
    let mut blob_bytes = 0_u64;
    for entry in fs::read_dir(blobs)? {
        let entry = entry?;
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        if file.len() != 64
            || !file.bytes().all(|v| v.is_ascii_hexdigit())
            || live_blobs.contains(file)
        {
            continue;
        }
        let metadata = entry.metadata()?;
        fs::remove_file(entry.path())?;
        blobs_removed += 1;
        blob_bytes += metadata.len();
    }
    if blobs_removed != 0 {
        sync_dir(blobs)?;
    }
    Ok((removed, bytes, blobs_removed, blob_bytes))
}

fn read_header(path: &Path) -> Result<Header> {
    let mut input = BufReader::new(File::open(path)?);
    let mut magic = [0u8; 8];
    input.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC_V6, "unknown snapshot format");
    let mut bytes = vec![];
    read_bytes(&mut input, &mut bytes, 256 << 20)?;
    wire::decode(&bytes)
}

fn read_bytes(input: &mut impl Read, buf: &mut Vec<u8>, max: usize) -> Result<()> {
    let mut raw = [0; 4];
    input.read_exact(&mut raw)?;
    let n = u32::from_le_bytes(raw) as usize;
    ensure!(n <= max, "oversized snapshot block");
    // Stream through `take` so a corrupt length prefix in a short file cannot
    // trigger an upfront multi-hundred-MiB allocation before hitting EOF.
    buf.clear();
    buf.reserve(n.min(1 << 20));
    let read = input.take(n as u64).read_to_end(buf)?;
    ensure!(read == n, "truncated snapshot block");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_bytes_rejects_huge_truncated_prefix_without_oom() {
        // 8-byte buffer claiming a 200 MiB block must fail cleanly with truncation error.
        let mut raw = Vec::new();
        raw.extend_from_slice(&(200u32 << 20).to_le_bytes());
        raw.extend_from_slice(b"tiny");
        let mut cursor = std::io::Cursor::new(raw);
        let mut buf = Vec::new();
        assert!(read_bytes(&mut cursor, &mut buf, 256 << 20).is_err());
        assert!(buf.capacity() <= (1 << 20));
    }

    #[test]
    fn reclaim_aborts_instead_of_deleting_blobs_when_surviving_manifest_is_corrupt() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("snapshots");
        let blobs = tmp.path().join("blobs");
        fs::create_dir_all(&dir)?;
        fs::create_dir_all(&blobs)?;

        // Write one protected manifest that is corrupted/unreadable, and one live CAS blob.
        let manifest_digest = [0xABu8; 32];
        let blob_digest = [0xCDu8; 32];
        let stale_blob = [0xEFu8; 32];
        fs::write(dir.join(name(&manifest_digest)), b"corrupt-manifest")?;
        let blob_path = blobs.join(name(&blob_digest));
        let stale_path = blobs.join(name(&stale_blob));
        fs::write(&blob_path, b"live-blob-bytes")?;
        fs::write(&stale_path, b"stale-blob-bytes")?;

        // Reclaim MUST return Err and leave all blobs intact when a protected manifest is unreadable.
        assert!(reclaim_dirs(&dir, &blobs, &[manifest_digest]).is_err());
        assert!(blob_path.exists());
        assert!(stale_path.exists());

        // Now write a valid protected manifest referencing only `blob_digest` and verify reclaim
        // keeps `blob_digest` while removing `stale_blob`.
        let valid_header = Header {
            version: VERSION,
            layout: [1u8; 32],
            shard: 0,
            index: 1,
            state: Vec::new(),
            series: BTreeMap::new(),
            manifests: BTreeMap::new(),
            blobs: vec![BlobRef {
                tenant: "101".parse().unwrap(),
                name: "0001.zms".into(),
                digest: blob_digest,
                len: 15,
            }],
        };
        let encoded = wire::encode(&valid_header)?;
        let mut raw = Vec::new();
        raw.extend_from_slice(MAGIC_V6);
        raw.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        raw.extend_from_slice(&encoded);
        let good_digest = wire::sha256(&raw);
        fs::write(dir.join(name(&good_digest)), &raw)?;

        let (removed, _, blobs_removed, _) = reclaim_dirs(&dir, &blobs, &[good_digest])?;
        assert_eq!(removed, 1);
        assert_eq!(blobs_removed, 1);
        assert!(blob_path.exists());
        assert!(!stale_path.exists());
        Ok(())
    }
}

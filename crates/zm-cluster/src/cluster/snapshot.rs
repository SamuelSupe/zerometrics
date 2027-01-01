//! v6 Content-Addressed Storage (CAS) Blob Pool + Lightweight Manifest checkpoints (Bug #5).
use super::Orders;
use super::config::{Deployment, Shard, VERSION, hex_len};
use super::machine::{Machine, State, tenant_path};
use super::wire::{self, Digest, Image, Order};
use crate::query::WindowCache;
use crate::storage::replica::{ImageCut, Shared, validate_scope};
use crate::storage::{Pacer, object::Pool};
use crate::tenant::TenantId;
use anyhow::{Context, Result, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use ring::digest::{Context as ShaContext, SHA256};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tempfile::{NamedTempFile, TempDir};

pub const PIECE: usize = 1024 * 1024;
const MAGIC_V6: &[u8; 8] = b"ZMSN06CS";
type HashOut<'a> = BufWriter<ImageWriter<'a>>;
type Pin<'a> = Option<&'a PinGuard>;
type Published = (Digest, u64, bool);

pub fn name(hash: &Digest) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}
pub fn hash(path: &Path) -> Result<Digest> {
    hash_paced(path, &mut Pacer::new(0))
}
fn hash_paced(path: &Path, pacer: &mut Pacer) -> Result<Digest> {
    let mut f = File::open(path)?;
    let (mut h, mut buf) = (ShaContext::new(&SHA256), vec![0; 256 << 10]);
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            return Ok(h.finish().as_ref().try_into()?);
        }
        h.update(&buf[..n]);
        pacer.account_read(n)?;
    }
}
fn verify_file(path: &Path, len: u64, digest: Digest, msg: &str) -> Result<()> {
    let ok = path.try_exists()? && path.metadata()?.len() == len && hash(path)? == digest;
    ensure!(ok, "{msg}");
    Ok(())
}
fn write_u32_bytes(w: &mut impl Write, data: &[u8]) -> Result<()> {
    w.write_all(&u32::try_from(data.len())?.to_le_bytes())?;
    w.write_all(data)?;
    Ok(())
}

struct ImageWriter<'a> {
    file: &'a mut NamedTempFile,
    sha: &'a mut ShaContext,
    pacer: Pacer,
}
impl Write for ImageWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let max = data.len().min(self.pacer.chunk_size());
        let n = self.file.write(&data[..max])?;
        self.sha.update(&data[..n]);
        self.pacer.account(self.file.as_file(), n)?;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
fn write_hashed(
    dir: &Path,
    rate: usize,
    fill: impl FnOnce(&mut HashOut<'_>) -> Result<()>,
) -> Result<(NamedTempFile, Digest)> {
    let (mut file, mut sha) = (NamedTempFile::new_in(dir)?, ShaContext::new(&SHA256));
    let iw = ImageWriter {
        file: &mut file,
        sha: &mut sha,
        pacer: Pacer::new(rate),
    };
    let mut w = BufWriter::with_capacity(256 << 10, iw);
    fill(&mut w)?;
    w.flush()?;
    drop(w);
    Ok((file, sha.finish().as_ref().try_into()?))
}
pub fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}
pub fn atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut dir = path.parent().context("missing parent")?;
    if dir.as_os_str().is_empty() {
        dir = Path::new(".");
    }
    let mut f = NamedTempFile::new_in(dir)?;
    f.write_all(bytes)?;
    f.as_file().sync_all()?;
    f.persist(path)?;
    sync_dir(dir)
}
fn persist_unique(tmp: NamedTempFile, dst: &Path) -> Result<bool> {
    match tmp.persist_noclobber(dst) {
        Ok(_) => Ok(true),
        Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e.error.into()),
    }
}

#[derive(Serialize, Deserialize)]
struct BlobRef {
    tenant: TenantId,
    name: String,
    digest: Digest,
    len: u64,
}
#[derive(Serialize, Deserialize, Default)]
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
    let ok_ch = |v: u8| v.is_ascii_alphanumeric() || b".-_".contains(&v);
    let ext = matches!(f, "MANIFEST" | "series.log")
        || f.ends_with(".zms")
        || (f.starts_with("latest-") && f.ends_with(".idx"));
    !f.is_empty() && f.len() <= 160 && f.bytes().all(ok_ch) && ext
}

struct TenantCut(Arc<RwLock<Orders>>, u64, ImageCut);
pub(super) struct Cut {
    work: Option<Arc<TempDir>>,
    header: Header,
    parts: BTreeMap<TenantId, TenantCut>,
}
type BlobKey = (u64, u64, u64, i64, i64);
#[cfg(unix)]
fn file_identity(m: &fs::Metadata) -> Option<BlobKey> {
    use std::os::unix::fs::MetadataExt;
    Some((m.dev(), m.ino(), m.len(), m.mtime(), m.mtime_nsec()))
}
#[cfg(not(unix))]
fn file_identity(_: &fs::Metadata) -> Option<BlobKey> {
    None
}

#[derive(Default)]
struct InFlight(HashSet<Digest>, HashSet<Digest>);
pub(super) struct PinGuard {
    images: Arc<Images>,
    id: u64,
}
impl PinGuard {
    pub(crate) fn pin(&self, digest: Digest, manifest: bool) {
        if let Some(s) = self.images.in_flight.lock().get_mut(&self.id) {
            let set = if manifest { &mut s.0 } else { &mut s.1 };
            set.insert(digest);
        }
    }
}
impl Drop for PinGuard {
    fn drop(&mut self) {
        self.images.in_flight.lock().remove(&self.id);
    }
}

pub struct Images {
    pub dir: PathBuf,
    blobs: PathBuf,
    cache: PathBuf,
    cfg: Arc<Deployment>,
    shared: Shared,
    windows: Arc<WindowCache>,
    blob_hashes: Mutex<HashMap<BlobKey, Digest>>,
    next_pin: AtomicU64,
    in_flight: Mutex<BTreeMap<u64, InFlight>>,
    gc_gate: RwLock<()>,
}
impl Images {
    pub fn new(root: &Path, cfg: Arc<Deployment>, node: &str) -> Result<Arc<Self>> {
        let dir = root.join("snapshots");
        let blobs = root.join("blobs");
        let cache = root.join("working");
        fs::create_dir_all(&dir)?;
        fs::create_dir_all(&blobs)?;
        if cache.exists() {
            fs::remove_dir_all(&cache)?;
        }
        fs::create_dir(&cache)?;
        sync_dir(root)?;
        let cap = (cfg.resources.block_cache_mib / 2).min(128) << 20;
        let windows = Arc::new(WindowCache::new(cap));
        let pool = Pool::scoped(&cfg.platform, &cfg.cluster_id, root, Some(node));
        let shared = Shared::new(cfg.resources.block_cache_mib, pool, windows.clone());
        let (blob_hashes, next_pin) = (Mutex::default(), AtomicU64::new(1));
        let (in_flight, gc_gate) = (Mutex::default(), RwLock::new(()));
        Ok(Arc::new(Self {
            dir,
            blobs,
            cache,
            cfg,
            shared,
            windows,
            blob_hashes,
            next_pin,
            in_flight,
            gc_gate,
        }))
    }
    #[cfg(test)]
    pub(crate) fn valid_manifest_bytes(
        shard: Shard,
        index: u64,
        blobs: Vec<(TenantId, String, Digest, u64)>,
    ) -> Result<(Digest, Vec<u8>)> {
        let mk = |(tenant, name, digest, len)| BlobRef {
            tenant,
            name,
            digest,
            len,
        };
        let h = Header {
            version: VERSION,
            layout: [1; 32],
            shard,
            index,
            blobs: blobs.into_iter().map(mk).collect(),
            ..Default::default()
        };
        let mut raw = MAGIC_V6.to_vec();
        write_u32_bytes(&mut raw, &wire::encode(&h)?)?;
        Ok((wire::sha256(&raw), raw))
    }
    #[cfg(test)]
    pub(crate) fn new_for_test(root: &Path, cfg: Arc<Deployment>) -> Result<Arc<Self>> {
        Self::new(root, cfg, "store-0")
    }
    pub(super) fn begin_pin(self: &Arc<Self>) -> PinGuard {
        let id = self.next_pin.fetch_add(1, Relaxed);
        self.in_flight.lock().insert(id, InFlight::default());
        PinGuard {
            images: self.clone(),
            id,
        }
    }
    pub fn clear_cache(&self, id: TenantId) -> Result<()> {
        self.shared.clear(id)
    }
    pub fn windows(&self) -> Arc<WindowCache> {
        self.windows.clone()
    }
    pub fn shared_bytes(&self) -> usize {
        self.shared.bytes()
    }
    pub async fn drain_archives(&self) {
        self.shared.1.drain_workers().await;
    }
    pub fn path(&self, d: &Digest) -> PathBuf {
        self.dir.join(name(d))
    }
    pub(crate) fn blob_path(&self, d: &Digest) -> PathBuf {
        self.blobs.join(name(d))
    }
    pub fn empty(&self, shard: Shard) -> Result<Machine> {
        let (cfg, cache) = (self.cfg.clone(), self.cache.clone());
        let (state, all) = (State::new(&self.cfg)?, BTreeMap::new());
        Machine::open(shard, cfg, &self.shared, cache, None, state, all)
    }
    pub fn save(self: &Arc<Self>, m: &mut Machine, index: u64) -> Result<Image> {
        Ok(self.save_pin(m, index)?.0)
    }
    pub(super) fn save_pin(self: &Arc<Self>, m: &mut Machine, i: u64) -> Result<(Image, PinGuard)> {
        let pin = self.begin_pin();
        Ok((self.write_cut(self.freeze(m, i)?, 0, Some(&pin))?, pin))
    }
    pub(super) fn freeze(&self, m: &mut Machine, index: u64) -> Result<Cut> {
        let (mut parts, mut series) = (BTreeMap::new(), BTreeMap::new());
        for (&id, live) in &mut m.live {
            let wd = m
                .work
                .as_ref()
                .context("live tenant missing work directory")?;
            let dict = tenant_path(wd.path(), id)
                .join("series.log")
                .metadata()?
                .len();
            series.insert(id, live.orders.read().len() as u64);
            let tc = TenantCut(live.orders.clone(), dict, live.db.image_cut());
            parts.insert(id, tc);
        }
        let header = Header {
            version: VERSION,
            layout: self.cfg.layout(),
            shard: m.shard,
            index,
            state: m.encode_state()?,
            series,
            ..Default::default()
        };
        Ok(Cut {
            work: m.work.clone(),
            parts,
            header,
        })
    }
    fn copy_prefix(&self, src: &Path, len: u64, rate: usize) -> Result<(NamedTempFile, Digest)> {
        write_hashed(&self.blobs, rate, |w| {
            let copied = io::copy(&mut File::open(src)?.take(len), w)?;
            ensure!(copied == len, "checkpoint changed during publication");
            Ok(())
        })
    }
    fn pin_gate(&self, d: Digest, m: bool, pin: Pin<'_>) -> RwLockReadGuard<'_, ()> {
        let g = self.gc_gate.read();
        if let Some(p) = pin {
            p.pin(d, m);
        }
        g
    }
    fn commit_blob(&self, t: NamedTempFile, d: Digest, n: u64, p: Pin<'_>) -> Result<Published> {
        let _gc = self.pin_gate(d, false, p);
        let dst = self.blob_path(&d);
        if dst.try_exists()? {
            return Ok((d, n, false));
        }
        t.as_file().sync_all()?;
        Ok((d, n, persist_unique(t, &dst)?))
    }
    fn publish_blob(
        &self,
        src: &Path,
        pfx: Option<u64>,
        rate: usize,
        pacer: &mut Pacer,
        pin: Pin<'_>,
    ) -> Result<Published> {
        if let Some(len) = pfx {
            let (tmp, digest) = self.copy_prefix(src, len, rate)?;
            return self.commit_blob(tmp, digest, len, pin);
        }
        let meta = src.metadata()?;
        let (len, key) = (meta.len(), file_identity(&meta));
        if let Some(cached) = key.and_then(|k| self.blob_hashes.lock().get(&k).copied()) {
            let _gc = self.pin_gate(cached, false, pin);
            if self.blob_path(&cached).try_exists()? {
                return Ok((cached, len, false));
            }
        }
        let digest = hash_paced(src, pacer)?;
        if let Some(k) = key {
            let mut c = self.blob_hashes.lock();
            if c.len() > 65_536 {
                c.clear();
            }
            c.insert(k, digest);
        }
        let gc = self.pin_gate(digest, false, pin);
        let dst = self.blob_path(&digest);
        if dst.try_exists()? {
            return Ok((digest, len, false));
        }
        match fs::hard_link(src, &dst) {
            Ok(()) => {
                File::open(&dst)?.sync_all()?;
                return Ok((digest, len, true));
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok((digest, len, false)),
            Err(_) => {}
        }
        drop(gc);
        let (tmp, _) = self.copy_prefix(src, len, 0)?;
        self.commit_blob(tmp, digest, len, pin)
    }
    pub(super) fn write_cut(&self, mut cut: Cut, rate: usize, pin: Pin<'_>) -> Result<Image> {
        let mut h = cut.header;
        #[cfg(feature = "fault-injection")]
        {
            let root = self.dir.parent().unwrap_or(Path::new("."));
            super::pause_before(root, &format!("DATA_IMAGE_{}", h.shard), h.index)?;
        }
        let (mut pacer, mut added_any) = (Pacer::new(rate), false);
        if let Some(work) = &cut.work {
            for (&tenant, part) in &mut cut.parts {
                let dir = tenant_path(work.path(), tenant);
                let (manifest, files) = part.2.files(rate)?;
                h.manifests.insert(tenant, manifest);
                for name in files {
                    ensure!(allowed(&name), "unexpected checkpoint filename");
                    let pfx = (name == "series.log").then_some(part.1);
                    let p = dir.join(&name);
                    let (digest, len, added) = self.publish_blob(&p, pfx, rate, &mut pacer, pin)?;
                    added_any |= added;
                    h.blobs.push(BlobRef {
                        tenant,
                        name,
                        digest,
                        len,
                    });
                }
            }
        }
        if added_any {
            sync_dir(&self.blobs)?;
        }
        let body = wire::encode(&h)?;
        let (f, hash) = write_hashed(&self.dir, rate, |w| {
            w.write_all(MAGIC_V6)?;
            write_u32_bytes(w, &body)?;
            for (&t, &count) in &h.series {
                for start in (0..count as usize).step_by(8192) {
                    let end = (start + 8192).min(count as usize);
                    let ord = cut.parts[&t].0.read().block(start..end);
                    let enc = lz4_flex::block::compress(&wire::encode(&ord)?);
                    write_u32_bytes(w, &enc)?;
                }
            }
            Ok(())
        })?;
        f.as_file().sync_all()?;
        let size = f.as_file().metadata()?.len();
        let gc = self.pin_gate(hash, true, pin);
        persist_unique(f, &self.path(&hash))?;
        drop(gc);
        sync_dir(&self.dir)?;
        Ok(Image {
            hash,
            size,
            index: h.index,
            shard: h.shard,
        })
    }
    fn read_verified_header(&self, img: &Image) -> Result<(BufReader<File>, Header)> {
        let path = self.path(&img.hash);
        verify_file(&path, img.size, img.hash, "snapshot digest mismatch")?;
        let mut input = BufReader::with_capacity(256 << 10, File::open(&path)?);
        let head = read_header_from(&mut input)?;
        let ok = head.version == VERSION
            && head.layout == self.cfg.layout()
            && head.shard == img.shard
            && head.index == img.index;
        ensure!(ok, "snapshot identity mismatch");
        Ok((input, head))
    }
    pub fn verify(&self, img: &Image) -> Result<()> {
        let (_, head) = self.read_verified_header(img)?;
        for b in &head.blobs {
            let p = self.blob_path(&b.digest);
            verify_file(&p, b.len, b.digest, "snapshot blob mismatch")?;
        }
        Ok(())
    }
    pub fn load(&self, img: &Image) -> Result<Machine> {
        let (mut input, head) = self.read_verified_header(img)?;
        let state: State = wire::decode(&head.state)?;
        let has = !head.series.is_empty();
        let work = has.then(|| TempDir::new_in(&self.cache)).transpose()?;
        let (mut all, mut bytes, mut dec) = (BTreeMap::new(), vec![], vec![]);
        let max_s = self.cfg.policy.max_series_per_shard as u64;
        for (&id, &series) in &head.series {
            let ok = state.tenants.contains_key(&id) && series <= max_s;
            ensure!(ok, "invalid dictionary");
            let wd = work.as_ref().context("missing snapshot work directory")?;
            fs::create_dir_all(tenant_path(wd.path(), id))?;
            let mut orders = Orders::with_capacity((series as usize).min(1 << 20));
            while orders.len() < series as usize {
                read_bytes(&mut input, &mut bytes, 1 << 20)?;
                dec.resize(1 << 20, 0);
                let n = lz4_flex::block::decompress_into(&bytes, &mut dec)?;
                let blk: Vec<Order> = wire::decode(&dec[..n])?;
                let ok = !blk.is_empty()
                    && blk.len() <= 8192
                    && orders.len() + blk.len() <= series as usize;
                ensure!(ok, "invalid ordering block");
                blk.into_iter().for_each(|o| orders.push(o));
            }
            all.insert(id, orders);
        }
        ensure!(input.read(&mut [0])? == 0, "trailing checkpoint data");
        let (cfg, cache) = (self.cfg.clone(), self.cache.clone());
        let Some(wd) = &work else {
            return Machine::open(img.shard, cfg, &self.shared, cache, None, state, all);
        };
        for (&id, mbytes) in &head.manifests {
            ensure!(all.contains_key(&id), "invalid snapshot manifest");
            let mp = tenant_path(wd.path(), id).join("MANIFEST");
            File::create_new(mp)?.write_all(mbytes)?;
        }
        for b in head.blobs {
            let ok = allowed(&b.name) && all.contains_key(&b.tenant);
            ensure!(ok, "invalid snapshot member");
            let bp = self.blob_path(&b.digest);
            verify_file(&bp, b.len, b.digest, "snapshot blob mismatch")?;
            let dst = tenant_path(wd.path(), b.tenant).join(&b.name);
            if b.name == "series.log" || fs::hard_link(&bp, &dst).is_err() {
                fs::copy(&bp, &dst)?;
            }
        }
        for &id in all.keys() {
            let dir = tenant_path(wd.path(), id);
            let ok = dir.join("MANIFEST").is_file() && dir.join("series.log").is_file();
            ensure!(ok, "missing tenant manifest");
            let rec = &state.tenants[&id].record;
            let mut tgt = rec.engine(&self.cfg.engine(), img.shard, self.cfg.shard_count);
            self.shared.1.attach(&mut tgt, rec)?;
            validate_scope(&dir, &tgt)?;
        }
        Machine::open(img.shard, cfg, &self.shared, cache, work, state, all)
    }
    pub fn reclaim(&self, mut protected: Vec<Digest>) -> Result<()> {
        let _gc = self.gc_gate.write();
        let mut pinned = HashSet::new();
        for p in self.in_flight.lock().values() {
            protected.extend(p.0.iter().copied());
            pinned.extend(p.1.iter().map(name));
        }
        let (rm, bytes, brm, bbytes) =
            reclaim_dirs_pin(&self.dir, &self.blobs, &protected, &pinned)?;
        if brm != 0 {
            self.blob_hashes.lock().clear();
        }
        if rm != 0 || brm != 0 {
            tracing::debug!(
                removed = rm,
                bytes,
                blobs_removed = brm,
                blob_bytes = bbytes,
                "reclaimed expired v6 CAS snapshots"
            );
        }
        Ok(())
    }
    pub(super) fn retained(&self, tenant: TenantId) -> Result<bool> {
        for (path, _, _) in hex_files(&self.dir, true)? {
            if read_header(&path)?.series.contains_key(&tenant) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn hex_files(dir: &Path, partial: bool) -> Result<Vec<(PathBuf, String, u64)>> {
    let mut out = Vec::new();
    for e in fs::read_dir(dir)? {
        let e = e?;
        let n = e.file_name();
        let Some(s) = n.to_str() else { continue };
        let base = s.strip_suffix(".partial").filter(|_| partial).unwrap_or(s);
        if hex_len(base, 64) {
            out.push((e.path(), base.to_owned(), e.metadata()?.len()));
        }
    }
    Ok(out)
}
type ReclaimStats = (usize, u64, usize, u64);
#[cfg(test)]
fn reclaim_dirs(dir: &Path, blobs: &Path, prot: &[Digest]) -> Result<ReclaimStats> {
    reclaim_dirs_pin(dir, blobs, prot, &HashSet::new())
}
fn sweep_dir(dir: &Path, partial: bool, keep: &HashSet<String>) -> Result<(usize, u64)> {
    let (mut removed, mut bytes) = (0, 0u64);
    for (path, base, len) in hex_files(dir, partial)? {
        if !keep.contains(&base) {
            fs::remove_file(path)?;
            bytes += len;
            removed += 1;
        }
    }
    if removed != 0 {
        sync_dir(dir)?;
    }
    Ok((removed, bytes))
}
fn reclaim_dirs_pin(
    d: &Path,
    b: &Path,
    p: &[Digest],
    pins: &HashSet<String>,
) -> Result<ReclaimStats> {
    let keep: HashSet<String> = p.iter().map(name).collect();
    let (removed, bytes) = sweep_dir(d, true, &keep)?;
    let mut live_blobs = pins.clone();
    for (path, file, _) in hex_files(d, false)? {
        let h = read_header(&path).with_context(|| format!("reading surviving manifest {file}"))?;
        live_blobs.extend(h.blobs.into_iter().map(|b| name(&b.digest)));
    }
    let (blobs_removed, blob_bytes) = sweep_dir(b, false, &live_blobs)?;
    Ok((removed, bytes, blobs_removed, blob_bytes))
}
fn read_header(path: &Path) -> Result<Header> {
    read_header_from(&mut BufReader::new(File::open(path)?))
}
fn read_header_from(input: &mut impl Read) -> Result<Header> {
    let mut magic = [0u8; 8];
    input.read_exact(&mut magic)?;
    ensure!(&magic == MAGIC_V6, "unknown snapshot format");
    let mut bytes = vec![];
    read_bytes(input, &mut bytes, 256 << 20)?;
    wire::decode(&bytes)
}
fn read_bytes(input: &mut impl Read, buf: &mut Vec<u8>, max: usize) -> Result<()> {
    let mut raw = [0; 4];
    input.read_exact(&mut raw)?;
    let n = u32::from_le_bytes(raw) as usize;
    ensure!(n <= max, "oversized snapshot block");
    buf.clear();
    buf.reserve(n.min(1 << 20));
    let got = input.take(n as u64).read_to_end(buf)?;
    ensure!(got == n, "truncated snapshot block");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom};

    #[test]
    fn read_bytes_rejects_huge_truncated_prefix_without_oom() {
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
        let (dir, blobs) = (tmp.path().join("snapshots"), tmp.path().join("blobs"));
        fs::create_dir_all(&dir)?;
        fs::create_dir_all(&blobs)?;

        let manifest_digest = [0xABu8; 32];
        let blob_digest = [0xCDu8; 32];
        let stale_blob = [0xEFu8; 32];
        fs::write(dir.join(name(&manifest_digest)), b"corrupt-manifest")?;
        let blob_path = blobs.join(name(&blob_digest));
        let stale_path = blobs.join(name(&stale_blob));
        fs::write(&blob_path, b"live-blob-bytes")?;
        fs::write(&stale_path, b"stale-blob-bytes")?;

        assert!(reclaim_dirs(&dir, &blobs, &[manifest_digest]).is_err());
        assert!(blob_path.exists());
        assert!(stale_path.exists());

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

    #[test]
    fn aligned_members_exclude_growing_suffix_and_hash_the_exact_transfer_stream() {
        const BLOCK: usize = 4096;
        let mut image = NamedTempFile::new().unwrap();
        let mut dictionary = NamedTempFile::new().unwrap();
        let bytes: Vec<u8> = (0..BLOCK * 8 + 13).map(|i| (i % 251) as u8).collect();
        dictionary.write_all(&bytes).unwrap();
        let sizes = [0, 1, BLOCK - 1, BLOCK, BLOCK + 7, BLOCK * 5 + 23];
        let mut digest = ShaContext::new(&SHA256);
        {
            let mut out = BufWriter::new(ImageWriter {
                file: &mut image,
                sha: &mut digest,
                pacer: crate::storage::Pacer::new(0),
            });
            out.write_all(b"header").unwrap();
            for n in sizes {
                let copied =
                    std::io::copy(&mut dictionary.reopen().unwrap().take(n as u64), &mut out)
                        .unwrap();
                assert_eq!(copied, n as u64);
            }
            out.flush().unwrap();
        }
        dictionary.write_all(b"new records").unwrap();
        assert_eq!(digest.finish().as_ref(), hash(image.path()).unwrap());
        let mut input = BufReader::new(image.reopen().unwrap());
        input.seek(SeekFrom::Start(6)).unwrap();
        for n in sizes {
            let mut out = Vec::new();
            input.by_ref().take(n as u64).read_to_end(&mut out).unwrap();
            assert_eq!(out, &bytes[..n]);
        }
    }
}

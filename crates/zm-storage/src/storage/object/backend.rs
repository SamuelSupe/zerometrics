//! Binding-to-OpenDAL client pool, tenant flow lanes, S3 credential cache, and purge reaper.
use super::read::{Cache, Downloads};
use super::{ColdFailure, Damaged, Hash, Header, Reference, crash, format, hex, ms, worker};
use crate::codec::{self as wire, Id, sha256};
use crate::config::Config;
use crate::storage::{Core, Snapshot, now_ms, space::Space};
use crate::tenant::{Identity, NodeResources, Platform, Quotas, Record, Service, Store, TenantId};
use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::Bytes;
use opendal::{ErrorKind, Operator, services};
use opendal_http_transport_reqwest::ReqwestTransport;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, btree_map::Entry};
use std::fs::{self, File};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::{
    fmt,
    io::Read,
    ops::Range,
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, sync::Semaphore};

pub(super) const RAW_CHUNK: u64 = 8 << 20;
type Stamp = ([u64; 3], [i64; 4]);
type CredEntry = (Stamp, Hash, Arc<[u8]>);
type PoolKey = (TenantId, String, u64, Role);

#[derive(Deserialize)]
struct Creds {
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    session_token: Option<String>,
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    Read,
    Write,
    Delete,
}

#[derive(Default, Clone, Serialize)]
pub(super) struct Capabilities {
    pub ready: bool,
    pub conditional_create: bool,
    pub multipart_min: Option<usize>,
    pub multipart_max: Option<usize>,
}
macro_rules! stat_consts { ($($n:ident = $i:expr),+) => { pub(super) mod st { $(pub const $n: usize = $i;)+ } }; }
stat_consts! {
    APP_REQ = 0, APP_BYTES = 1, REQS = 2, JOINED = 3, DL = 4, HITS = 5, FAIL = 6,
    UP = 7, M_DL = 8, M_REQ = 9, VER = 10, REP = 11, SCRUB = 12
}
#[derive(Default)]
pub(super) struct Counters {
    c: [AtomicU64; 13],
    pub last_error: Mutex<Option<&'static str>>,
    pub probe: Mutex<Capabilities>,
    pub suspect: Mutex<BTreeMap<Hash, i64>>,
}
impl Counters {
    pub fn inc(&self, s: usize, n: u64) {
        self.c[s].fetch_add(n, Ordering::Relaxed);
    }
    pub fn get(&self, s: usize) -> u64 {
        self.c[s].load(Ordering::Relaxed)
    }
    pub fn set(&self, s: usize, v: u64) {
        self.c[s].store(v, Ordering::Relaxed);
    }
}
pub(super) struct Lane {
    pub archive: Arc<Semaphore>,
    pub cold: Semaphore,
    rate: Option<u64>,
    next: Mutex<Instant>,
}
impl Lane {
    pub fn debit(&self, bytes: u64) {
        if let Some(r) = self.rate.filter(|&r| r > 0)
            && let Ok(d) = Duration::try_from_secs_f64(bytes as f64 / r as f64)
        {
            let mut n = self.next.lock();
            *n = (*n).max(Instant::now()) + d;
        }
    }
    pub fn delay(&self) -> Duration {
        self.rate.map_or(Duration::ZERO, |_| {
            self.next.lock().saturating_duration_since(Instant::now())
        })
    }
}
pub(super) enum UploadBody<'a> {
    Buf(Bytes),
    Raw(Option<&'a File>, Option<&'a Reference>),
}
fn stamp(m: &fs::Metadata) -> Stamp {
    (
        [m.dev(), m.ino(), m.len()],
        [m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec()],
    )
}

pub struct Pool {
    pub space: Space,
    stores: BTreeMap<String, Store>,
    cluster: String,
    node_path: String,
    clients: Mutex<BTreeMap<PoolKey, (Hash, Operator)>>,
    creds: Mutex<BTreeMap<PathBuf, CredEntry>>,
    lanes: Mutex<BTreeMap<(TenantId, u64), Weak<Lane>>>,
    pub(super) runtime: Option<Handle>,
    pub(super) limits: NodeResources,
    pub(super) archive: Arc<Semaphore>,
    pub(super) jobs: Mutex<BTreeMap<TenantId, usize>>,
    pub(super) jobs_notify: tokio::sync::Notify,
    draining: tokio::sync::watch::Sender<bool>,
    readers: Mutex<BTreeMap<Hash, Vec<Weak<Reference>>>>,
    pub(super) cold: Arc<Semaphore>,
    pub(super) cache: Cache,
}
pub struct Binding {
    pub(super) pool: Arc<Pool>,
    pub(super) record: Record,
    pub(super) scope: Identity,
    pub(super) stats: Counters,
    pub(super) enabled: AtomicBool,
    pub(super) revoked: tokio::sync::Notify,
    pub(super) working: AtomicBool,
    pub(super) flow: Arc<Lane>,
    pub(super) downloads: Downloads,
    pub(super) cold_rate: Mutex<(i64, u64)>,
}
impl fmt::Debug for Binding {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Binding")
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}
impl Pool {
    pub fn new(platform: &Platform, cluster: &str, root: &Path) -> Arc<Self> {
        Self::scoped(platform, cluster, root, None)
    }
    pub fn scoped(p: &Platform, cluster: &str, root: &Path, node: Option<&str>) -> Arc<Self> {
        let s3 = |s: &Store| s.service == Service::S3;
        if p.object_stores
            .values()
            .any(|s| s3(s) || s.previous.iter().any(s3))
        {
            opendal::HttpTransporter::install_default(ReqwestTransport::default());
        }
        let mut limits = p.node_resources.clone();
        if let (Some(r), Some(n)) = (&mut limits.disk_cache_dir, node) {
            *r = r.join(cluster).join("nodes").join(n);
        }
        Arc::new(Self {
            space: Default::default(),
            stores: p.object_stores.clone(),
            cluster: cluster.into(),
            node_path: node.map(|n| format!("/nodes/{n}")).unwrap_or_default(),
            clients: Default::default(),
            creds: Default::default(),
            lanes: Default::default(),
            jobs: Default::default(),
            jobs_notify: Default::default(),
            draining: tokio::sync::watch::Sender::new(false),
            readers: Default::default(),
            runtime: Handle::try_current().ok(),
            archive: Arc::new(Semaphore::new(limits.archive_upload_concurrency)),
            cold: Arc::new(Semaphore::new(limits.cold_read_concurrency)),
            cache: Cache::new(&limits, root, cluster),
            limits,
        })
    }
    fn lane(&self, id: TenantId, v: u64, q: &Quotas) -> Arc<Lane> {
        let mut ls = self.lanes.lock();
        if let Some(l) = ls.get(&(id, v)).and_then(Weak::upgrade) {
            return l;
        }
        if ls.len() >= self.limits.max_open_tenants {
            ls.retain(|_, w| w.strong_count() > 0);
        }
        let n = q
            .archive_concurrency
            .unwrap_or(1)
            .min(self.limits.archive_upload_concurrency as u64);
        let l = Arc::new(Lane {
            archive: Arc::new(Semaphore::new(n as usize)),
            cold: Semaphore::new(q.cold_parallelism(&self.limits)),
            rate: q.archive_mib_per_second.map(|m| m.saturating_mul(1 << 20)),
            next: Mutex::new(Instant::now()),
        });
        ls.insert((id, v), Arc::downgrade(&l));
        l
    }
    pub async fn drain_workers(&self) {
        self.draining.send_replace(true);
        loop {
            let n = self.jobs_notify.notified();
            if self.jobs.lock().is_empty() {
                break;
            }
            n.await;
        }
    }
    pub fn attach(self: &Arc<Self>, cfg: &mut Config, r: &Record) -> Result<()> {
        if r.tenant.policy.remote() {
            let scope = cfg.identity.clone().context("missing tenant")?;
            cfg.archive = Some(self.binding(scope, r)?);
            let share = r.tenant.quotas.cache_bytes.unwrap_or(u64::MAX);
            self.cache.set_share(r.id(), share);
        }
        Ok(())
    }
    pub async fn check_binding(self: &Arc<Self>, r: &Record) -> Result<()> {
        let id = Identity {
            cluster: self.cluster.clone(),
            tenant: r.id(),
            dictionary: r.dictionary,
            shard: 0,
        };
        let b = self.binding(id, r)?;
        let res = tokio::time::timeout(Duration::from_secs(10), b.probe()).await;
        res.context("archive probe timed out")?
            .map_err(|_| anyhow!("archive probe failed"))
    }
    fn binding(self: &Arc<Self>, scope: Identity, r: &Record) -> Result<Arc<Binding>> {
        let ok = scope.cluster == self.cluster
            && scope.tenant == r.id()
            && scope.dictionary == r.dictionary;
        ensure!(ok, "wrong tenant binding");
        let b = Arc::new(Binding {
            pool: self.clone(),
            record: r.clone(),
            scope,
            stats: Default::default(),
            enabled: AtomicBool::new(r.tenant.state.maintenance()),
            revoked: Default::default(),
            working: AtomicBool::new(false),
            flow: self.lane(r.id(), r.quota_version, &r.tenant.quotas),
            downloads: Default::default(),
            cold_rate: Default::default(),
        });
        b.store(b.name(), r.binding_version)?;
        Ok(b)
    }
    pub fn clear(&self, id: TenantId) -> Result<()> {
        self.clients.lock().retain(|(t, ..), _| *t != id);
        self.cache.clear(id)
    }
    pub(super) fn load_creds(&self, path: &Path) -> Result<(Hash, Arc<[u8]>)> {
        if let Ok(m) = fs::metadata(path)
            && let Some((old, fp, raw)) = self.creds.lock().get(path)
            && *old == stamp(&m)
        {
            return Ok((*fp, raw.clone()));
        }
        let mut raw = Vec::new();
        let res = File::open(path)
            .and_then(|mut f| Ok((stamp(&f.metadata()?), f.read_to_end(&mut raw)?)));
        let Ok((s, _)) = res else {
            self.creds.lock().remove(path);
            bail!("cannot load object credentials");
        };
        let (fp, raw): (Hash, Arc<[u8]>) = (sha256(&raw), raw.into());
        self.creds.lock().insert(path.into(), (s, fp, raw.clone()));
        Ok((fp, raw))
    }
}
impl Binding {
    pub(in crate::storage) fn stop(&self) {
        self.enabled.store(false, Ordering::Release);
        self.revoked.notify_waiters();
    }
    pub(in crate::storage) fn track(&self, r: &Arc<Reference>) {
        self.pool
            .readers
            .lock()
            .entry(r.digest)
            .or_default()
            .push(Arc::downgrade(r));
    }
    pub(super) fn flag(&self, r: &Reference) {
        if let Entry::Vacant(e) = self.stats.suspect.lock().entry(r.digest) {
            e.insert(0);
            tracing::warn!(tenant=%self.scope.tenant, shard=self.scope.shard, digest=%hex(&r.digest), version=r.header.binding_version, "archive verification requested");
        }
    }
    pub(super) fn busy(&self, hash: &Hash) -> bool {
        let mut map = self.pool.readers.lock();
        let Some(v) = map.get_mut(hash) else {
            return false;
        };
        v.retain(|r| r.strong_count() > 0);
        if v.is_empty() {
            map.remove(hash);
        }
        map.contains_key(hash)
    }
    pub async fn collect_detached(&self, r: &Reference) -> Result<bool> {
        self.check(r)?;
        let busy = self.record.tenant.retention_hold
            || self.busy(&r.digest)
            || self.pool.jobs.lock().contains_key(&self.record.id());
        if busy {
            return Ok(false);
        }
        let _p = self.pool.archive.acquire().await?;
        self.delete(r).await?;
        Ok(true)
    }
    pub(super) fn name(&self) -> &str {
        self.record
            .tenant
            .storage_binding
            .as_deref()
            .unwrap_or_default()
    }
    pub(super) fn quotas(&self) -> &Quotas {
        &self.record.tenant.quotas
    }
    fn store(&self, id: &str, v: u64) -> Result<&Store> {
        let s = self.pool.stores.get(id).and_then(|s| s.version(v));
        let s = s.context("missing binding")?;
        let allow = s.allowed_tenants.is_empty() || s.allowed_tenants.contains(&self.scope.tenant);
        let pin = self.record.bindings.get(id).and_then(|h| h.get(&v)) == Some(&s.fingerprint());
        ensure!(allow && pin, "unauthorized or relocated binding");
        Ok(s)
    }
    pub(super) fn check(&self, r: &Reference) -> Result<()> {
        r.validate(&self.scope)?;
        self.store(&r.header.binding, r.header.binding_version)
            .map(|_| ())
    }
    async fn operator(&self, id: &str, ver: u64, role: Role) -> Result<Operator> {
        let s = self.store(id, ver)?;
        let key = (self.scope.tenant, id.to_owned(), ver, role);
        let (cl, np, tid) = (&self.scope.cluster, &self.pool.node_path, self.scope.tenant);
        let root = format!("{}/{cl}{np}/tenants/{tid}", s.root.trim_end_matches('/'));
        let (fp, cfg) = if s.service == Service::S3 {
            let p = [
                s.read_credential_ref.as_ref(),
                None,
                s.delete_credential_ref.as_ref(),
            ];
            let (fp, raw) = self
                .pool
                .load_creds(p[role as usize].unwrap_or(&s.credential_ref))?;
            (fp, Some(raw))
        } else {
            ([0; 32], None)
        };
        if let Some((f, op)) = self.pool.clients.lock().get(&key)
            && *f == fp
        {
            return Ok(op.clone());
        }
        let op = match cfg {
            Some(raw) => {
                let c: Creds = serde_json::from_slice(&raw).map_err(|_| anyhow!("bad creds"))?;
                let (ak, sk) = (&c.access_key_id, &c.secret_access_key);
                ensure!(!ak.is_empty() && !sk.is_empty(), "empty creds");
                let b = services::S3::default()
                    .root(&root)
                    .bucket(&s.bucket)
                    .region(&s.region);
                let b = b
                    .endpoint(&s.endpoint)
                    .disable_config_load()
                    .disable_ec2_metadata();
                let mut b = b.access_key_id(ak).secret_access_key(sk);
                if let Some(tok) = c.session_token {
                    b = b.session_token(&tok);
                }
                if let Some(k) = &s.encryption_key_ref {
                    b = b.server_side_encryption_with_customer_managed_kms_key(k);
                }
                Operator::new(b)?
            }
            None => Operator::new(services::Fs::default().root(&root))?,
        };
        self.pool.clients.lock().insert(key, (fp, op.clone()));
        Ok(op)
    }
    async fn client(&self, r: &Reference, role: Role) -> Result<Operator> {
        self.check(r)?;
        self.operator(&r.header.binding, r.header.binding_version, role)
            .await
    }
    pub(super) async fn probe(&self) -> Result<()> {
        if self.stats.probe.lock().ready {
            return Ok(());
        }
        let (n, v) = (self.name(), self.record.binding_version);
        let w = self.operator(n, v, Role::Write).await?;
        let r = self.operator(n, v, Role::Read).await?;
        let d = self.operator(n, v, Role::Delete).await?;
        let cap = |o: &Operator| o.info().capability();
        let (rc, wc, dc) = (cap(&r), cap(&w), cap(&d));
        let ok = rc.read && rc.stat && wc.write && dc.delete;
        ensure!(ok, "incomplete capabilities");
        let (sh, id) = (self.scope.shard, hex(&Id::new().bytes()));
        let k = format!("shards/{sh:04}/probes/{id}");
        let (data, cond) = (
            Bytes::from_static(b"ZeroMetrics-0.5"),
            wc.write_with_if_not_exists,
        );
        let res: Result<()> = async {
            create(&w, &k, data.clone(), cond).await?;
            if cond {
                let e = w.write_with(&k, data.clone()).if_not_exists(true).await;
                let knd = e.err().context("conditional create ignored")?.kind();
                let dup = matches!(knd, ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists);
                ensure!(dup, "conditional create failed");
            }
            let ok = probe_read(|| r.stat(&k)).await?.content_length() == data.len() as u64
                && probe_read(|| r.read(&k)).await?.to_bytes() == data
                && probe_read(|| r.read_with(&k).range(1..5)).await?.to_bytes() == data.slice(1..5);
            ensure!(ok, "capability probe failed");
            Ok(())
        }
        .await;
        d.delete(&k).await?;
        res?;
        ensure!(!probe_read(|| r.exists(&k)).await?, "delete probe failed");
        let (multipart_min, multipart_max) = (wc.write_multi_min_size, wc.write_multi_max_size);
        *self.stats.probe.lock() = Capabilities {
            ready: true,
            conditional_create: cond,
            multipart_min,
            multipart_max,
        };
        Ok(())
    }
    pub(super) async fn read_range(
        &self,
        r: &Reference,
        rg: Range<u64>,
        maint: bool,
    ) -> Result<Bytes> {
        let ok = (!maint || r.header.format == 4) && rg.start < rg.end && rg.end <= r.size;
        ensure!(ok, "invalid extent");
        let (size, op) = (rg.end - rg.start, self.client(r, Role::Read).await?);
        if maint {
            self.flow.debit(size);
        }
        let (rc, dc) = if maint {
            (st::M_REQ, st::M_DL)
        } else {
            (st::REQS, st::DL)
        };
        self.stats.inc(rc, 1);
        let bytes = op.read_with(&r.key()).range(rg).await?.to_bytes();
        self.stats.inc(dc, bytes.len() as u64);
        ensure!(bytes.len() as u64 == size, "short object read");
        Ok(bytes)
    }
    async fn verify_head(&self, r: &Reference) -> Result<Operator> {
        let op = self.client(r, Role::Read).await?;
        let (meta, sc) = (wire::encode(r)?, r.sidecar());
        self.stats.inc(st::M_REQ, 3);
        let ok = stat_len(&op, &r.key()).await? == r.size;
        ensure!(ok, Damaged("archive size mismatch"));
        let ok = stat_len(&op, &sc).await? == meta.len() as u64;
        ensure!(ok, Damaged("archive manifest length mismatch"));
        let got = op.read(&sc).await.map_err(read_err)?.to_bytes();
        ensure!(got == meta, Damaged("archive manifest mismatch"));
        Ok(op)
    }
    pub async fn inspect(&self, r: &Reference) -> Result<Bytes> {
        let op = self.verify_head(r).await?;
        self.flow.debit(r.size);
        self.stats.inc(st::M_REQ, 1);
        let data = op.read(&r.key()).await.map_err(read_err)?.to_bytes();
        self.stats.inc(st::M_DL, data.len() as u64);
        format::verify(r, &data).map_err(|_| Damaged("archive digest mismatch"))?;
        self.stats.inc(st::VER, 1);
        Ok(data)
    }
    pub(super) async fn raw_digest(&self, r: &Reference, hdr: &Header) -> Result<Hash> {
        let mut h = super::raw::start_hash(hdr)?;
        let (mut orig, mut off) = (super::raw::start_hash(&r.header)?, 0);
        while off < r.size {
            let end = (off + RAW_CHUNK).min(r.size);
            let data = self.read_range(r, off..end, true).await?;
            h.update(&data);
            orig.update(&data);
            off = end;
        }
        let ok = orig.finish().as_ref() == r.digest;
        ensure!(ok, Damaged("bad raw checksum"));
        Ok(h.finish().as_ref().try_into()?)
    }
    pub(super) async fn verify(&self, r: &Reference) -> Result<()> {
        if r.header.format != 4 {
            return self.inspect(r).await.map(|_| ());
        }
        self.verify_head(r).await?;
        self.raw_digest(r, &r.header).await?;
        self.stats.inc(st::VER, 1);
        Ok(())
    }
    pub(super) async fn upload_obj(&self, r: &Reference, body: UploadBody<'_>) -> Result<()> {
        self.probe().await?;
        let live = r.header.binding == self.name()
            && r.header.binding_version == self.record.binding_version;
        ensure!(live, "stale binding");
        let (op, cond) = (
            self.client(r, Role::Write).await?,
            self.stats.probe.lock().conditional_create,
        );
        let is_raw = matches!(body, UploadBody::Raw(..));
        match body {
            UploadBody::Buf(data) => {
                self.flow.debit(r.size);
                self.stats.inc(st::M_REQ, 1);
                create(&op, &r.key(), data, cond).await?;
                crash("archive_after_upload");
            }
            UploadBody::Raw(file, prior) => {
                ensure!(r.header.format == 4, "stale raw binding");
                let max = RAW_CHUNK.min(self.quotas().temporary_bytes.unwrap_or(u64::MAX));
                let min = self.stats.probe.lock().multipart_min.unwrap_or(1) as u64;
                ensure!(max >= min.min(r.size), ColdFailure::Quota);
                let k = r.key();
                let mut sw = op
                    .writer_with(&k)
                    .if_not_exists(cond)
                    .chunk(max as usize)
                    .await?;
                let mut off = 0;
                let res: Result<()> = async {
                    while off < r.size {
                        ensure!(
                            self.enabled.load(Ordering::Relaxed),
                            "archive writer revoked"
                        );
                        let end = (off + max).min(r.size);
                        let data = match file {
                            Some(f) => {
                                let mut b = vec![0; (end - off) as usize];
                                f.read_exact_at(&mut b, off)?;
                                b.into()
                            }
                            None => {
                                self.read_range(prior.context("raw missing")?, off..end, true)
                                    .await?
                            }
                        };
                        self.flow.debit(end - off);
                        self.stats.inc(st::M_REQ, 1);
                        sw.write(data).await?;
                        off = end;
                    }
                    sw.close().await?;
                    Ok(())
                }
                .await;
                if res.is_err() {
                    let _ = sw.abort().await;
                }
                res?;
                crash("raw_after_upload");
            }
        }
        self.stats.inc(st::M_REQ, 1);
        create(&op, &r.sidecar(), wire::encode(r)?.into(), cond).await?;
        self.stats.inc(st::UP, r.size);
        if is_raw {
            self.verify(r).await?;
        }
        Ok(())
    }
    pub(super) async fn history_remaining(&self, binding: &str, ver: u64) -> Result<bool> {
        let (store, op) = (
            self.store(binding, ver)?,
            self.operator(binding, ver, Role::Read).await?,
        );
        let (vers, cap) = (store.service == Service::S3, op.info().capability());
        let ok = cap.list && (!vers || (cap.list_with_versions && cap.list_with_deleted));
        ensure!(ok, "version history unconfirmed");
        for sub in ["raw", "tiers", "manifests"] {
            let pfx = format!("shards/{:04}/{sub}/", self.scope.shard);
            let mut list = op.list_with(&pfx).recursive(true);
            if vers {
                list = list.versions(true).deleted(true);
            }
            let entries = list.await?;
            if entries
                .iter()
                .any(|e| e.metadata().is_file() || e.metadata().is_deleted())
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub(super) async fn delete(&self, r: &Reference) -> Result<()> {
        let d = self.client(r, Role::Delete).await?;
        let rd = self.client(r, Role::Read).await?;
        for k in [r.key(), r.sidecar()] {
            if rd.exists(&k).await? {
                d.delete(&k).await?;
            }
            ensure!(!rd.exists(&k).await?, "deletion incomplete");
        }
        Ok(())
    }
    pub(super) async fn install(&self, r: &Reference, data: Bytes) -> Result<()> {
        self.probe().await?;
        let rd = self.client(r, Role::Read).await?;
        let wr = self.client(r, Role::Write).await?;
        let cond = self.stats.probe.lock().conditional_create;
        for (p, b) in [(r.key(), data), (r.sidecar(), wire::encode(r)?.into())] {
            if !rd.exists(&p).await?
                && let Err(e) = create(&wr, &p, b, cond).await
                && !rd.exists(&p).await?
            {
                return Err(e);
            }
        }
        self.inspect(r).await.map(|_| ())
    }
    pub(super) fn wait<T>(&self, f: impl Future<Output = Result<T>>) -> Result<T> {
        let rt = self.pool.runtime.as_ref().context("missing runtime")?;
        rt.block_on(async {
            let mut closing = self.pool.draining.subscribe();
            ensure!(!*closing.borrow(), "archive volume closed");
            tokio::select! {
                biased;
                _ = closing.changed() => bail!("archive volume closed"),
                res = tokio::time::timeout(Duration::from_secs(30), f) => res?,
            }
        })
    }
}

#[derive(Clone)]
pub struct Reaper(Weak<Core>);
impl Snapshot {
    pub fn reaper(&self) -> Reaper {
        Reaper(Arc::downgrade(&self.core))
    }
}
impl Reaper {
    pub async fn check(&self, r: &Record, execute: bool) -> Result<Option<&'static str>> {
        ensure!(r.purging(), "purge not committed");
        let Some(core) = self.0.upgrade() else {
            return Ok(Some("replica_reopening"));
        };
        let Some(b) = &core.config.archive else {
            return Ok(None);
        };
        let ok = b.record == *r && b.scope.tenant == r.id();
        ensure!(ok, "wrong purge generation");
        if b.pool.jobs.lock().contains_key(&r.id()) {
            return Ok(Some("archive_workers"));
        }
        let (objs, locs) = {
            let m = core.manifest.lock();
            if !m.book.protections.is_empty() {
                return Ok(Some("protected_backup"));
            }
            let (refs, mut locs) = (worker::all_refs(&m), m.book.locations.clone());
            for x in refs.values() {
                b.check(x)?;
                locs.insert((x.header.binding.clone(), x.header.binding_version));
                if b.busy(&x.digest) {
                    return Ok(Some("read_leases"));
                }
            }
            (refs, locs)
        };
        if locs.is_empty() {
            return Ok(None);
        }
        let at = r.purge_started_at.context("purge timestamp missing")?;
        if at.saturating_add(ms(b.pool.limits.gc_grace)) > now_ms() {
            return Ok(Some("gc_grace"));
        }
        if !execute {
            return Ok(None);
        }
        let _p = b.pool.archive.acquire().await?;
        for x in objs.values() {
            crash("purge_before_delete");
            b.delete(x)
                .await
                .map_err(|_| anyhow!("tenant object delete unavailable"))?;
            crash("purge_after_delete");
        }
        for (n, v) in locs {
            let res = b.history_remaining(&n, v).await;
            if res.map_err(|_| anyhow!("history unverified"))? {
                return Ok(Some("object_versions"));
            }
        }
        Ok(None)
    }
}

async fn stat_len(op: &Operator, k: &str) -> Result<u64> {
    Ok(op.stat(k).await.map_err(read_err)?.content_length())
}
async fn probe_read<T, F: IntoFuture<Output = opendal::Result<T>>>(
    mut r: impl FnMut() -> F,
) -> opendal::Result<T> {
    match r().await {
        Err(e) if e.is_temporary() => {
            tokio::time::sleep(Duration::from_millis(10)).await;
            r().await
        }
        res => res,
    }
}
async fn create(op: &Operator, key: &str, data: Bytes, cond: bool) -> Result<()> {
    if cond {
        op.write_with(key, data).if_not_exists(true).await?;
    } else {
        op.write(key, data).await?;
    }
    Ok(())
}
fn read_err(e: opendal::Error) -> anyhow::Error {
    if e.kind() == ErrorKind::NotFound && !e.is_temporary() {
        Damaged("committed archive key missing").into()
    } else {
        ColdFailure::Unavailable.into()
    }
}

#[cfg(test)]
#[tokio::test]
async fn probe_retry_is_bounded_and_only_for_transient_reads() {
    use opendal::Error;
    use std::future::ready;
    let interrupted = || Err(Error::new(ErrorKind::Unexpected, "interrupted").set_temporary());
    let denied = Err(Error::new(ErrorKind::PermissionDenied, "denied"));
    for (sequence, expected) in [
        (vec![interrupted(), Ok(15)], Ok(15)),
        (
            vec![interrupted(), interrupted()],
            Err(ErrorKind::Unexpected),
        ),
        (vec![denied], Err(ErrorKind::PermissionDenied)),
    ] {
        let mut replies = sequence.into_iter();
        let result = probe_read(|| ready(replies.next().expect("unexpected probe retry"))).await;
        assert_eq!(result.map_err(|e| e.kind()), expected);
        assert!(replies.next().is_none());
    }
}

#[cfg(test)]
#[test]
fn prop_c9_cred_cache_reloads_immediately_on_metadata_change() {
    use zm_core::prop;
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(&Platform::default(), "test", dir.path());
    prop::check(
        "c9_cred_cache_stat_invalidation",
        48,
        |r| {
            let k1 = format!("AKIA{:08x}", r.next_u32());
            let s1 = format!("sec_{:016x}_{}", r.next_u64(), r.next_usize(1000));
            let k2 = format!("AKIA{:012x}", r.next_u64());
            let s2 = format!("rot_{:016x}_{}", r.next_u64(), r.next_usize(10000));
            (k1, s1, k2, s2)
        },
        |(k1, s1, k2, s2)| {
            let mut out = Vec::new();
            if s1.len() > 5 {
                out.push((
                    k1.clone(),
                    s1[..s1.len() - 1].to_owned(),
                    k2.clone(),
                    s2.clone(),
                ));
            }
            out
        },
        |(k1, s1, k2, s2)| -> Result<(), String> {
            let path = dir.path().join(format!("creds-{k1}.json"));
            let c1 = format!(r#"{{"access_key_id":"{k1}","secret_access_key":"{s1}"}}"#);
            fs::write(&path, &c1).unwrap();
            let (fp1, raw1) = pool.load_creds(&path).map_err(|e| e.to_string())?;
            let (fp1b, raw1b) = pool.load_creds(&path).map_err(|e| e.to_string())?;
            if fp1 != fp1b || !Arc::ptr_eq(&raw1, &raw1b) || raw1.as_ref() != c1.as_bytes() {
                return Err("unchanged credential file missed cache".into());
            }
            // Immediate overwrite with `{}` (no sleep/TTL!) must invalidate immediately.
            fs::write(&path, "{}").unwrap();
            let (fp_bad, raw_bad) = pool.load_creds(&path).map_err(|e| e.to_string())?;
            if fp_bad == fp1 || Arc::ptr_eq(&raw_bad, &raw1) || raw_bad.as_ref() != b"{}" {
                return Err("stale credentials returned after overwrite with {}".into());
            }
            // Atomic swap with rotated credentials must reload immediately.
            let c2 = format!(r#"{{"access_key_id":"{k2}","secret_access_key":"{s2}"}}"#);
            let tmp = dir.path().join(format!("creds-{k1}.tmp"));
            fs::write(&tmp, &c2).unwrap();
            fs::rename(&tmp, &path).unwrap();
            let (fp2, raw2) = pool.load_creds(&path).map_err(|e| e.to_string())?;
            if fp2 == fp_bad || raw2.as_ref() != c2.as_bytes() {
                return Err("rotated credentials not reloaded after atomic rename".into());
            }
            // Unlink must fail immediately and evict cache entry.
            fs::remove_file(&path).unwrap();
            if pool.load_creds(&path).is_ok() {
                return Err("unlinked credential file succeeded from stale cache".into());
            }
            if pool.creds.lock().contains_key(&path) {
                return Err("unlinked credential entry leaked in cache map".into());
            }
            Ok(())
        },
    );
}

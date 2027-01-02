//! Binding-to-OpenDAL client pool, tenant flow lanes, S3 credential cache, and purge reaper.
use super::read::{Cache, Downloads};
use super::{ColdFailure, Damaged, Hash, Header, Reference, crash, format, hex, ms, worker};
use crate::codec::{self as wire, Id, sha256};
use crate::config::Config;
use crate::storage::{Core, Snapshot, now_ms, space::Space};
use crate::tenant::{
    CredentialMode, Identity, NodeResources, Platform, Quotas, Record, Service, Store, TenantId,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use bytes::Bytes;
use opendal::{ErrorKind, Operator, services};
use opendal_http_transport_reqwest::ReqwestTransport;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, btree_map::Entry};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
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
const MAX_CRED_FILE_BYTES: usize = 1024 * 1024; // 1 MiB strict credential file cap
const MAX_CRED_CACHE_ENTRIES: usize = 1024;
type Stamp = ([u64; 3], [i64; 4]);
type CredEntry = (Stamp, Hash, Arc<[u8]>);
type PoolKey = (TenantId, String, u64, Role);

#[inline]
fn has_control_chars(s: &str) -> bool {
    s.chars().any(char::is_control)
}

fn valid_root(root: &str, is_fs: bool) -> bool {
    if root.is_empty() || root.contains(['\\', '\0']) || has_control_chars(root) {
        return false;
    }
    if root.split('/').any(|c| c == ".." || c == ".") {
        return false;
    }
    if is_fs {
        Path::new(root).is_absolute()
    } else {
        !root.starts_with('/')
    }
}

fn valid_bucket(bucket: &str) -> bool {
    !bucket.is_empty()
        && !bucket.contains(['/', '\\', '?', '#', '@'])
        && !bucket.contains("..")
        && !bucket.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn valid_endpoint(ep: &str) -> bool {
    let rest = ep
        .strip_prefix("https://")
        .or_else(|| ep.strip_prefix("http://"));
    let Some(host) = rest else {
        return false;
    };
    !host.is_empty()
        && !ep.contains(['@', '?', '#'])
        && !ep.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn valid_region(region: &str) -> bool {
    !region.is_empty() && !region.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn valid_cred_token(tok: &str) -> bool {
    !tok.is_empty() && !has_control_chars(tok)
}

#[derive(Deserialize)]
struct KeyPairCreds {
    #[serde(alias = "secret_id")]
    access_key_id: String,
    #[serde(alias = "access_key_secret", alias = "secret_key")]
    secret_access_key: String,
    #[serde(default, alias = "security_token")]
    session_token: Option<String>,
}

#[derive(Deserialize)]
struct AzblobCreds {
    #[serde(default)]
    account_name: Option<String>,
    #[serde(default)]
    account_key: Option<String>,
    #[serde(default)]
    sas_token: Option<String>,
}

fn parse_gcs_credential_b64(raw: &[u8]) -> Result<String> {
    let val: serde_json::Value =
        serde_json::from_slice(raw).map_err(|_| anyhow!("bad GCS credentials JSON"))?;
    let obj = val
        .as_object()
        .ok_or_else(|| anyhow!("GCS credentials must be a JSON object"))?;
    if let Some(wrapped) = obj.get("service_account_json") {
        let sa_bytes = match wrapped {
            serde_json::Value::String(s) => {
                ensure!(!s.trim().is_empty(), "empty GCS service_account_json");
                let inner: serde_json::Value = serde_json::from_str(s)
                    .map_err(|_| anyhow!("invalid GCS service_account_json string"))?;
                ensure!(inner.is_object(), "GCS service_account_json must be object");
                s.as_bytes().to_vec()
            }
            serde_json::Value::Object(_) => serde_json::to_vec(wrapped)
                .map_err(|_| anyhow!("invalid GCS service_account_json object"))?,
            _ => bail!("invalid GCS service_account_json field"),
        };
        return Ok(BASE64_STANDARD.encode(sa_bytes));
    }
    let has_type = obj
        .get("type")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|t| !t.is_empty() && !has_control_chars(t));
    ensure!(
        has_type,
        "GCS credentials missing service_account_json or type"
    );
    Ok(BASE64_STANDARD.encode(raw))
}

#[inline]
fn sanitize_operator_err(service: &'static str, err: opendal::Error) -> anyhow::Error {
    anyhow!(
        "failed to initialize {service} object store operator ({})",
        err.kind()
    )
}

fn build_operator(s: &Store, root: &str, raw_creds: Option<&[u8]>) -> Result<Operator> {
    ensure!(
        valid_root(root, s.service == Service::Fs),
        "invalid object store root"
    );
    if let Some(raw) = raw_creds {
        ensure!(
            raw.len() <= MAX_CRED_FILE_BYTES,
            "object credentials exceed size limit"
        );
    }
    if let Some(k) = &s.encryption_key_ref {
        ensure!(
            !k.is_empty() && !has_control_chars(k),
            "invalid object encryption key reference"
        );
    }
    match s.service {
        Service::Fs => Operator::new(services::Fs::default().root(root))
            .map_err(|e| sanitize_operator_err("fs", e)),
        Service::S3 => {
            ensure!(valid_bucket(&s.bucket), "invalid S3 bucket");
            ensure!(valid_region(&s.region), "invalid S3 region");
            ensure!(valid_endpoint(&s.endpoint), "invalid S3 endpoint");
            let mut b = services::S3::default()
                .root(root)
                .bucket(&s.bucket)
                .region(&s.region)
                .endpoint(&s.endpoint);
            if let Some(raw) = raw_creds {
                let c: KeyPairCreds =
                    serde_json::from_slice(raw).map_err(|_| anyhow!("bad S3 creds"))?;
                let (ak, sk) = (&c.access_key_id, &c.secret_access_key);
                ensure!(valid_cred_token(ak) && valid_cred_token(sk), "bad S3 creds");
                b = b
                    .disable_config_load()
                    .disable_ec2_metadata()
                    .access_key_id(ak)
                    .secret_access_key(sk);
                if let Some(tok) = c.session_token.as_deref().filter(|t| !t.is_empty()) {
                    ensure!(valid_cred_token(tok), "bad S3 creds");
                    b = b.session_token(tok);
                }
            }
            if let Some(k) = &s.encryption_key_ref {
                b = b.server_side_encryption_with_customer_managed_kms_key(k);
            }
            Operator::new(b).map_err(|e| sanitize_operator_err("s3", e))
        }
        Service::Gcs => {
            ensure!(valid_bucket(&s.bucket), "invalid GCS bucket");
            let mut b = services::Gcs::default().root(root).bucket(&s.bucket);
            if !s.endpoint.is_empty() {
                ensure!(valid_endpoint(&s.endpoint), "invalid GCS endpoint");
                b = b.endpoint(&s.endpoint);
            }
            if let Some(raw) = raw_creds {
                let b64 = parse_gcs_credential_b64(raw)?;
                b = b
                    .disable_config_load()
                    .disable_vm_metadata()
                    .credential(&b64);
            }
            Operator::new(b).map_err(|e| sanitize_operator_err("gcs", e))
        }
        Service::Azblob => {
            ensure!(valid_bucket(&s.bucket), "invalid Azure Blob container");
            let ep = s.resolved_endpoint();
            ensure!(valid_endpoint(&ep), "invalid Azure Blob endpoint");
            let mut b = services::Azblob::default()
                .root(root)
                .container(&s.bucket)
                .endpoint(&ep);
            if !s.account_name.is_empty() {
                ensure!(
                    valid_bucket(&s.account_name),
                    "invalid Azure Blob account_name"
                );
                b = b.account_name(&s.account_name);
            }
            if let Some(raw) = raw_creds {
                let c: AzblobCreds =
                    serde_json::from_slice(raw).map_err(|_| anyhow!("bad Azure Blob creds"))?;
                if let Some(acct) = c.account_name.as_deref().filter(|v| !v.is_empty()) {
                    ensure!(valid_bucket(acct), "bad Azure Blob creds");
                    b = b.account_name(acct);
                }
                let ak = c.account_key.as_deref().filter(|v| !v.is_empty());
                let sas = c.sas_token.as_deref().filter(|v| !v.is_empty());
                ensure!(
                    ak.is_some() || sas.is_some(),
                    "Azure Blob creds require account_key or sas_token"
                );
                if let Some(ak) = ak {
                    ensure!(valid_cred_token(ak), "bad Azure Blob creds");
                    b = b.account_key(ak);
                }
                if let Some(sas) = sas {
                    ensure!(valid_cred_token(sas), "bad Azure Blob creds");
                    b = b.sas_token(sas);
                }
            }
            Operator::new(b).map_err(|e| sanitize_operator_err("azblob", e))
        }
        Service::Oss => {
            ensure!(valid_bucket(&s.bucket), "invalid OSS bucket");
            ensure!(valid_endpoint(&s.endpoint), "invalid OSS endpoint");
            let mut b = services::Oss::default()
                .root(root)
                .bucket(&s.bucket)
                .endpoint(&s.endpoint);
            if let Some(raw) = raw_creds {
                let c: KeyPairCreds =
                    serde_json::from_slice(raw).map_err(|_| anyhow!("bad OSS creds"))?;
                let (ak, sk) = (&c.access_key_id, &c.secret_access_key);
                ensure!(
                    valid_cred_token(ak) && valid_cred_token(sk),
                    "bad OSS creds"
                );
                b = b.access_key_id(ak).access_key_secret(sk);
                if let Some(tok) = c.session_token.as_deref().filter(|t| !t.is_empty()) {
                    ensure!(valid_cred_token(tok), "bad OSS creds");
                    b = b.security_token(tok);
                }
            }
            if let Some(k) = &s.encryption_key_ref {
                b = b
                    .server_side_encryption("KMS")
                    .server_side_encryption_key_id(k);
            }
            Operator::new(b).map_err(|e| sanitize_operator_err("oss", e))
        }
        Service::Cos => {
            ensure!(valid_bucket(&s.bucket), "invalid COS bucket");
            ensure!(valid_endpoint(&s.endpoint), "invalid COS endpoint");
            let mut b = services::Cos::default()
                .root(root)
                .bucket(&s.bucket)
                .endpoint(&s.endpoint);
            if let Some(raw) = raw_creds {
                let c: KeyPairCreds =
                    serde_json::from_slice(raw).map_err(|_| anyhow!("bad COS creds"))?;
                let (ak, sk) = (&c.access_key_id, &c.secret_access_key);
                ensure!(
                    valid_cred_token(ak) && valid_cred_token(sk),
                    "bad COS creds"
                );
                b = b.disable_config_load().secret_id(ak).secret_key(sk);
                if let Some(tok) = c.session_token.as_deref().filter(|t| !t.is_empty()) {
                    ensure!(valid_cred_token(tok), "bad COS creds");
                    b = b.security_token(tok);
                }
            }
            Operator::new(b).map_err(|e| sanitize_operator_err("cos", e))
        }
    }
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
            if let Some(next) = (*n)
                .max(Instant::now())
                .checked_add(d.min(Duration::from_secs(3600)))
            {
                *n = next;
            }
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
        let remote = |s: &Store| s.service.is_remote();
        if p.object_stores
            .values()
            .any(|s| remote(s) || s.previous.iter().any(remote))
        {
            #[allow(deprecated)]
            let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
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
        let Ok(m) = fs::metadata(path) else {
            self.creds.lock().remove(path);
            bail!("cannot load object credentials");
        };
        if !m.file_type().is_file() || m.len() > MAX_CRED_FILE_BYTES as u64 {
            self.creds.lock().remove(path);
            bail!("cannot load object credentials");
        }
        let st = stamp(&m);
        if let Some((old, fp, raw)) = self.creds.lock().get(path)
            && *old == st
        {
            return Ok((*fp, raw.clone()));
        }
        let mut raw = Vec::new();
        let res = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .and_then(|f| {
                let fm = f.metadata()?;
                if !fm.file_type().is_file() || fm.len() > MAX_CRED_FILE_BYTES as u64 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "invalid credential file",
                    ));
                }
                let s = stamp(&fm);
                f.take(MAX_CRED_FILE_BYTES as u64 + 1)
                    .read_to_end(&mut raw)?;
                if raw.len() > MAX_CRED_FILE_BYTES {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "credential file too large",
                    ));
                }
                Ok(s)
            });
        let Ok(s) = res else {
            self.creds.lock().remove(path);
            bail!("cannot load object credentials");
        };
        let (fp, raw): (Hash, Arc<[u8]>) = (sha256(&raw), raw.into());
        let mut cache = self.creds.lock();
        if !cache.contains_key(path) && cache.len() >= MAX_CRED_CACHE_ENTRIES {
            cache.retain(|p, _| fs::metadata(p).is_ok_and(|mm| mm.file_type().is_file()));
            if cache.len() >= MAX_CRED_CACHE_ENTRIES {
                cache.pop_first();
            }
        }
        cache.insert(path.into(), (s, fp, raw.clone()));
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
        let (fp, cfg) = if s.service.is_remote() && s.credential_mode == CredentialMode::File {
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
        let op = build_operator(s, &root, cfg.as_deref())?;
        let max_clients = self
            .pool
            .limits
            .max_open_tenants
            .saturating_mul(16)
            .max(256);
        let mut clients = self.pool.clients.lock();
        if !clients.contains_key(&key) && clients.len() >= max_clients {
            clients.pop_first();
        }
        clients.insert(key, (fp, op.clone()));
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
            let end = off.saturating_add(RAW_CHUNK).min(r.size);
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
                        let end = off.saturating_add(max).min(r.size);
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
        let cap = op.info().capability();
        let vers = matches!(store.service, Service::S3 | Service::Cos)
            || (store.service.is_remote() && cap.list_with_versions && cap.list_with_deleted);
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

#[cfg(test)]
#[tokio::test]
async fn multi_cloud_operator_construction_file_and_ambient_modes() {
    use crate::tenant::{State, Tenant};
    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    opendal::HttpTransporter::install_default(ReqwestTransport::default());

    let dir = tempfile::tempdir().unwrap();
    let fs_root = dir.path().join("fs-store");
    fs::create_dir_all(&fs_root).unwrap();

    // 1. FS operator
    let fs_store = Store {
        service: Service::Fs,
        version: 1,
        root: fs_root.to_string_lossy().into_owned(),
        bucket: String::new(),
        endpoint: String::new(),
        region: "us-east-1".into(),
        credential_mode: CredentialMode::File,
        account_name: String::new(),
        credential_ref: PathBuf::new(),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: None,
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let op_fs = build_operator(&fs_store, &fs_store.root, None).unwrap();
    assert_eq!(op_fs.info().scheme(), "fs");

    // 2. S3 File + Ambient
    let s3_store = Store {
        service: Service::S3,
        version: 1,
        root: "archive".into(),
        bucket: "zm-bucket".into(),
        endpoint: "https://s3.us-east-1.amazonaws.com".into(),
        region: "us-east-1".into(),
        credential_mode: CredentialMode::File,
        account_name: String::new(),
        credential_ref: PathBuf::from("/tmp/s3.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: Some("arn:aws:kms:us-east-1:123456789012:key/abc".into()),
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let s3_creds =
        br#"{"access_key_id":"AKIA123","secret_access_key":"SECRET456","session_token":"TOK789"}"#;
    let op_s3_file = build_operator(&s3_store, "archive/c/tenants/1", Some(s3_creds)).unwrap();
    assert_eq!(op_s3_file.info().scheme(), "s3");
    let op_s3_ambient = build_operator(&s3_store, "archive/c/tenants/1", None).unwrap();
    assert_eq!(op_s3_ambient.info().scheme(), "s3");
    assert!(build_operator(&s3_store, "archive/c/tenants/1", Some(b"{}")).is_err());

    // 3. GCS File (both raw GCP JSON and wrapped `service_account_json`) + Ambient
    let gcs_store = Store {
        service: Service::Gcs,
        version: 1,
        root: "archive".into(),
        bucket: "zm-gcs-bucket".into(),
        endpoint: String::new(),
        region: "us-east-1".into(),
        credential_mode: CredentialMode::File,
        account_name: String::new(),
        credential_ref: PathBuf::from("/tmp/gcs.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: None,
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let gcs_raw = br#"{"type":"service_account","client_email":"zm@proj.iam.gserviceaccount.com","private_key":"-----BEGIN PRIVATE KEY-----\nMII=\n-----END PRIVATE KEY-----\n"}"#;
    let gcs_wrapped = br#"{"service_account_json":{"type":"service_account","client_email":"zm@proj.iam.gserviceaccount.com"}}"#;
    assert_eq!(
        build_operator(&gcs_store, "archive/c/tenants/1", Some(gcs_raw))
            .unwrap()
            .info()
            .scheme(),
        "gcs"
    );
    assert_eq!(
        build_operator(&gcs_store, "archive/c/tenants/1", Some(gcs_wrapped))
            .unwrap()
            .info()
            .scheme(),
        "gcs"
    );
    assert_eq!(
        build_operator(&gcs_store, "archive/c/tenants/1", None)
            .unwrap()
            .info()
            .scheme(),
        "gcs"
    );
    assert!(build_operator(&gcs_store, "archive/c/tenants/1", Some(b"{}")).is_err());

    // 4. Azure Blob File (account_key and sas_token) + Ambient
    let az_store = Store {
        service: Service::Azblob,
        version: 1,
        root: "archive".into(),
        bucket: "metrics".into(),
        endpoint: String::new(),
        region: "us-east-1".into(),
        credential_mode: CredentialMode::File,
        account_name: "zmprodacct".into(),
        credential_ref: PathBuf::from("/tmp/az.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: None,
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let az_key_b64 = BASE64_STANDARD.encode(b"0123456789abcdef0123456789abcdef");
    let az_key_cred = format!(r#"{{"account_name":"zmprodacct","account_key":"{az_key_b64}"}}"#);
    let az_sas_cred = br#"{"sas_token":"sv=2022-11-02&ss=b&srt=co&sp=rwdlac&sig=abc"}"#;
    assert_eq!(
        build_operator(
            &az_store,
            "archive/c/tenants/1",
            Some(az_key_cred.as_bytes())
        )
        .unwrap()
        .info()
        .scheme(),
        "azblob"
    );
    assert_eq!(
        build_operator(&az_store, "archive/c/tenants/1", Some(az_sas_cred))
            .unwrap()
            .info()
            .scheme(),
        "azblob"
    );
    assert_eq!(
        build_operator(&az_store, "archive/c/tenants/1", None)
            .unwrap()
            .info()
            .scheme(),
        "azblob"
    );
    assert!(build_operator(&az_store, "archive/c/tenants/1", Some(b"{}")).is_err());

    // 5. Alibaba OSS File + Ambient
    let oss_store = Store {
        service: Service::Oss,
        version: 1,
        root: "archive".into(),
        bucket: "zm-oss".into(),
        endpoint: "https://oss-cn-hangzhou.aliyuncs.com".into(),
        region: "cn-hangzhou".into(),
        credential_mode: CredentialMode::File,
        account_name: String::new(),
        credential_ref: PathBuf::from("/tmp/oss.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: Some("kms-key-1".into()),
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let oss_cred =
        br#"{"access_key_id":"LTAI123","access_key_secret":"OSSSEC456","security_token":"STS789"}"#;
    assert_eq!(
        build_operator(&oss_store, "archive/c/tenants/1", Some(oss_cred))
            .unwrap()
            .info()
            .scheme(),
        "oss"
    );
    assert_eq!(
        build_operator(&oss_store, "archive/c/tenants/1", None)
            .unwrap()
            .info()
            .scheme(),
        "oss"
    );

    // 6. Tencent COS File + Ambient
    let cos_store = Store {
        service: Service::Cos,
        version: 1,
        root: "archive".into(),
        bucket: "zm-cos-1250000000".into(),
        endpoint: "https://cos.ap-guangzhou.myqcloud.com".into(),
        region: "ap-guangzhou".into(),
        credential_mode: CredentialMode::File,
        account_name: String::new(),
        credential_ref: PathBuf::from("/tmp/cos.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: None,
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let cos_cred = br#"{"secret_id":"AKID123","secret_key":"COSSEC456","security_token":"CAMTOK"}"#;
    assert_eq!(
        build_operator(&cos_store, "archive/c/tenants/1", Some(cos_cred))
            .unwrap()
            .info()
            .scheme(),
        "cos"
    );
    assert_eq!(
        build_operator(&cos_store, "archive/c/tenants/1", None)
            .unwrap()
            .info()
            .scheme(),
        "cos"
    );

    // 7. Ambient mode inside Pool::operator skips static credential file reads completely.
    let mut amb_s3 = s3_store.clone();
    amb_s3.credential_mode = CredentialMode::Ambient;
    amb_s3.credential_ref = PathBuf::from("/nonexistent/must/not/be/opened.json");
    let mut platform = Platform::default();
    platform
        .object_stores
        .insert("aws_irsa".into(), amb_s3.clone());
    let pool = Pool::new(&platform, "prod", dir.path());
    let tid: TenantId = "1".parse().unwrap();
    let mut rec = Record::new(
        Tenant {
            ha: None,
            id: tid,
            name: "acme".into(),
            state: State::Active,
            placement_id: String::new(),
            storage_binding: Some("aws_irsa".into()),
            storage_binding_version: Some(1),
            retention_hold: false,
            quotas: Default::default(),
            policy: Default::default(),
        },
        1,
    );
    rec.bindings.insert(
        "aws_irsa".into(),
        BTreeMap::from([(1, amb_s3.fingerprint())]),
    );
    let binding = pool
        .binding(
            Identity {
                cluster: "prod".into(),
                tenant: tid,
                shard: 0,
                dictionary: rec.dictionary,
            },
            &rec,
        )
        .unwrap();
    let op = binding.operator("aws_irsa", 1, Role::Read).await.unwrap();
    assert_eq!(op.info().scheme(), "s3");
    assert!(
        pool.creds.lock().is_empty(),
        "ambient mode must bypass static credential file cache"
    );
}

#[cfg(test)]
#[tokio::test]
async fn object_backend_credential_hardening_no_secret_leaks_and_bounds() {
    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    opendal::HttpTransporter::install_default(ReqwestTransport::default());

    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(&Platform::default(), "sec", dir.path());

    // 1. Oversized credential file (> 1 MiB) is rejected without loading into cache.
    let big_cred = dir.path().join("big.json");
    fs::write(&big_cred, vec![b'a'; MAX_CRED_FILE_BYTES + 1]).unwrap();
    assert!(pool.load_creds(&big_cred).is_err());
    assert!(!pool.creds.lock().contains_key(&big_cred));

    // 2. Directory as credential_ref is rejected cleanly.
    let cred_dir = dir.path().join("cred_dir");
    fs::create_dir(&cred_dir).unwrap();
    assert!(pool.load_creds(&cred_dir).is_err());

    // 3. FIFO (named pipe) as credential_ref is rejected immediately without hanging!
    let fifo = dir.path().join("cred.fifo");
    let c_fifo = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
    assert!(pool.load_creds(&fifo).is_err());

    // 4. Symlink to a regular credential file (e.g. Kubernetes Secret mount) STILL works!
    let real_cred = dir.path().join("..data_creds.json");
    let link_cred = dir.path().join("k8s_creds.json");
    let body = br#"{"access_key_id":"AKIA_K8S","secret_access_key":"SECRET_K8S"}"#;
    fs::write(&real_cred, body).unwrap();
    std::os::unix::fs::symlink(&real_cred, &link_cred).unwrap();
    let (_, loaded) = pool.load_creds(&link_cred).unwrap();
    assert_eq!(loaded.as_ref(), body);

    // 5. Credential secrets NEVER leak in anyhow error messages across ALL remote backends!
    let mk_store = |service: Service, endpoint: &str, account_name: &str| Store {
        service,
        version: 1,
        root: "archive".into(),
        bucket: "sec-bucket".into(),
        endpoint: endpoint.into(),
        region: "us-east-1".into(),
        credential_mode: CredentialMode::File,
        account_name: account_name.into(),
        credential_ref: PathBuf::from("/tmp/c.json"),
        read_credential_ref: None,
        delete_credential_ref: None,
        encryption_key_ref: None,
        allowed_tenants: Default::default(),
        previous: vec![],
    };
    let secret_cases: Vec<(Store, Vec<u8>, &[&str])> = vec![
        (
            mk_store(Service::S3, "https://s3.us-east-1.amazonaws.com", ""),
            br#"{"access_key_id":"AKIA_LEAK_TEST","secret_access_key":"S3_SUPER_SECRET_XYZ\nINJECT","session_token":"S3_SESSION_TOK_999"}"#.to_vec(),
            &["S3_SUPER_SECRET_XYZ", "S3_SESSION_TOK_999", "AKIA_LEAK_TEST"],
        ),
        (
            mk_store(Service::Gcs, "", ""),
            br#"{"type":"service_account","private_key":"-----BEGIN PRIVATE KEY-----\nGCS_PRIVATE_KEY_CANARY_12345\n-----END PRIVATE KEY-----"}"#.to_vec(),
            &["GCS_PRIVATE_KEY_CANARY_12345"],
        ),
        (
            mk_store(Service::Gcs, "", ""),
            br#"{"service_account_json":"not-json-GCS_WRAP_SECRET_777"}"#.to_vec(),
            &["GCS_WRAP_SECRET_777"],
        ),
        (
            mk_store(Service::Azblob, "", "zmacct"),
            br#"{"account_key":"AZ_ACCOUNT_KEY_CANARY_888\r\n","sas_token":"AZ_SAS_CANARY_999"}"#.to_vec(),
            &["AZ_ACCOUNT_KEY_CANARY_888", "AZ_SAS_CANARY_999"],
        ),
        (
            mk_store(Service::Azblob, "", "zmacct"),
            br#"{"account_key":"!!!NOT_VALID_BASE64_AZ_CANARY_555!!!"}"#.to_vec(),
            &["AZ_CANARY_555"],
        ),
        (
            mk_store(Service::Oss, "https://oss-cn-hangzhou.aliyuncs.com", ""),
            br#"{"access_key_id":"LTAI_CANARY","access_key_secret":"OSS_SECRET_CANARY_333\n","security_token":"OSS_STS_CANARY_444"}"#.to_vec(),
            &["OSS_SECRET_CANARY_333", "OSS_STS_CANARY_444"],
        ),
        (
            mk_store(Service::Cos, "https://cos.ap-guangzhou.myqcloud.com", ""),
            br#"{"secret_id":"AKID_CANARY","secret_key":"COS_SECRET_CANARY_666\n","security_token":"COS_CAM_CANARY_777"}"#.to_vec(),
            &["COS_SECRET_CANARY_666", "COS_CAM_CANARY_777"],
        ),
    ];
    for (store, raw, canaries) in secret_cases {
        if let Err(err) = build_operator(&store, "archive/c/tenants/1", Some(&raw)) {
            let display = format!("{err:#}");
            let debug = format!("{err:?}");
            for canary in canaries {
                assert!(
                    !display.contains(canary) && !debug.contains(canary),
                    "secret canary `{canary}` leaked in error: display={display:?} debug={debug:?}"
                );
            }
        }
    }

    // 6. Path traversal, invalid endpoints, and bad buckets are rejected by build_operator.
    let s3_ok = mk_store(Service::S3, "https://s3.us-east-1.amazonaws.com", "");
    assert!(build_operator(&s3_ok, "archive/../escape/tenants/1", None).is_err());
    assert!(build_operator(&s3_ok, "/leading-slash/tenants/1", None).is_err());
    let mut s3_bad_ep = s3_ok.clone();
    s3_bad_ep.endpoint = "https://user:pass@evil.example.com".into();
    assert!(build_operator(&s3_bad_ep, "archive/c/tenants/1", None).is_err());
    let mut s3_bad_bucket = s3_ok.clone();
    s3_bad_bucket.bucket = "bad/bucket".into();
    assert!(build_operator(&s3_bad_bucket, "archive/c/tenants/1", None).is_err());
    let az_no_ep = mk_store(Service::Azblob, "", "");
    assert!(build_operator(&az_no_ep, "archive/c/tenants/1", None).is_err());

    // 7. Lane::debit never panics on extreme byte counts (Instant overflow guard).
    let lane = Lane {
        archive: Arc::new(Semaphore::new(1)),
        cold: Semaphore::new(1),
        rate: Some(1),
        next: Mutex::new(Instant::now()),
    };
    lane.debit(u64::MAX);
    assert!(lane.delay() <= Duration::from_secs(3601));

    // 8. Concurrent credential loads + rotation across 8 threads stay consistent without panics.
    let rot_path = dir.path().join("rot.json");
    fs::write(&rot_path, body).unwrap();
    let mut handles = Vec::new();
    for t in 0..8usize {
        let p = pool.clone();
        let path = rot_path.clone();
        let tmp = dir.path().join(format!("rot-{t}.tmp"));
        handles.push(std::thread::spawn(move || {
            for i in 0..40usize {
                if t == 0 {
                    let next =
                        format!(r#"{{"access_key_id":"AKIA_{i}","secret_access_key":"SEC_{i}"}}"#);
                    fs::write(&tmp, next.as_bytes()).unwrap();
                    let _ = fs::rename(&tmp, &path);
                }
                let _ = p.load_creds(&path);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

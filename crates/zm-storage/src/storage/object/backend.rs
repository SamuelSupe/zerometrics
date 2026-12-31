//! Only this module can turn a binding name into an object-store client.
//! Never log provider errors here. They may include endpoints and headers.
use super::{Damaged, Hash, Reference, cache::Cache, format, hex};
use crate::{
    codec::{self as wire, Id, sha256},
    config::Config,
    tenant::{Identity, NodeResources, Platform, Record, Service, Store, TenantId},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use opendal::{Operator, services};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt,
    ops::Range,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{runtime::Handle, sync::Semaphore};

#[derive(Deserialize)]
struct Credentials {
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
type PoolKey = (TenantId, String, u64, Role);
struct Client {
    fingerprint: Hash,
    op: Operator,
}

#[derive(Default, Clone, Serialize)]
pub(super) struct Capabilities {
    pub ready: bool,
    pub conditional_create: bool,
    pub multipart_min: Option<usize>,
    pub multipart_max: Option<usize>,
}
#[derive(Default)]
pub(super) struct Counters {
    pub approved_requests: AtomicU64,
    pub approved_bytes: AtomicU64,
    pub requests: AtomicU64,
    pub joined: AtomicU64,
    pub downloads: AtomicU64,
    pub hits: AtomicU64,
    pub failures: AtomicU64,
    pub uploads: AtomicU64,
    pub maintenance_downloads: AtomicU64,
    pub maintenance_requests: AtomicU64,
    pub verified: AtomicU64,
    pub last_error: Mutex<Option<&'static str>>,
    pub probe: Mutex<Capabilities>,
    pub last_scrub: AtomicU64,
    pub repairs: AtomicU64,
    pub suspect: Mutex<BTreeMap<Hash, i64>>,
}
pub struct Pool {
    pub space: crate::storage::space::Space,
    stores: BTreeMap<String, Store>,
    cluster: String,
    node_path: String,
    clients: Mutex<BTreeMap<PoolKey, Client>>,
    pub(super) runtime: Option<Handle>,
    pub(super) limits: NodeResources,
    pub(super) archive: Arc<Semaphore>,
    pub(super) jobs: Mutex<BTreeMap<TenantId, usize>>,
    pub(super) jobs_notify: tokio::sync::Notify,
    draining: tokio::sync::watch::Sender<bool>,
    readers: Mutex<BTreeMap<Hash, Vec<std::sync::Weak<Reference>>>>,
    pub(super) cold: Arc<Semaphore>,
    pub(super) cache: Cache,
    lanes: super::flow::Lanes,
}
pub struct Binding {
    pub(super) pool: Arc<Pool>,
    pub(super) record: Record,
    pub(super) scope: Identity,
    pub(super) stats: Counters,
    pub(super) enabled: AtomicBool,
    pub(super) revoked: tokio::sync::Notify,
    pub(super) working: AtomicBool,
    pub(super) flow: Arc<super::flow::Lane>,
    pub(super) downloads: super::read::Downloads,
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
    pub fn scoped(
        platform: &Platform,
        cluster: &str,
        root: &Path,
        node: Option<&str>,
    ) -> Arc<Self> {
        if platform.object_stores.values().any(|s| {
            s.service == Service::S3 || s.previous.iter().any(|p| p.service == Service::S3)
        }) {
            // The facade's automatic registry is disabled in the server.
            opendal::HttpTransporter::install_default(
                opendal_http_transport_reqwest::ReqwestTransport::default(),
            );
        }
        let mut limits = platform.node_resources.clone();
        if let (Some(root), Some(node)) = (&mut limits.disk_cache_dir, node) {
            *root = root.join(cluster).join("nodes").join(node);
        }
        Arc::new(Self {
            space: Default::default(),
            stores: platform.object_stores.clone(),
            cluster: cluster.into(),
            node_path: node.map(|n| format!("/nodes/{n}")).unwrap_or_default(),
            clients: Default::default(),
            jobs: Default::default(),
            jobs_notify: tokio::sync::Notify::new(),
            draining: tokio::sync::watch::Sender::new(false),
            readers: Default::default(),
            lanes: Default::default(),
            runtime: Handle::try_current().ok(),
            archive: Arc::new(Semaphore::new(limits.archive_upload_concurrency)),
            cold: Arc::new(Semaphore::new(limits.cold_read_concurrency)),
            cache: Cache::new(&limits, root, cluster),
            limits,
        })
    }
    pub async fn drain_workers(&self) {
        // The volume has closed its publication queue and revoked its
        // bindings. Drop outstanding provider futures before waiting for
        // the last worker. A durable upload intent is replayed on reopen.
        self.draining.send_replace(true);
        loop {
            let notified = self.jobs_notify.notified();
            if self.jobs.lock().is_empty() {
                break;
            }
            notified.await;
        }
    }
    pub fn attach(self: &Arc<Self>, cfg: &mut Config, r: &Record) -> Result<()> {
        if !r.tenant.policy.remote() {
            return Ok(());
        }
        let scope = cfg
            .identity
            .clone()
            .context("missing tenant for object tier")?;
        let binding = self.binding(scope, r)?;
        self.cache
            .set_share(r.id(), r.tenant.quotas.cache_bytes.unwrap_or(u64::MAX));
        cfg.archive = Some(binding);
        Ok(())
    }
    pub async fn check_binding(self: &Arc<Self>, r: &Record) -> Result<()> {
        let binding = self.binding(
            Identity {
                cluster: self.cluster.clone(),
                tenant: r.id(),
                dictionary: r.dictionary,
                shard: 0,
            },
            r,
        )?;
        tokio::time::timeout(Duration::from_secs(10), binding.probe())
            .await
            .context("archive probe timed out")?
            .map_err(|_| anyhow::anyhow!("archive probe failed"))
    }
    fn binding(self: &Arc<Self>, scope: Identity, r: &Record) -> Result<Arc<Binding>> {
        ensure!(
            scope.cluster == self.cluster
                && scope.tenant == r.id()
                && scope.dictionary == r.dictionary,
            "wrong tenant binding"
        );
        let binding = Arc::new(Binding {
            pool: self.clone(),
            record: r.clone(),
            scope,
            stats: Default::default(),
            enabled: AtomicBool::new(r.tenant.state.maintenance()),
            revoked: tokio::sync::Notify::new(),
            working: AtomicBool::new(false),
            flow: self
                .lanes
                .get(r.id(), r.quota_version, &r.tenant.quotas, &self.limits),
            downloads: Default::default(),
            cold_rate: Default::default(),
        });
        binding.store(binding.name(), r.binding_version)?;
        Ok(binding)
    }
    pub fn clear(&self, id: TenantId) -> Result<()> {
        self.clients.lock().retain(|(t, ..), _| *t != id);
        self.cache.clear(id)
    }
}
impl Binding {
    pub(in crate::storage) fn stop(&self) {
        self.enabled
            .store(false, std::sync::atomic::Ordering::Release);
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
        let mut suspect = self.stats.suspect.lock();
        if let std::collections::btree_map::Entry::Vacant(e) = suspect.entry(r.digest) {
            e.insert(0);
            tracing::warn!(tenant=%self.scope.tenant,shard=self.scope.shard,digest=%hex(&r.digest),version=r.header.binding_version,"archive verification requested");
        }
    }
    pub(super) fn busy(&self, hash: &Hash) -> bool {
        let mut readers = self.pool.readers.lock();
        if let Some(refs) = readers.get_mut(hash) {
            refs.retain(|r| r.strong_count() > 0);
            if !refs.is_empty() {
                return true;
            }
            readers.remove(hash);
        }
        false
    }
    // The call is made only for a key retired by the same volume's atomic
    // image transaction. Never discover deletion candidates by listing.
    pub async fn collect_detached(&self, r: &Reference) -> Result<bool> {
        self.check(r)?;
        if self.record.tenant.retention_hold
            || self.busy(&r.digest)
            || self.pool.jobs.lock().contains_key(&self.record.id())
        {
            return Ok(false);
        }
        let _permit = self.pool.archive.acquire().await?;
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
    fn store(&self, id: &str, v: u64) -> Result<&Store> {
        let s = self
            .pool
            .stores
            .get(id)
            .and_then(|s| s.version(v))
            .context("missing pinned binding")?;
        ensure!(
            (s.allowed_tenants.is_empty() || s.allowed_tenants.contains(&self.scope.tenant))
                && self.record.bindings.get(id).and_then(|h| h.get(&v)) == Some(&s.fingerprint()),
            "unauthorized or relocated binding"
        );
        Ok(s)
    }
    pub(super) fn check(&self, r: &Reference) -> Result<()> {
        r.validate(&self.scope)?;
        self.store(&r.header.binding, r.header.binding_version)?;
        Ok(())
    }
    async fn operator(&self, id: &str, version: u64, role: Role) -> Result<Operator> {
        let s = self.store(id, version)?;
        let key = (self.scope.tenant, id.to_owned(), version, role);
        let root = format!(
            "{}/{}{}/tenants/{}",
            s.root.trim_end_matches('/'),
            self.scope.cluster,
            self.pool.node_path,
            self.scope.tenant
        );
        let mut config = None;
        let mut fingerprint = [0; 32];
        if s.service == Service::S3 {
            let path = match role {
                Role::Read => s.read_credential_ref.as_ref(),
                Role::Delete => s.delete_credential_ref.as_ref(),
                Role::Write => None,
            }
            .unwrap_or(&s.credential_ref);
            let raw = tokio::fs::read(path)
                .await
                .map_err(|_| anyhow::anyhow!("cannot load object credentials"))?;
            fingerprint = sha256(&raw);
            config = Some(raw);
        }
        if let Some(c) = self.pool.clients.lock().get(&key)
            && c.fingerprint == fingerprint
        {
            return Ok(c.op.clone());
        }
        let op = if let Some(raw) = config {
            let creds: Credentials = serde_json::from_slice(&raw)
                .map_err(|_| anyhow::anyhow!("invalid object credentials"))?;
            ensure!(
                !creds.access_key_id.is_empty() && !creds.secret_access_key.is_empty(),
                "empty object credentials"
            );
            let mut builder = services::S3::default()
                .root(&root)
                .bucket(&s.bucket)
                .region(&s.region)
                .endpoint(&s.endpoint)
                .disable_config_load()
                .disable_ec2_metadata()
                .access_key_id(&creds.access_key_id)
                .secret_access_key(&creds.secret_access_key);
            if let Some(token) = creds.session_token {
                builder = builder.session_token(&token);
            }
            if let Some(kms) = &s.encryption_key_ref {
                builder = builder.server_side_encryption_with_customer_managed_kms_key(kms);
            }
            Operator::new(builder)?
        } else {
            Operator::new(services::Fs::default().root(&root))?
        };
        self.pool.clients.lock().insert(
            key,
            Client {
                op: op.clone(),
                fingerprint,
            },
        );
        Ok(op)
    }
    async fn client(&self, r: &Reference, role: Role) -> Result<Operator> {
        self.check(r)?;
        self.operator(&r.header.binding, r.header.binding_version, role)
            .await
    }
    async fn active(&self, role: Role) -> Result<Operator> {
        self.operator(self.name(), self.record.binding_version, role)
            .await
    }
    pub(super) async fn probe(&self) -> Result<()> {
        if self.stats.probe.lock().ready {
            return Ok(());
        }
        let w = self.active(Role::Write).await?;
        let r = self.active(Role::Read).await?;
        let d = self.active(Role::Delete).await?;
        let cap = w.info().capability();
        ensure!(
            r.info().capability().read
                && r.info().capability().stat
                && cap.write
                && d.info().capability().delete,
            "incomplete storage capabilities"
        );
        let key = format!(
            "shards/{:04}/probes/{}",
            self.scope.shard,
            hex(&Id::new().bytes())
        );
        let data = Bytes::from_static(b"ZeroMetrics-0.5");
        let conditional = cap.write_with_if_not_exists;
        let test = async {
            create(&w, &key, data.clone(), conditional).await?;
            if conditional {
                let error = w
                    .write_with(&key, data.clone())
                    .if_not_exists(true)
                    .await
                    .err()
                    .context("backend ignored conditional create")?;
                ensure!(
                    matches!(
                        error.kind(),
                        opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::AlreadyExists
                    ),
                    "conditional create unavailable"
                );
            }
            ensure!(
                probe_read(|| r.stat(&key)).await?.content_length() == data.len() as u64
                    && probe_read(|| r.read(&key)).await?.to_bytes() == data
                    && probe_read(|| r.read_with(&key).range(1..5))
                        .await?
                        .to_bytes()
                        == data.slice(1..5),
                "object capability probe failed"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        d.delete(&key).await?;
        test?;
        ensure!(
            !probe_read(|| r.exists(&key)).await?,
            "storage delete failed"
        );
        *self.stats.probe.lock() = Capabilities {
            ready: true,
            conditional_create: conditional,
            multipart_min: cap.write_multi_min_size,
            multipart_max: cap.write_multi_max_size,
        };
        Ok(())
    }
    pub(super) async fn range(&self, r: &Reference, range: Range<u64>) -> Result<Bytes> {
        ensure!(
            range.end <= r.size && range.start < range.end,
            "invalid object extent"
        );
        let size = range.end - range.start;
        let op = self.client(r, Role::Read).await?;
        self.stats.requests.fetch_add(1, Relaxed);
        let bytes = op.read_with(&r.key()).range(range).await?.to_bytes();
        self.stats.downloads.fetch_add(bytes.len() as u64, Relaxed);
        ensure!(bytes.len() as u64 == size, "short object read");
        Ok(bytes)
    }
    pub(super) async fn upload(&self, r: &Reference, data: Bytes) -> Result<()> {
        self.probe().await?;
        ensure!(
            r.header.binding == self.name()
                && r.header.binding_version == self.record.binding_version,
            "stale binding"
        );
        let op = self.client(r, Role::Write).await?;
        let conditional = self.stats.probe.lock().conditional_create;
        self.flow.debit(r.size);
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        create(&op, &r.key(), data, conditional).await?;
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("archive_after_upload");
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        create(&op, &r.sidecar(), wire::encode(r)?.into(), conditional).await?;
        self.stats.uploads.fetch_add(r.size, Relaxed);
        Ok(())
    }
    pub async fn inspect(&self, r: &Reference) -> Result<Bytes> {
        let op = self.client(r, Role::Read).await?;
        let path = r.key();
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        ensure!(
            op.stat(&path).await.map_err(read_error)?.content_length() == r.size,
            Damaged("archive size mismatch")
        );
        let meta = wire::encode(r)?;
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        ensure!(
            op.stat(&r.sidecar())
                .await
                .map_err(read_error)?
                .content_length()
                == meta.len() as u64,
            Damaged("archive manifest length mismatch")
        );
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        ensure!(
            op.read(&r.sidecar()).await.map_err(read_error)?.to_bytes() == meta,
            Damaged("archive manifest mismatch")
        );
        self.flow.debit(r.size);
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        let data = op.read(&path).await.map_err(read_error)?.to_bytes();
        self.stats
            .maintenance_downloads
            .fetch_add(data.len() as u64, Relaxed);
        format::verify(r, &data).map_err(|_| Damaged("archive digest or structure mismatch"))?;
        self.stats.verified.fetch_add(1, Relaxed);
        Ok(data)
    }
    /// Listing is used solely to report outstanding versions. It can never
    /// authorize deletion of a key missing from the committed manifest.
    pub(super) async fn history_remaining(&self, binding: &str, version: u64) -> Result<bool> {
        let store = self.store(binding, version)?;
        let op = self.operator(binding, version, Role::Read).await?;
        let versions = store.service == Service::S3;
        let cap = op.info().capability();
        ensure!(
            cap.list && (!versions || (cap.list_with_versions && cap.list_with_deleted)),
            "provider version history cannot be confirmed"
        );
        for sub in ["raw", "tiers", "manifests"] {
            let prefix = format!("shards/{:04}/{sub}/", self.scope.shard);
            let mut list = op.list_with(&prefix).recursive(true);
            if versions {
                list = list.versions(true).deleted(true);
            }
            if list
                .await?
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
        let read = self.client(r, Role::Read).await?;
        // Replaying a deletion must not create more versioned delete markers.
        for key in [r.key(), r.sidecar()] {
            if read.exists(&key).await? {
                d.delete(&key).await?;
            }
        }
        ensure!(
            !read.exists(&r.key()).await? && !read.exists(&r.sidecar()).await?,
            "object deletion incomplete"
        );
        Ok(())
    }
    pub(super) fn wait<T>(&self, f: impl Future<Output = Result<T>>) -> Result<T> {
        self.pool
            .runtime
            .as_ref()
            .context("missing object runtime")?
            .block_on(async {
                let mut closing = self.pool.draining.subscribe();
                ensure!(!*closing.borrow(), "archive volume closed");
                tokio::select! {
                    biased;
                    _ = closing.changed() => anyhow::bail!("archive volume closed"),
                    result = tokio::time::timeout(Duration::from_secs(30), f) => result?,
                }
            })
    }
}

// An interrupted read of the disposable capability object should not
// repeat its conditional PUTs or delay the archive until the next turn.
// Never replay a write, a metered query, or a permanent provider error.
async fn probe_read<T, F>(mut read: impl FnMut() -> F) -> opendal::Result<T>
where
    F: IntoFuture<Output = opendal::Result<T>>,
{
    match read().await {
        Err(e) if e.is_temporary() => {
            tracing::debug!("retrying temporary object probe read");
            tokio::time::sleep(Duration::from_millis(10)).await;
            read().await
        }
        result => result,
    }
}

async fn create(op: &Operator, key: &str, data: Bytes, conditional: bool) -> Result<()> {
    if conditional {
        op.write_with(key, data).if_not_exists(true).await?;
    } else {
        // Callers allocate a unique upload ID in a durable intent. A failed
        // attempt is abandoned or verified, never retried by overwriting.
        op.write(key, data).await?;
    }
    Ok(())
}

impl Binding {
    /// An interrupted restore is resumed using an identifier derived from
    /// its verified backup root. Never overwrite a conflicting destination.
    pub(super) async fn install(&self, r: &Reference, data: Bytes) -> Result<()> {
        self.probe().await?;
        let read = self.client(r, Role::Read).await?;
        let write = self.client(r, Role::Write).await?;
        let conditional = self.stats.probe.lock().conditional_create;
        for (path, bytes) in [
            (r.key(), data),
            (r.sidecar(), Bytes::from(wire::encode(r)?)),
        ] {
            if !read.exists(&path).await?
                && let Err(e) = create(&write, &path, bytes, conditional).await
                && !read.exists(&path).await?
            {
                return Err(e);
            }
        }
        self.inspect(r).await?;
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test]
async fn probe_retry_is_bounded_and_only_for_transient_reads() {
    use opendal::{Error, ErrorKind};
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

// Only an authoritative missing key or a failed integrity check can
// authorize replacement. A failed request may be the only copy of a write.
fn read_error(e: opendal::Error) -> anyhow::Error {
    if e.kind() == opendal::ErrorKind::NotFound && !e.is_temporary() {
        Damaged("committed archive key missing").into()
    } else {
        super::ColdFailure::Unavailable.into()
    }
}

const RAW_CHUNK: u64 = 8 << 20;
impl Binding {
    pub(super) async fn raw_range(&self, r: &Reference, range: Range<u64>) -> Result<Bytes> {
        ensure!(
            r.header.format == 4 && range.start < range.end && range.end <= r.size,
            "invalid raw range"
        );
        let n = range.end - range.start;
        let op = self.client(r, Role::Read).await?;
        self.flow.debit(n);
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        let data = op.read_with(&r.key()).range(range).await?.to_bytes();
        self.stats
            .maintenance_downloads
            .fetch_add(data.len() as u64, Relaxed);
        ensure!(data.len() as u64 == n, "short raw object read");
        Ok(data)
    }
    pub(super) async fn raw_digest(&self, r: &Reference, header: &super::Header) -> Result<Hash> {
        let mut hash = super::raw::start_hash(header)?;
        let mut original = super::raw::start_hash(&r.header)?;
        let mut start = 0;
        while start < r.size {
            let end = (start + RAW_CHUNK).min(r.size);
            let data = self.raw_range(r, start..end).await?;
            hash.update(&data);
            original.update(&data);
            start = end;
        }
        ensure!(
            original.finish().as_ref() == r.digest,
            Damaged("bad raw object checksum")
        );
        Ok(hash.finish().as_ref().try_into()?)
    }
    pub(super) async fn inspect_raw(&self, r: &Reference) -> Result<()> {
        let op = self.client(r, Role::Read).await?;
        self.stats.maintenance_requests.fetch_add(3, Relaxed);
        let meta = wire::encode(r)?;
        ensure!(
            op.stat(&r.key())
                .await
                .map_err(read_error)?
                .content_length()
                == r.size
                && op
                    .stat(&r.sidecar())
                    .await
                    .map_err(read_error)?
                    .content_length()
                    == meta.len() as u64
                && op.read(&r.sidecar()).await.map_err(read_error)?.to_bytes() == meta,
            Damaged("raw object manifest mismatch")
        );
        self.raw_digest(r, &r.header).await?;
        self.stats.verified.fetch_add(1, Relaxed);
        Ok(())
    }
    pub(super) async fn upload_raw(
        &self,
        r: &Reference,
        file: Option<&std::fs::File>,
        prior: Option<&Reference>,
    ) -> Result<()> {
        use std::os::unix::fs::FileExt;
        self.probe().await?;
        ensure!(
            r.header.format == 4
                && r.header.binding == self.name()
                && r.header.binding_version == self.record.binding_version,
            "stale raw binding"
        );
        let op = self.client(r, Role::Write).await?;
        let conditional = self.stats.probe.lock().conditional_create;
        let max = RAW_CHUNK.min(
            self.record
                .tenant
                .quotas
                .temporary_bytes
                .unwrap_or(u64::MAX),
        );
        let min = self.stats.probe.lock().multipart_min.unwrap_or(1) as u64;
        ensure!(max >= min.min(r.size), super::ColdFailure::Quota);
        let key = r.key();
        let mut stream = op
            .writer_with(&key)
            .if_not_exists(conditional)
            .chunk(max as usize)
            .await?;
        let result = async {
            let mut offset = 0;
            while offset < r.size {
                ensure!(self.enabled.load(Relaxed), "archive writer revoked");
                let end = (offset + max).min(r.size);
                let data = if let Some(f) = file {
                    let mut bytes = vec![0; (end - offset) as usize];
                    f.read_exact_at(&mut bytes, offset)?;
                    Bytes::from(bytes)
                } else {
                    self.raw_range(prior.context("raw source missing")?, offset..end)
                        .await?
                };
                self.flow.debit(end - offset);
                self.stats.maintenance_requests.fetch_add(1, Relaxed);
                stream.write(data).await?;
                offset = end;
            }
            stream.close().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(e) = result {
            let _ = stream.abort().await;
            return Err(e);
        }
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("raw_after_upload");
        self.stats.maintenance_requests.fetch_add(1, Relaxed);
        create(&op, &r.sidecar(), wire::encode(r)?.into(), conditional).await?;
        self.stats.uploads.fetch_add(r.size, Relaxed);
        self.inspect_raw(r).await
    }
}

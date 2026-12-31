use super::{Identity, Record, State, TenantId};
use crate::config::{Config, Tier, duration};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    #[default]
    Jwt,
    TrustedGatewayMtls,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Auth {
    pub mode: AuthMode,
    pub tenant_header: String,
    pub issuer: String,
    pub audience: String,
    pub key_ref: PathBuf,
    pub gateway_identity: String,
    pub identity_dir: PathBuf,
}
impl Default for Auth {
    fn default() -> Self {
        Self {
            mode: AuthMode::Jwt,
            tenant_header: "X-Scope-OrgID".into(),
            issuer: String::new(),
            audience: String::new(),
            key_ref: PathBuf::new(),
            gateway_identity: String::new(),
            identity_dir: PathBuf::new(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Service {
    Fs,
    #[serde(alias = "minio")]
    S3,
}

/// Only node configuration carries endpoints and credential references.
/// Durable commands carry a binding name and immutable version.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Store {
    pub service: Service,
    #[serde(default = "one")]
    pub version: u64,
    pub root: String,
    #[serde(default)]
    pub bucket: String,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default = "region")]
    pub region: String,
    #[serde(default)]
    pub credential_ref: PathBuf,
    #[serde(default)]
    pub read_credential_ref: Option<PathBuf>,
    #[serde(default)]
    pub delete_credential_ref: Option<PathBuf>,
    #[serde(default)]
    pub encryption_key_ref: Option<String>,
    #[serde(default)]
    pub allowed_tenants: BTreeSet<TenantId>,
    #[serde(default)]
    pub previous: Vec<Store>,
}
fn one() -> u64 {
    1
}
fn region() -> String {
    "us-east-1".into()
}
#[derive(Default, Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Location {
    #[default]
    Local,
    Object,
}
#[derive(Default, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct TierStorage {
    #[serde(rename = "type")]
    pub location: Location,
    #[serde(with = "duration")]
    pub evict_after: Duration,
}
impl TierStorage {
    pub fn remote(&self) -> bool {
        self.location == Location::Object
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeResources {
    pub query_queue_capacity: usize,
    pub query_timeout_ms: u64,
    pub slow_query_ms: u64,
    pub query_history: usize,
    pub archive_upload_concurrency: usize,
    pub cold_read_concurrency: usize,
    pub index_cache_mib: usize,
    pub disk_cache_gib: usize,
    pub disk_cache_dir: Option<PathBuf>,
    pub backup_dir: Option<PathBuf>,
    pub minimum_free_mib: usize,
    pub archive_block_kib: usize,
    /// Cap adjacent Range reads. Zero keeps every block in its own request.
    pub archive_range_kib: usize,
    pub archive_target_mib: usize,
    #[serde(with = "duration")]
    pub archive_max_wait: Duration,
    #[serde(with = "duration")]
    pub gc_grace: Duration,
    #[serde(with = "duration")]
    pub deletion_grace: Duration,
    pub max_open_tenants: usize,
    #[serde(with = "duration")]
    pub max_temporary_read: Duration,
}
impl Default for NodeResources {
    fn default() -> Self {
        Self {
            query_queue_capacity: 1024,
            query_timeout_ms: 120000,
            slow_query_ms: 1000,
            query_history: 100,
            archive_upload_concurrency: 4,
            cold_read_concurrency: 16,
            index_cache_mib: 256,
            disk_cache_gib: 100,
            disk_cache_dir: None,
            backup_dir: None,
            minimum_free_mib: 256,
            archive_block_kib: 512,
            archive_range_kib: 4096,
            archive_target_mib: 256,
            archive_max_wait: Duration::from_secs(60),
            gc_grace: Duration::from_secs(3600),
            deletion_grace: Duration::from_secs(86400),
            max_open_tenants: 4096,
            max_temporary_read: Duration::from_secs(3600),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Quotas {
    pub samples_per_second: Option<u64>,
    pub decoded_bytes_per_second: Option<u64>,
    pub new_series_per_second: Option<u64>,
    pub registered_series: Option<u64>,
    pub queued_bytes: Option<u64>,
    #[serde(alias = "query_concurrency")]
    pub concurrent_queries: Option<u64>,
    pub query_queue_timeout_ms: Option<u64>,
    pub queued_queries: Option<u64>,
    pub query_timeout_ms: Option<u64>,
    pub query_max_range_ms: Option<u64>,
    pub query_max_points: Option<u64>,
    pub query_max_response_bytes: Option<u64>,
    pub query_max_series: Option<u64>,
    pub query_max_samples: Option<u64>,
    pub query_memory_mib: Option<u64>,
    pub cold_read_mib_per_second: Option<u64>,
    pub cold_read_bytes: Option<u64>,
    pub cold_read_requests: Option<u64>,
    pub local_bytes: Option<u64>,
    pub remote_bytes: Option<u64>,
    pub temporary_bytes: Option<u64>,
    pub archive_mib_per_second: Option<u64>,
    pub archive_concurrency: Option<u64>,
    pub cold_read_concurrency: Option<u64>,
    pub cache_bytes: Option<u64>,
}
impl Quotas {
    pub fn cold_parallelism(&self, limits: &NodeResources) -> usize {
        self.cold_read_concurrency
            .unwrap_or(limits.cold_read_concurrency.div_ceil(2) as u64)
            .min(limits.cold_read_concurrency as u64) as usize
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    #[serde(with = "duration")]
    pub backfill_window: Duration,
    #[serde(with = "duration")]
    pub raw_retention: Duration,
    pub raw_storage: TierStorage,
    pub tiers: Vec<Tier>,
}
impl Policy {
    pub fn remote(&self) -> bool {
        self.raw_storage.remote() || self.tiers.iter().any(|t| t.storage.remote())
    }
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            backfill_window: Duration::from_secs(7200),
            raw_retention: Duration::ZERO,
            raw_storage: TierStorage::default(),
            tiers: vec![],
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Ha {
    pub cluster_label: String,
    pub replica_label: String,
    #[serde(with = "duration", alias = "dedup_window")]
    pub failover_timeout: Duration,
    pub max_clusters: usize,
}
impl Default for Ha {
    fn default() -> Self {
        Self {
            cluster_label: "cluster".into(),
            replica_label: "__replica__".into(),
            failover_timeout: Duration::from_secs(30),
            max_clusters: 1024,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Tenant {
    #[serde(default)]
    pub ha: Option<Ha>,
    pub id: TenantId,
    pub name: String,
    #[serde(default)]
    pub state: State,
    #[serde(default)]
    pub placement_id: String,
    #[serde(default)]
    pub storage_binding: Option<String>,
    /// Pin the bootstrap version explicitly when advancing the node's active store.
    #[serde(default)]
    pub storage_binding_version: Option<u64>,
    #[serde(default)]
    pub retention_hold: bool,
    #[serde(default)]
    pub quotas: Quotas,
    #[serde(default)]
    pub policy: Policy,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Platform {
    pub auth: Auth,
    pub object_stores: BTreeMap<String, Store>,
    pub node_resources: NodeResources,
    pub tenants: Vec<Tenant>,
}

pub fn identifier(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
}
impl Store {
    /// An operator may rotate credential files without relocating existing data.
    /// Endpoint, prefix and encryption-key changes require a new binding version.
    pub fn fingerprint(&self) -> [u8; 32] {
        let locator = (
            &self.service,
            &self.endpoint,
            &self.bucket,
            self.root.trim_end_matches('/'),
            &self.region,
            &self.encryption_key_ref,
        );
        let bytes = serde_json::to_vec(&locator).unwrap();
        ring::digest::digest(&ring::digest::SHA256, &bytes)
            .as_ref()
            .try_into()
            .unwrap()
    }
    pub fn version(&self, v: u64) -> Option<&Self> {
        std::iter::once(self)
            .chain(&self.previous)
            .find(|s| s.version == v)
    }
    fn validate(&self) -> Result<()> {
        ensure!(
            self.version > 0
                && !self.root.is_empty()
                && self.root.split('/').all(|c| c != ".." && c != ".")
                && !self.root.contains(['\\', '\0']),
            "invalid binding root or version"
        );
        match self.service {
            Service::Fs => ensure!(
                std::path::Path::new(&self.root).is_absolute() && self.encryption_key_ref.is_none(),
                "fs requires an absolute root and cannot use S3 KMS"
            ),
            Service::S3 => ensure!(
                !self.bucket.is_empty()
                    && !self.credential_ref.as_os_str().is_empty()
                    && !self.region.is_empty()
                    && (self.endpoint.starts_with("https://")
                        || self.endpoint.starts_with("http://"))
                    && !self.endpoint.contains(['@', '?', '#'])
                    && !self.root.starts_with('/'),
                "invalid S3 binding"
            ),
        }
        Ok(())
    }
}
impl Platform {
    /// All tenants share the node roster. Reserve one slot at creation so
    /// replay or a later replica move cannot run out of slots after commit.
    pub fn has_room(&self, records: &BTreeMap<TenantId, Record>) -> bool {
        records
            .values()
            .filter(|r| r.tenant.state != State::Purged)
            .count()
            < self.node_resources.max_open_tenants
    }
    pub fn validate(&self, cluster: &str, base: &Config) -> Result<()> {
        ensure!(identifier(cluster), "cluster_id is required");
        ensure!(
            self.auth
                .tenant_header
                .eq_ignore_ascii_case("X-Scope-OrgID"),
            "invalid tenant header"
        );
        match self.auth.mode {
            AuthMode::Jwt => ensure!(
                !self.auth.key_ref.as_os_str().is_empty()
                    && !self.auth.issuer.is_empty()
                    && !self.auth.audience.is_empty(),
                "JWT issuer, audience and key_ref are required"
            ),
            AuthMode::TrustedGatewayMtls => ensure!(
                identifier(&self.auth.gateway_identity)
                    && !self.auth.identity_dir.as_os_str().is_empty(),
                "pinned gateway identity and identity_dir are required"
            ),
        }
        let r = &self.node_resources;
        ensure!(
            (1..=120000).contains(&r.query_timeout_ms)
                && (1..=65536).contains(&r.query_queue_capacity)
                && (1..=1000).contains(&r.query_history)
                && r.slow_query_ms <= 86400000
                && (1..=1024).contains(&r.archive_upload_concurrency)
                && (1..=1024).contains(&r.cold_read_concurrency)
                && r.index_cache_mib <= 65536
                && r.disk_cache_gib <= 1_048_576
                && r.max_open_tenants >= self.tenants.len()
                && r.max_open_tenants > 0
                && r.max_temporary_read.as_millis() < i64::MAX as u128
                && (1..=1024).contains(&r.archive_block_kib)
                && r.archive_range_kib <= 65536
                && (1..=512).contains(&r.archive_target_mib)
                && [r.gc_grace, r.deletion_grace, r.archive_max_wait]
                    .iter()
                    .all(|t| t.as_millis() < i64::MAX as u128),
            "invalid node resources"
        );
        // Equal roots are safe because the backend always appends the
        // canonical tenant ID. A root nested under another tenant tree would
        // let a recursive history check escape its intended namespace.
        let mut namespaces = BTreeSet::new();
        for (id, b) in &self.object_stores {
            ensure!(identifier(id), "invalid storage binding");
            b.validate()?;
            let mut versions = BTreeSet::new();
            for v in &b.previous {
                v.validate()?;
                ensure!(
                    v.version < b.version && versions.insert(v.version) && v.previous.is_empty(),
                    "invalid binding version history"
                );
            }
            for v in std::iter::once(b).chain(&b.previous) {
                let provider = match v.service {
                    Service::Fs => (false, "", ""),
                    Service::S3 => (true, v.endpoint.trim_end_matches('/'), v.bucket.as_str()),
                };
                let namespace = PathBuf::from(&v.root).join(cluster).join("tenants");
                namespaces.insert((provider, namespace));
            }
        }
        for ((left, root), (right, next)) in namespaces.iter().zip(namespaces.iter().skip(1)) {
            ensure!(
                left != right || !next.starts_with(root),
                "nested tenant storage namespaces"
            );
        }
        ensure!(
            !self.tenants.is_empty(),
            "at least one explicit tenant is required"
        );
        let mut ids = BTreeSet::new();
        for t in &self.tenants {
            ensure!(ids.insert(t.id), "duplicate tenant id");
            self.record(t.clone(), base)?;
        }
        Ok(())
    }
    pub fn record(&self, t: Tenant, base: &Config) -> Result<Record> {
        ensure!(
            !t.name.trim().is_empty() && t.name.len() <= 256,
            "invalid tenant name"
        );
        ensure!(
            matches!(
                t.state,
                State::Creating | State::Active | State::ReadOnly | State::Frozen
            ),
            "invalid initial state"
        );
        if let Some(ha) = &t.ha {
            ensure!(
                ha.replica_label != ha.cluster_label
                    && [&ha.cluster_label, &ha.replica_label]
                        .iter()
                        .all(|s| identifier(s) && s.as_str() != crate::model::NAME)
                    && (100..=86_400_000).contains(&ha.failover_timeout.as_millis())
                    && (1..=65536).contains(&ha.max_clusters),
                "invalid HA replica policy"
            );
        }
        let mut version = 0;
        let mut bindings = BTreeMap::new();
        ensure!(
            t.storage_binding.is_some() || t.storage_binding_version.is_none(),
            "version without storage binding"
        );
        if let Some(id) = &t.storage_binding {
            let active = self
                .object_stores
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("unknown storage binding"))?;
            let store = active
                .version(t.storage_binding_version.unwrap_or(active.version))
                .ok_or_else(|| anyhow::anyhow!("unknown storage binding version"))?;
            bindings.insert(
                id.clone(),
                BTreeMap::from([(store.version, store.fingerprint())]),
            );
            ensure!(
                store.allowed_tenants.is_empty() || store.allowed_tenants.contains(&t.id),
                "binding not authorized"
            );
            version = store.version;
        }
        ensure!(
            version > 0 || !t.policy.remote(),
            "object tier requires a binding"
        );
        let q = &t.quotas;
        ensure!(
            serde_json::to_value(q)?
                .as_object()
                .unwrap()
                .values()
                .all(|n| n.is_null() || n.as_u64().is_some_and(|n| n > 0 && n <= i64::MAX as u64)),
            "invalid tenant quota"
        );
        let mut record = Record::new(t, version);
        record.bindings = bindings;
        record.engine(base, 0, 1).validate()?;
        Ok(record)
    }
    pub fn records(&self, base: &Config) -> Result<BTreeMap<TenantId, Record>> {
        self.tenants
            .iter()
            .map(|t| Ok((t.id, self.record(t.clone(), base)?)))
            .collect()
    }
}

impl Record {
    pub fn engine(&self, base: &Config, shard: u32, shards: u32) -> Config {
        let mut cfg = base.clone();
        cfg.minimum_free_mib = base.platform.node_resources.minimum_free_mib;
        cfg.platform = Default::default();
        let p = &self.tenant.policy;
        let q = &self.tenant.quotas;
        cfg.tiers = p.tiers.clone();
        cfg.backfill_window = p.backfill_window;
        cfg.raw_retention = p.raw_retention;
        cfg.raw_storage = p.raw_storage.clone();
        cfg.identity = Some(Identity {
            cluster: base.cluster_id.clone(),
            tenant: self.tenant.id,
            shard,
            dictionary: self.dictionary,
        });
        cfg.policy_version = self.policy_version;
        cfg.tier_since.clone_from(&self.tier_since);
        cfg.quotas = q.clone();
        cfg.shards = shards;
        if q.query_max_samples.is_some() {
            cfg.batch_queries = false;
            cfg.query_result_cache = false;
        }
        for quota in [
            &mut cfg.quotas.local_bytes,
            &mut cfg.quotas.remote_bytes,
            &mut cfg.quotas.temporary_bytes,
        ] {
            *quota = quota.map(|n| share(n, shard, shards));
        }
        cfg.retention_hold = self.tenant.retention_hold;
        if let Some(limit) = q.registered_series {
            // Fixed reservations are disjoint and survive failover. A zero
            // share may still accept samples for existing dictionary entries.
            cfg.series_reservation = Some(share(limit, shard, shards) as usize);
        }
        if let Some(n) = q.queued_bytes {
            cfg.max_ingest_mib = cfg
                .max_ingest_mib
                .min((n as usize).div_ceil(1 << 20).max(cfg.max_request_mib));
        }
        if let Some(n) = q.query_memory_mib {
            cfg.query_memory_mib = cfg.query_memory_mib.min(n as usize);
        }
        if let Some(n) = q.query_max_series {
            cfg.query_max_series = cfg.query_max_series.min(n as usize);
        }
        if let Some(n) = q.concurrent_queries {
            cfg.query_concurrency = cfg.query_concurrency.min(n as usize);
        }
        cfg.expected_series = cfg.expected_series.min(cfg.max_series).min(4096);
        cfg
    }
}

pub fn share(n: u64, shard: u32, shards: u32) -> u64 {
    n / shards as u64 + u64::from((shard as u64) < n % shards as u64)
}

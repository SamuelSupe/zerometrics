use super::wire::sha256;
use crate::config::{Config, WalMode};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::PathBuf,
};

pub type NodeId = u64;
pub type Shard = u32;
pub const VERSION: u32 = 6;
pub const FRAME: usize = 4 * 1024 * 1024;
pub const MAX_RPC: usize = 300 * 1024 * 1024;
pub(super) const ASYNC_FLUSH_MS: u64 = 1_000;
pub(super) const ASYNC_FLUSH_BYTES: u64 = 64 << 20;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: String,
    pub zone: String,
    #[serde(rename = "address")]
    pub rpc: String,
    #[serde(default)]
    pub dns_srv: Option<String>,
    #[serde(default = "weight")]
    pub weight: u32,
    pub volume_id: String,
    #[serde(default)]
    pub object_stores: BTreeMap<String, crate::tenant::Store>,
    pub data_dir: PathBuf,
    #[serde(default)]
    pub standby: bool,
    #[serde(default)]
    pub capacity_bytes: Option<u64>,
}
fn weight() -> u32 {
    100
}
pub(super) fn host_key(rpc: &str) -> String {
    let host = rpc.rsplit_once(':').map_or("", |v| v.0);
    host.trim_matches(['[', ']'])
        .parse::<std::net::IpAddr>()
        .map(|ip| ip.to_canonical().to_string())
        .unwrap_or_else(|_| host.trim_end_matches('.').to_ascii_lowercase())
}
impl Node {
    pub fn volume(&self) -> Result<super::wire::Id> {
        ensure!(
            self.volume_id.len() == 32 && self.volume_id.bytes().all(|c| c.is_ascii_hexdigit()),
            "expected 128-bit volume ID"
        );
        let id = u128::from_str_radix(&self.volume_id, 16)?;
        ensure!(id != 0, "invalid volume ID");
        Ok(super::wire::Id(id as u64, (id >> 64) as u64))
    }
    pub fn number(&self) -> NodeId {
        xxhash_rust::xxh3::xxh3_64(self.id.as_bytes())
    }
    fn host(&self) -> &str {
        self.rpc.rsplit_once(':').map_or("", |v| v.0)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    pub distinct_hosts: bool,
    pub distinct_zones: usize,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Insert {
    pub replicas: usize,
    pub http_addr: SocketAddr,
    pub grpc_addr: SocketAddr,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Select {
    pub replicas: usize,
    pub http_addr: SocketAddr,
    pub require_complete: bool,
    pub max_samples: usize,
    pub query_memory_mib: usize,
    pub query_max_series: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub wal: Option<WalMode>,
    pub max_series_per_shard: usize,
}
impl Default for Policy {
    fn default() -> Self {
        let cfg = Config::default();
        Self {
            wal: None,
            max_series_per_shard: cfg.max_series,
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transport {
    pub mutual_tls: bool,
    pub identity_dir: PathBuf,
    #[serde(default)]
    pub clients: Vec<String>,
    #[serde(default)]
    pub management: BTreeMap<String, String>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    pub repair_mib_per_sec: u64,
    pub repair_interval_secs: u64,
    pub handoff_grace_secs: u64,
    pub snapshot_entries: u64,
    pub working_set_mib: usize,
    pub snapshot_bytes: usize,
    pub block_cache_mib: usize,
    pub max_ingest_mib: usize,
    pub query_concurrency: usize,
    pub max_clock_skew_ms: u64,
    pub request_timeout_ms: u64,
    pub transfer_mib_per_sec: usize,
    pub checkpoint_mib_per_sec: usize,
    pub commit_batch_us: u64,
}
impl Default for Resources {
    fn default() -> Self {
        Self {
            repair_mib_per_sec: 32,
            repair_interval_secs: 60,
            handoff_grace_secs: 300,
            snapshot_entries: 16384,
            working_set_mib: 512,
            snapshot_bytes: 64 << 20,
            block_cache_mib: 512,
            max_ingest_mib: 256,
            query_concurrency: 8,
            max_clock_skew_ms: 2000,
            request_timeout_ms: 12_000,
            transfer_mib_per_sec: 128,
            checkpoint_mib_per_sec: 128,
            commit_batch_us: 0,
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
pub struct Deployment {
    #[serde(flatten)]
    pub platform: crate::tenant::Platform,
    pub cluster_id: String,
    pub routing_version: u32,
    #[serde(default)]
    pub restore_from: Option<String>,
    pub generation: u64,
    pub parent_digest: String,
    pub issued_at: i64,
    pub valid_until: i64,
    #[serde(skip)]
    pub digest: [u8; 32],
    #[serde(default)]
    pub previous: BTreeMap<String, u32>,
    #[serde(default)]
    pub previous_ranges: Option<Shard>,
    #[serde(skip)]
    pub coverage_digest: Option<String>,
    #[serde(default)]
    pub quota_strategy: QuotaStrategy,
    #[serde(default = "burst")]
    pub burst_percent: u64,
    #[serde(default)]
    pub instance_hosts: BTreeMap<String, String>,
    #[serde(skip)]
    pub access: BTreeMap<crate::tenant::TenantId, Access>,
    #[serde(default)]
    pub revoked_subjects: BTreeSet<String>,
    #[serde(default)]
    pub jwt_keys: BTreeMap<PathBuf, String>,
    #[serde(skip)]
    pub blocked: BTreeSet<(Option<crate::tenant::TenantId>, [u8; 32])>,
    #[serde(default)]
    pub write_mode: super::ring::WriteMode,
    #[serde(default = "indexed")]
    pub indexed_log: bool,
    #[serde(default = "indexed")]
    pub grouped_log: bool,
    #[serde(rename = "shard_count")]
    pub initial_shards: Shard,
    #[serde(default, rename = "virtual_slots")]
    pub shard_count: Shard,
    pub replication_factor: usize,
    pub placement: Placement,
    pub storage: Vec<Node>,
    pub ingest: Insert,
    pub query: Select,
    #[serde(default)]
    pub policy: Policy,
    pub transport: Transport,
    #[serde(default)]
    pub resources: Resources,
}
fn indexed() -> bool {
    true
}
pub fn valid_id(id: &str) -> bool {
    (1..=63).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        && !id.starts_with('-')
        && !id.ends_with('-')
}
impl Deployment {
    pub fn blocked(&self, id: crate::tenant::TenantId, actor: [u8; 32]) -> bool {
        !self.blocked.is_empty()
            && (self.blocked.contains(&(None, actor)) || self.blocked.contains(&(Some(id), actor)))
    }
    pub fn verifier(&self) -> Result<crate::tenant::auth::Verifier> {
        use base64::Engine;
        let read = |p: &PathBuf| -> Result<[u8; 32]> {
            let data = self
                .jwt_keys
                .get(p)
                .context("public key missing from signed deployment")?;
            base64::engine::general_purpose::STANDARD
                .decode(data)?
                .try_into()
                .map_err(|_| anyhow::anyhow!("expected a raw 32 byte Ed25519 public key"))
        };
        let auth = &self.platform.auth;
        let jwt = auth.mode == crate::tenant::AuthMode::Jwt;
        let mut keys = BTreeMap::new();
        for (id, settings) in &self.access {
            if let Some(p) = &settings.public_key {
                ensure!(
                    jwt,
                    "cannot combine per-tenant JWT keys and trusted gateway mTLS"
                );
                keys.insert(*id, read(p)?);
            }
        }
        let default = if jwt {
            Some(read(&auth.key_ref)?)
        } else {
            None
        };
        crate::tenant::auth::Verifier::cluster(auth, default, keys, self.blocked.clone())
    }
    pub fn current(&self) -> bool {
        let now = super::wall_ms().div_euclid(1000);
        self.issued_at <= now + 2 && now < self.valid_until
    }
    pub fn records(&self) -> Result<BTreeMap<crate::tenant::TenantId, crate::tenant::Record>> {
        let mut records = self.platform.records(&self.engine())?;
        for (id, record) in &mut records {
            let access = self.access.get(id).context("tenant versions missing")?;
            record.auth_epoch = access.auth_epoch;
            record.policy_version = access.policy_version;
            record.quota_version = access.quota_version;
            record.tier_since.clone_from(&access.tier_since);
            for (name, &boundary) in &record.tier_since {
                let tier = record
                    .tenant
                    .policy
                    .tiers
                    .iter()
                    .find(|t| &t.name == name)
                    .context("unknown rollup activation")?;
                ensure!(
                    boundary <= self.issued_at * 1000
                        && boundary.rem_euclid(tier.interval.as_millis() as i64) == 0,
                    "invalid rollup activation boundary"
                );
                record.effective_at = record.effective_at.max(boundary);
            }
            for (name, versions) in &access.binding_history {
                for &version in versions {
                    let store = self
                        .platform
                        .object_stores
                        .get(name)
                        .and_then(|s| s.version(version))
                        .context("missing historical storage binding")?;
                    ensure!(
                        store.allowed_tenants.is_empty() || store.allowed_tenants.contains(id),
                        "historical binding not authorized for tenant"
                    );
                    record
                        .bindings
                        .entry(name.clone())
                        .or_default()
                        .insert(version, store.fingerprint());
                }
            }
            if let Some(at) = access.delete_after {
                record.tenant.state = crate::tenant::State::PendingDeletion;
                record.delete_after = Some(at);
                record.deletion_generation = access.auth_epoch;
                if access.purge {
                    record.purge_started_at = Some(at);
                }
            }
        }
        Ok(records)
    }
    pub fn route(&self) -> Result<super::ring::Route> {
        super::ring::Route::configured(self)
    }
    pub fn layout(&self) -> [u8; 32] {
        // Membership and active ranges are versioned separately. A new
        // standby must be able to join without changing a volume identity.
        sha256(
            &serde_json::to_vec(&(
                VERSION,
                &self.cluster_id,
                self.indexed_log,
                self.grouped_log,
                self.shard_count,
                self.replication_factor,
                &self.placement,
                self.write_mode,
                &self.policy,
            ))
            .expect("canonical layout serialization"),
        )
    }
    pub fn endpoints(&self) -> impl Iterator<Item = &Node> {
        self.storage.iter()
    }
    pub fn node(&self, num: NodeId) -> Result<&Node> {
        self.endpoints()
            .find(|n| n.number() == num)
            .context("unknown storage member")
    }
    pub fn named(&self, id: &str) -> Result<&Node> {
        self.endpoints()
            .find(|n| n.id == id)
            .with_context(|| format!("unknown storage member {id}"))
    }
    pub fn endpoint(&self, name: &str) -> Result<&str> {
        if let Ok(node) = self.named(name) {
            return Ok(&node.rpc);
        }
        self.transport
            .management
            .get(name)
            .map(String::as_str)
            .context("gateway management listener not configured")
    }
    pub fn destination(&self, id: NodeId) -> Result<&str> {
        if let Ok(n) = self.node(id) {
            return Ok(&n.id);
        }
        self.transport
            .management
            .keys()
            .find(|k| xxhash_rust::xxh3::xxh3_64(k.as_bytes()) == id)
            .map(String::as_str)
            .context("unknown destination")
    }
    pub fn validate_placement(&self, ids: &[NodeId]) -> Result<()> {
        let wanted = self.replication_factor;
        ensure!(ids.len() == wanted, "wrong replica count");
        let members: Vec<_> = ids.iter().map(|id| self.node(*id)).collect::<Result<_>>()?;
        ensure!(
            members
                .iter()
                .map(|n| host_key(&n.rpc))
                .collect::<BTreeSet<_>>()
                .len()
                == wanted,
            "replicas require distinct hosts"
        );
        ensure!(
            members
                .iter()
                .map(|n| &n.zone)
                .collect::<BTreeSet<_>>()
                .len()
                >= self.placement.distinct_zones.min(wanted),
            "insufficient failure domains"
        );
        Ok(())
    }
    pub fn engine(&self) -> Config {
        Config {
            wal: self.write_mode.wal(),
            cluster_id: self.cluster_id.clone(),
            expected_series: 1024,
            max_series: self.policy.max_series_per_shard,
            query_result_cache: false,
            query_concurrency: self.resources.query_concurrency,
            query_block_cache_mib: self.resources.block_cache_mib,
            query_memory_mib: self.query.query_memory_mib,
            query_max_series: self.query.query_max_series,
            max_ingest_mib: self.resources.max_ingest_mib,
            ..Config::default()
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(valid_id(&self.cluster_id), "invalid cluster_id");
        ensure!(
            self.restore_from
                .as_ref()
                .is_none_or(|d| d.len() == 64 && d.bytes().all(|v| v.is_ascii_hexdigit())),
            "expected a SHA-256 recovery digest"
        );
        ensure!(
            self.initial_shards.is_power_of_two() && self.initial_shards <= self.shard_count,
            "shard_count must be a power of two within virtual_slots"
        );
        ensure!(
            self.previous_ranges
                .is_none_or(|count| !self.previous.is_empty()
                    && count.is_power_of_two()
                    && count <= self.shard_count),
            "invalid previous range count"
        );
        ensure!(self.routing_version == VERSION, "unknown routing_version");
        ensure!(
            self.shard_count.is_power_of_two() && self.shard_count <= 16384,
            "virtual_slots must be a power of two in 1..16384"
        );
        ensure!(self.replication_factor == 3, "replication_factor must be 3");
        ensure!(
            self.placement.distinct_hosts && self.placement.distinct_zones == 3,
            "invalid placement policy"
        );
        ensure!(
            !self.storage.is_empty() && self.storage.len() <= 1024,
            "invalid storage count"
        );
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        let mut volumes = BTreeSet::new();
        ensure!(
            (1..(u64::MAX / 2 - 1)).contains(&self.generation),
            "invalid generation"
        );
        ensure!(
            self.issued_at > 0
                && self.issued_at <= i64::MAX / 1000 - 604800
                && self.valid_until > self.issued_at
                && self.valid_until - self.issued_at <= 7 * 86400,
            "configuration lease must be at most seven days"
        );
        ensure!(
            (self.generation == 1 && self.parent_digest.is_empty())
                || (self.generation > 1
                    && self.parent_digest.len() == 64
                    && self.parent_digest.bytes().all(|b| b.is_ascii_hexdigit())),
            "invalid generation parent"
        );
        ensure!(self.burst_percent <= 1000, "invalid local burst");
        ensure!(
            self.ingest.replicas
                == self
                    .transport
                    .clients
                    .iter()
                    .filter(|id| id.starts_with("insert-"))
                    .count()
                && self.query.replicas
                    == self
                        .transport
                        .clients
                        .iter()
                        .filter(|id| id.starts_with("select-"))
                        .count(),
            "gateway identities must match allocated shares"
        );
        for n in self.endpoints() {
            ensure!(
                valid_id(&n.id)
                    && (1..=10000).contains(&n.weight)
                    && volumes.insert(n.volume()?)
                    && !n.zone.is_empty()
                    && n.number() != 0
                    && names.insert(&n.id)
                    && ids.insert(n.number()),
                "invalid or duplicate storage id {}",
                n.id
            );
            ensure!(
                !host_key(&n.rpc).is_empty()
                    && n.host()
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b))
                    && n.rpc
                        .rsplit_once(':')
                        .and_then(|(_, p)| p.parse::<u16>().ok())
                        .is_some_and(|p| p > 0)
                    && endpoints.insert(&n.rpc),
                "invalid or duplicate RPC endpoint"
            );
            ensure!(
                !n.data_dir.as_os_str().is_empty(),
                "missing storage data_dir"
            );
        }
        for name in &self.transport.clients {
            if name.starts_with("insert-") || name.starts_with("select-") {
                ensure!(
                    self.instance_hosts
                        .get(name)
                        .is_some_and(|v| v.len() == 64 && v.bytes().all(|c| c.is_ascii_hexdigit())),
                    "gateway {name} requires a host binding"
                );
                ensure!(
                    self.transport.management.contains_key(name),
                    "gateway {name} needs a management endpoint"
                );
            }
            super::rpc::role(self, name)?;
            ensure!(
                valid_id(name) && names.insert(name),
                "invalid or duplicate RPC identity"
            );
        }
        ensure!(
            self.transport.mutual_tls && !self.transport.identity_dir.as_os_str().is_empty(),
            "cluster RPC requires mutual TLS"
        );
        for (gateway, address) in &self.transport.management {
            ensure!(
                self.transport.clients.contains(gateway)
                    && (gateway.starts_with("insert-") || gateway.starts_with("select-"))
                    && ids.insert(xxhash_rust::xxh3::xxh3_64(gateway.as_bytes()))
                    && !host_key(address).is_empty()
                    && endpoints.insert(address),
                "invalid gateway management endpoint"
            );
        }
        self.route()?;
        ensure!(
            self.policy
                .wal
                .is_none_or(|wal| wal == self.write_mode.wal()),
            "fast, quorum and all require sync WAL; async requires async WAL"
        );
        ensure!(
            self.query.require_complete && self.query.max_samples == 50_000_000,
            "cluster requires complete results and the 50M PromQL limit"
        );
        ensure!(
            self.ingest.replicas > 0 && self.query.replicas > 0,
            "missing gateways"
        );
        ensure!(
            (1..=256).contains(&self.query.query_memory_mib)
                && (1..=1_000_000).contains(&self.query.query_max_series),
            "invalid global query limits"
        );
        let r = &self.resources;
        ensure!(
            (1..=65536).contains(&r.repair_mib_per_sec)
                && (1..=86400).contains(&r.repair_interval_secs)
                && (1..=604800).contains(&r.handoff_grace_secs)
                && (1000..=120000).contains(&r.request_timeout_ms)
                && (100..=60000).contains(&r.max_clock_skew_ms)
                && r.snapshot_entries >= 2
                && (8..=65536).contains(&r.working_set_mib)
                && (65536..=512 << 20).contains(&r.snapshot_bytes)
                && (1..=4096).contains(&r.transfer_mib_per_sec)
                && r.checkpoint_mib_per_sec <= 4096
                && r.commit_batch_us <= 10_000
                && (1..=256).contains(&r.query_concurrency),
            "invalid cluster resource limits"
        );
        let engine = self.engine();
        engine.validate()?;
        self.platform.validate(&self.cluster_id, &engine)?;
        self.verifier()?;
        let global = self.records()?;
        for node in &self.storage {
            if let Some(srv) = &node.dns_srv {
                super::discovery::validate(srv)?;
            }
            if !node.object_stores.is_empty() {
                let mut scoped = self.clone();
                scoped
                    .platform
                    .object_stores
                    .extend(node.object_stores.clone());
                scoped.platform.validate(&self.cluster_id, &engine)?;
                for (id, record) in scoped.records()? {
                    ensure!(
                        global[&id].binding_version == record.binding_version,
                        "use the same binding version across node-local destinations"
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaStrategy {
    #[default]
    StrictStatic,
    ElasticLocal,
}
fn burst() -> u64 {
    25
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Access {
    pub auth_epoch: u64,
    pub policy_version: u64,
    pub quota_version: u64,
    pub public_key: Option<PathBuf>,
    pub revoked_subjects: BTreeSet<String>,
    pub delete_after: Option<i64>,
    pub purge: bool,
    pub tier_since: BTreeMap<String, i64>,
    pub binding_history: BTreeMap<String, BTreeSet<u64>>,
}
impl Default for Access {
    fn default() -> Self {
        Self {
            auth_epoch: 1,
            policy_version: 1,
            quota_version: 1,
            public_key: None,
            revoked_subjects: Default::default(),
            delete_after: None,
            purge: false,
            tier_since: Default::default(),
            binding_history: Default::default(),
        }
    }
}

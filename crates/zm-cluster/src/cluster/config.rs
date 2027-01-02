use super::{hash_id, wire::sha256};
use crate::config::{Config, WalMode};
use anyhow::{Context, Result, anyhow, ensure};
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

fn weight() -> u32 {
    100
}
fn indexed() -> bool {
    true
}
fn burst() -> u64 {
    25
}

pub(super) fn is_gateway(name: &str) -> bool {
    name.starts_with("insert-") || name.starts_with("select-")
}
pub(super) fn hex_len(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit())
}
pub(super) fn host_key(rpc: &str) -> String {
    let host = rpc.rsplit_once(':').map_or("", |v| v.0);
    host.trim_matches(['[', ']'])
        .parse::<std::net::IpAddr>()
        .map(|ip| ip.to_canonical().to_string())
        .unwrap_or_else(|_| host.trim_end_matches('.').to_ascii_lowercase())
}
pub fn valid_id(id: &str) -> bool {
    let ok = id
        .bytes()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-');
    (1..=63).contains(&id.len()) && ok && !id.starts_with('-') && !id.ends_with('-')
}

macro_rules! default_struct {
    ($(#[$m:meta])* $vis:vis struct $name:ident { $($fvis:vis $f:ident : $t:ty = $d:expr),* $(,)? }) => {
        $(#[$m])*
        $vis struct $name { $($fvis $f: $t),* }
        impl Default for $name {
            fn default() -> Self { Self { $($f: $d),* } }
        }
    };
}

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
    #[serde(default)]
    pub volume_id: String,
    #[serde(default)]
    pub object_stores: BTreeMap<String, crate::tenant::Store>,
    pub data_dir: PathBuf,
    #[serde(default)]
    pub standby: bool,
    #[serde(default)]
    pub capacity_bytes: Option<u64>,
}
impl Node {
    pub fn volume(&self) -> Result<super::wire::Id> {
        ensure!(hex_len(&self.volume_id, 32), "bad volume ID");
        let id = u128::from_str_radix(&self.volume_id, 16)?;
        ensure!(id != 0, "zero volume ID");
        Ok(super::wire::Id(id as u64, (id >> 64) as u64))
    }
    pub fn number(&self) -> NodeId {
        hash_id(&self.id)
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
default_struct! {
    #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
    #[serde(default, deny_unknown_fields)]
    pub struct Policy {
        pub wal: Option<WalMode> = None,
        pub max_series_per_shard: usize = Config::default().max_series,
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
default_struct! {
    #[derive(Debug, Clone, Deserialize)]
    #[serde(default, deny_unknown_fields)]
    pub struct Resources {
        pub repair_mib_per_sec: u64 = 32,
        pub repair_interval_secs: u64 = 60,
        pub handoff_grace_secs: u64 = 300,
        pub snapshot_entries: u64 = 16384,
        pub working_set_mib: usize = 512,
        pub snapshot_bytes: usize = 64 << 20,
        pub block_cache_mib: usize = 512,
        pub max_ingest_mib: usize = 256,
        pub query_concurrency: usize = 8,
        pub max_clock_skew_ms: u64 = 2000,
        pub request_timeout_ms: u64 = 12_000,
        pub transfer_mib_per_sec: usize = 128,
        pub checkpoint_mib_per_sec: usize = 128,
        pub commit_batch_us: u64 = 0,
        pub query_result_cache: bool = false,
        pub discovery: super::discovery::DiscoveryConfig = super::discovery::DiscoveryConfig::default(),
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct Deployment {
    #[serde(flatten)]
    pub platform: crate::tenant::Platform,
    pub cluster_id: String,
    #[serde(default)]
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
    #[serde(default, rename = "shard_count")]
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

impl Deployment {
    pub fn blocked(&self, id: crate::tenant::TenantId, actor: [u8; 32]) -> bool {
        !self.blocked.is_empty()
            && (self.blocked.contains(&(None, actor)) || self.blocked.contains(&(Some(id), actor)))
    }
    pub fn verifier(&self) -> Result<crate::tenant::auth::Verifier> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        let read = |p: &PathBuf| -> Result<[u8; 32]> {
            let d = self.jwt_keys.get(p).context("missing JWT key")?;
            STANDARD
                .decode(d)?
                .try_into()
                .map_err(|_| anyhow!("bad Ed25519 key"))
        };
        let (auth, mut keys) = (&self.platform.auth, BTreeMap::new());
        let jwt = auth.mode == crate::tenant::AuthMode::Jwt;
        for (&id, s) in &self.access {
            if let Some(p) = &s.public_key {
                ensure!(jwt, "cannot mix JWT and mTLS");
                keys.insert(id, read(p)?);
            }
        }
        let default = jwt.then(|| read(&auth.key_ref)).transpose()?;
        crate::tenant::auth::Verifier::cluster(auth, default, keys, self.blocked.clone())
    }
    pub fn current(&self) -> bool {
        let now = super::wall_ms().div_euclid(1000);
        let skew = self.resources.max_clock_skew_ms.div_ceil(1000) as i64;
        self.issued_at <= now + skew && now < self.valid_until
    }
    pub fn records(&self) -> Result<BTreeMap<crate::tenant::TenantId, crate::tenant::Record>> {
        let mut records = self.platform.records(&self.engine())?;
        for (id, r) in &mut records {
            let a = self.access.get(id).context("missing tenant")?;
            (r.auth_epoch, r.policy_version, r.quota_version) =
                (a.auth_epoch, a.policy_version, a.quota_version);
            r.tier_since.clone_from(&a.tier_since);
            for (name, &b) in &r.tier_since {
                let tiers = &r.tenant.policy.tiers;
                let t = tiers
                    .iter()
                    .find(|t| &t.name == name)
                    .context("bad rollup")?;
                let step = t.interval.as_millis() as i64;
                let ok = b <= self.issued_at * 1000 && b.rem_euclid(step) == 0;
                ensure!(ok, "bad rollup boundary");
                r.effective_at = r.effective_at.max(b);
            }
            for (name, vs) in &a.binding_history {
                for &v in vs {
                    let st = self
                        .platform
                        .object_stores
                        .get(name)
                        .and_then(|s| s.version(v));
                    let s = st.context("missing binding")?;
                    let ok = s.allowed_tenants.is_empty() || s.allowed_tenants.contains(id);
                    ensure!(ok, "unauthorized binding");
                    r.bindings
                        .entry(name.clone())
                        .or_default()
                        .insert(v, s.fingerprint());
                }
            }
            if let Some(at) = a.delete_after {
                r.tenant.state = crate::tenant::State::PendingDeletion;
                r.delete_after = Some(at);
                r.deletion_generation = a.auth_epoch;
                r.purge_started_at = a.purge.then_some(at);
            }
        }
        Ok(records)
    }
    pub fn route(&self) -> Result<super::ring::Route> {
        super::ring::Route::configured(self)
    }
    pub fn discovery(&self) -> &super::discovery::DiscoveryConfig {
        &self.resources.discovery
    }
    pub fn layout(&self) -> [u8; 32] {
        let k = (
            VERSION,
            &self.cluster_id,
            self.indexed_log,
            self.grouped_log,
            self.shard_count,
            self.replication_factor,
            &self.placement,
            self.write_mode,
            &self.policy,
        );
        sha256(&serde_json::to_vec(&k).expect("layout json"))
    }
    pub fn endpoints(&self) -> impl Iterator<Item = &Node> {
        self.storage.iter()
    }
    pub fn node(&self, num: NodeId) -> Result<&Node> {
        self.endpoints()
            .find(|n| n.number() == num)
            .context("unknown storage")
    }
    pub fn named(&self, id: &str) -> Result<&Node> {
        self.endpoints()
            .find(|n| n.id == id)
            .with_context(|| format!("unknown storage {id}"))
    }
    pub fn endpoint(&self, name: &str) -> Result<&str> {
        if let Ok(n) = self.named(name) {
            return Ok(&n.rpc);
        }
        self.transport
            .management
            .get(name)
            .map(String::as_str)
            .context("no mgmt addr")
    }
    pub fn destination(&self, id: NodeId) -> Result<&str> {
        if let Ok(n) = self.node(id) {
            return Ok(&n.id);
        }
        let found = self.transport.management.keys().find(|k| hash_id(k) == id);
        found.map(String::as_str).context("unknown destination")
    }
    pub fn validate_placement(&self, ids: &[NodeId]) -> Result<()> {
        let rf = self.replication_factor;
        ensure!(ids.len() == rf, "wrong replica count");
        let ms: Vec<_> = ids.iter().map(|&id| self.node(id)).collect::<Result<_>>()?;
        let hosts: BTreeSet<_> = ms.iter().map(|n| host_key(&n.rpc)).collect();
        let zones: BTreeSet<_> = ms.iter().map(|n| &n.zone).collect();
        ensure!(hosts.len() == rf, "distinct hosts required");
        let z_ok = zones.len() >= self.placement.distinct_zones.min(rf);
        ensure!(z_ok, "insufficient zones");
        Ok(())
    }
    pub fn engine(&self) -> Config {
        Config {
            wal: self.write_mode.wal(),
            cluster_id: self.cluster_id.clone(),
            expected_series: 1024,
            max_series: self.policy.max_series_per_shard,
            query_result_cache: self.resources.query_result_cache,
            query_concurrency: self.resources.query_concurrency,
            query_block_cache_mib: self.resources.block_cache_mib,
            query_memory_mib: self.query.query_memory_mib,
            query_max_series: self.query.query_max_series,
            max_ingest_mib: self.resources.max_ingest_mib,
            ..Config::default()
        }
    }
    pub fn validate(&self) -> Result<()> {
        let (r, g, sc, is) = (
            &self.resources,
            self.generation,
            self.shard_count,
            self.initial_shards,
        );
        let clients = &self.transport.clients;
        let cnt = |p| clients.iter().filter(|id| id.starts_with(p)).count();
        let in_r = |v: u64, lo, hi| (lo..=hi).contains(&v);
        let res_ok = in_r(r.repair_mib_per_sec, 1, 65536)
            && in_r(r.repair_interval_secs, 1, 86400)
            && in_r(r.handoff_grace_secs, 1, 604800)
            && in_r(r.request_timeout_ms, 1000, 120000)
            && in_r(r.max_clock_skew_ms, 100, 60000)
            && r.snapshot_entries >= 2
            && in_r(r.working_set_mib as u64, 8, 65536)
            && in_r(r.snapshot_bytes as u64, 65536, 512 << 20)
            && in_r(r.transfer_mib_per_sec as u64, 1, 4096)
            && r.checkpoint_mib_per_sec <= 4096
            && r.commit_batch_us <= 10_000
            && in_r(r.query_concurrency as u64, 1, 256);
        let lease_ok = self.issued_at > 0
            && self.issued_at <= i64::MAX / 1000 - 604800
            && self.valid_until > self.issued_at
            && self.valid_until - self.issued_at <= 7 * 86400;
        let parent_ok = (g == 1 && self.parent_digest.is_empty())
            || (g > 1 && hex_len(&self.parent_digest, 64));
        let prev_ok = self
            .previous_ranges
            .is_none_or(|c| !self.previous.is_empty() && c.is_power_of_two() && c <= sc);
        let wal_ok = self.policy.wal.is_none_or(|w| w == self.write_mode.wal());
        ensure!(wal_ok, "WAL mode conflicts with write_mode");
        let core_ok = valid_id(&self.cluster_id)
            && self.restore_from.as_deref().is_none_or(|d| hex_len(d, 64))
            && is.is_power_of_two()
            && is <= sc
            && sc.is_power_of_two()
            && sc <= 16384
            && prev_ok
            && self.routing_version == VERSION
            && self.replication_factor == 3
            && self.placement.distinct_hosts
            && self.placement.distinct_zones == 3
            && !self.storage.is_empty()
            && self.storage.len() <= 1024
            && (1..(u64::MAX / 2 - 1)).contains(&g)
            && lease_ok
            && parent_ok
            && self.burst_percent <= 1000
            && self.ingest.replicas > 0
            && self.query.replicas > 0
            && self.ingest.replicas == cnt("insert-")
            && self.query.replicas == cnt("select-")
            && self.transport.mutual_tls
            && !self.transport.identity_dir.as_os_str().is_empty()
            && self.query.require_complete
            && self.query.max_samples == 50_000_000
            && (1..=256).contains(&self.query.query_memory_mib)
            && (1..=1_000_000).contains(&self.query.query_max_series)
            && res_ok;
        ensure!(core_ok, "invalid cluster deployment");
        let (mut names, mut eps) = (BTreeSet::new(), BTreeSet::new());
        let (mut ids, mut vols) = (BTreeSet::new(), BTreeSet::new());
        for n in self.endpoints() {
            let port = n
                .rpc
                .rsplit_once(':')
                .and_then(|(_, p)| p.parse::<u16>().ok())
                .is_some_and(|p| p > 0);
            let h_ch = n
                .host()
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b));
            let ok = valid_id(&n.id)
                && (1..=10000).contains(&n.weight)
                && vols.insert(n.volume()?)
                && !n.zone.is_empty()
                && n.number() != 0
                && names.insert(&n.id)
                && ids.insert(n.number())
                && !host_key(&n.rpc).is_empty()
                && h_ch
                && port
                && eps.insert(&n.rpc)
                && !n.data_dir.as_os_str().is_empty();
            ensure!(ok, "invalid storage {}", n.id);
        }
        for name in clients {
            if is_gateway(name) {
                let bound = self
                    .instance_hosts
                    .get(name)
                    .is_some_and(|v| hex_len(v, 64));
                let ok = bound && self.transport.management.contains_key(name);
                ensure!(ok, "invalid gateway {name}");
            }
            super::rpc::role(self, name)?;
            ensure!(valid_id(name) && names.insert(name), "bad client");
        }
        for (gw, addr) in &self.transport.management {
            let ok = clients.contains(gw)
                && is_gateway(gw)
                && ids.insert(hash_id(gw))
                && !host_key(addr).is_empty()
                && eps.insert(addr);
            ensure!(ok, "invalid management endpoint");
        }
        self.route()?;
        self.resources.discovery.validate()?;
        let engine = self.engine();
        engine.validate()?;
        self.platform.validate(&self.cluster_id, &engine)?;
        self.verifier()?;
        let global = self.records()?;
        for n in &self.storage {
            if let Some(srv) = &n.dns_srv {
                super::rpc::validate_srv(srv)?;
            }
            if !n.object_stores.is_empty() {
                let mut scoped = self.clone();
                scoped
                    .platform
                    .object_stores
                    .extend(n.object_stores.clone());
                scoped.platform.validate(&self.cluster_id, &engine)?;
                for (id, r) in scoped.records()? {
                    let same = global[&id].binding_version == r.binding_version;
                    ensure!(same, "mismatched binding version");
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

default_struct! {
    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[serde(default, deny_unknown_fields)]
    pub struct Access {
        pub auth_epoch: u64 = 1,
        pub policy_version: u64 = 1,
        pub quota_version: u64 = 1,
        pub public_key: Option<PathBuf> = None,
        pub revoked_subjects: BTreeSet<String> = Default::default(),
        pub delete_after: Option<i64> = None,
        pub purge: bool = false,
        pub tier_since: BTreeMap<String, i64> = Default::default(),
        pub binding_history: BTreeMap<String, BTreeSet<u64>> = Default::default(),
    }
}

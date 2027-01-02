use super::rbac::RbacRole;
use super::{Identity, Record, State, TenantId};
use crate::config::{Config, Tier, duration};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::{path::PathBuf, time::Duration};

macro_rules! cfg_types {
    {
        enums { $($(#[$em:meta])* pub enum $en:ident { $($ev:tt)+ })+ }
        defaults { $($(#[$m:meta])* pub struct $n:ident { $($(#[$fm:meta])* $f:ident : $t:ty = $d:expr),+ $(,)? })+ }
        plain { $($(#[$pm:meta])* pub struct $pn:ident { $($(#[$pfm:meta])* $pf:ident : $pt:ty),+ $(,)? })+ }
        quotas { $($(#[$qa:meta])* $qf:ident),+ $(,)? }
    } => {
        $($(#[$em])* #[serde(rename_all = "snake_case")] pub enum $en { $($ev)+ })+
        $($(#[$m])* pub struct $n { $($(#[$fm])* pub $f: $t,)+ } impl Default for $n { fn default() -> Self { Self { $($f: $d,)+ } } })+
        $($(#[$pm])* pub struct $pn { $($(#[$pfm])* pub $pf: $pt,)+ })+
        #[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
        #[serde(default, deny_unknown_fields)]
        pub struct Quotas { $($(#[$qa])* pub $qf: Option<u64>,)+ }
        impl Quotas { fn valid(&self) -> bool { [$(self.$qf),+].into_iter().all(|v| v.is_none_or(|n| n > 0 && n <= i64::MAX as u64)) } }
    };
}
fn one() -> u64 {
    1
}
fn region() -> String {
    "us-east-1".into()
}

cfg_types! {
    enums {
        #[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)] pub enum AuthMode { #[default] Jwt, Oidc, TrustedGatewayMtls }
        #[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)] pub enum Service { Fs, #[serde(alias = "minio")] S3, Gcs, #[serde(alias = "azure")] Azblob, Oss, Cos }
        #[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)] pub enum CredentialMode { #[default] File, #[serde(alias = "iam", alias = "workload_identity", alias = "managed_identity")] Ambient }
        #[derive(Default, Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)] pub enum Location { #[default] Local, Object }
    }
    defaults {
        #[derive(Clone, Debug, Serialize, Deserialize)] #[serde(default, deny_unknown_fields)]
        pub struct Auth {
            mode: AuthMode = AuthMode::Jwt, tenant_header: String = "X-Scope-OrgID".into(),
            issuer: String = String::new(), audience: String = String::new(),
            key_ref: PathBuf = PathBuf::new(), gateway_identity: String = String::new(), identity_dir: PathBuf = PathBuf::new(),
            jwks_url: String = String::new(), jwks_refresh_secs: u64 = 300,
            tenant_claim: String = "tenant".into(), roles_claim: String = "roles".into(),
            scope_claim: String = "scope".into(), rbac_roles: BTreeMap<String, RbacRole> = BTreeMap::new(),
        }
        #[derive(Clone, Debug, Serialize, Deserialize)] #[serde(default, deny_unknown_fields)]
        pub struct NodeResources {
            query_queue_capacity: usize = 1024, query_timeout_ms: u64 = 120_000, slow_query_ms: u64 = 1000,
            query_history: usize = 100, archive_upload_concurrency: usize = 4, cold_read_concurrency: usize = 16,
            index_cache_mib: usize = 256, disk_cache_gib: usize = 100, disk_cache_dir: Option<PathBuf> = None,
            backup_dir: Option<PathBuf> = None, minimum_free_mib: usize = 256, archive_block_kib: usize = 512,
            archive_range_kib: usize = 4096, archive_target_mib: usize = 256,
            #[serde(with = "duration")] archive_max_wait: Duration = Duration::from_secs(60),
            #[serde(with = "duration")] gc_grace: Duration = Duration::from_secs(3600),
            #[serde(with = "duration")] deletion_grace: Duration = Duration::from_secs(86_400),
            max_open_tenants: usize = 4096,
            #[serde(with = "duration")] max_temporary_read: Duration = Duration::from_secs(3600),
        }
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)] #[serde(default, deny_unknown_fields)]
        pub struct Policy {
            #[serde(with = "duration")] backfill_window: Duration = Duration::from_secs(7200),
            #[serde(with = "duration")] raw_retention: Duration = Duration::ZERO,
            raw_storage: TierStorage = TierStorage::default(), tiers: Vec<Tier> = vec![],
        }
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)] #[serde(default, deny_unknown_fields)]
        pub struct Ha {
            cluster_label: String = "cluster".into(), replica_label: String = "__replica__".into(),
            #[serde(with = "duration", alias = "dedup_window")] failover_timeout: Duration = Duration::from_secs(30),
            max_clusters: usize = 1024,
        }
    }
    plain {
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)] #[serde(deny_unknown_fields)]
        pub struct Store {
            service: Service, #[serde(default = "one")] version: u64, root: String,
            #[serde(default)] bucket: String, #[serde(default)] endpoint: String, #[serde(default = "region")] region: String,
            #[serde(default)] credential_mode: CredentialMode, #[serde(default)] account_name: String,
            #[serde(default)] credential_ref: PathBuf, #[serde(default)] read_credential_ref: Option<PathBuf>,
            #[serde(default)] delete_credential_ref: Option<PathBuf>, #[serde(default)] encryption_key_ref: Option<String>,
            #[serde(default)] allowed_tenants: BTreeSet<TenantId>, #[serde(default)] previous: Vec<Store>,
        }
        #[derive(Default, Clone, Debug, Serialize, Deserialize, PartialEq, Eq)] #[serde(default, deny_unknown_fields)]
        pub struct TierStorage { #[serde(rename = "type")] location: Location, #[serde(with = "duration")] evict_after: Duration }
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)] #[serde(deny_unknown_fields)]
        pub struct Tenant {
            #[serde(default)] ha: Option<Ha>, id: TenantId, name: String, #[serde(default)] state: State,
            #[serde(default)] placement_id: String, #[serde(default)] storage_binding: Option<String>,
            #[serde(default)] storage_binding_version: Option<u64>, #[serde(default)] retention_hold: bool,
            #[serde(default)] quotas: Quotas, #[serde(default)] policy: Policy,
        }
        #[derive(Clone, Debug, Default, Serialize, Deserialize)] #[serde(default, deny_unknown_fields)]
        pub struct Platform { auth: Auth, object_stores: BTreeMap<String, Store>, node_resources: NodeResources, tenants: Vec<Tenant> }
    }
    quotas {
        samples_per_second, decoded_bytes_per_second, new_series_per_second, registered_series, queued_bytes,
        #[serde(alias = "query_concurrency")] concurrent_queries, query_queue_timeout_ms, queued_queries,
        query_timeout_ms, query_max_range_ms, query_max_points, query_max_response_bytes, query_max_series,
        query_max_samples, query_memory_mib, cold_read_mib_per_second, cold_read_bytes, cold_read_requests,
        local_bytes, remote_bytes, temporary_bytes, archive_mib_per_second, archive_concurrency,
        cold_read_concurrency, cache_bytes,
    }
}

impl Service {
    /// Returns `true` for cloud/remote object storage services requiring HTTP transport.
    pub fn is_remote(self) -> bool {
        self != Self::Fs
    }
}

impl TierStorage {
    pub fn remote(&self) -> bool {
        self.location == Location::Object
    }
}
impl Policy {
    pub fn remote(&self) -> bool {
        self.raw_storage.remote() || self.tiers.iter().any(|t| t.storage.remote())
    }
}
impl Quotas {
    pub fn cold_parallelism(&self, limits: &NodeResources) -> usize {
        let cap = limits.cold_read_concurrency as u64;
        let def = limits.cold_read_concurrency.div_ceil(2) as u64;
        self.cold_read_concurrency.unwrap_or(def).min(cap) as usize
    }
}
pub fn identifier(s: &str) -> bool {
    let ok = |b: u8| b.is_ascii_alphanumeric() || b"_-".contains(&b);
    (1..=63).contains(&s.len()) && s.bytes().all(ok)
}

fn valid_http_authority(authority: &str) -> bool {
    if authority.is_empty()
        || authority.contains(['@', '\\'])
        || authority
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((addr, tail)) = rest.split_once(']') else {
            return false;
        };
        if addr.is_empty() || addr.contains('[') {
            return false;
        }
        return match tail {
            "" => true,
            t => t
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .is_some_and(|p| p > 0),
        };
    }
    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (authority, None),
    };
    if host.is_empty() || host.contains(':') {
        return false;
    }
    port.is_none_or(|p| p.parse::<u16>().is_ok_and(|n| n > 0))
}

fn valid_http_endpoint(ep: &str) -> bool {
    if ep.len() > 2048 || ep.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let Some(rest) = ep
        .strip_prefix("https://")
        .or_else(|| ep.strip_prefix("http://"))
    else {
        return false;
    };
    if ep.contains(['@', '?', '#', '\\']) {
        return false;
    }
    let authority = rest.split('/').next().unwrap_or("");
    valid_http_authority(authority)
}

pub(crate) fn valid_jwks_url(url: &str) -> bool {
    if url.is_empty()
        || url.len() > 2048
        || url.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    if let Some(rest) = url.strip_prefix("file:///") {
        return !rest.is_empty()
            && !rest.contains(['\\', '\0', '?', '#'])
            && rest.split('/').all(|seg| seg != "..");
    }
    if let Some(rest) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
    {
        if rest.contains(['#', '\\']) {
            return false;
        }
        let authority = rest.split(['/', '?']).next().unwrap_or("");
        return valid_http_authority(authority);
    }
    false
}

impl Store {
    /// Effective HTTP endpoint for remote backends, deriving default cloud endpoints
    /// when omitted (e.g. `https://<account>.blob.core.windows.net` for Azure Blob).
    pub fn resolved_endpoint(&self) -> String {
        match self.service {
            Service::Azblob if self.endpoint.is_empty() && !self.account_name.is_empty() => {
                format!("https://{}.blob.core.windows.net", self.account_name)
            }
            Service::Gcs if self.endpoint.is_empty() => "https://storage.googleapis.com".into(),
            _ => self.endpoint.clone(),
        }
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        let (r, e, b, k) = (
            self.root.trim_end_matches('/'),
            &self.endpoint,
            &self.bucket,
            &self.encryption_key_ref,
        );
        // Preserve bit-exact fingerprint for existing manifests (empty `account_name`).
        if self.account_name.is_empty() {
            let loc = (&self.service, e, b, r, &self.region, k);
            crate::codec::sha256(&serde_json::to_vec(&loc).unwrap())
        } else {
            let loc = (&self.service, e, b, r, &self.region, k, &self.account_name);
            crate::codec::sha256(&serde_json::to_vec(&loc).unwrap())
        }
    }
    pub fn version(&self, v: u64) -> Option<&Self> {
        std::iter::once(self)
            .chain(&self.previous)
            .find(|s| s.version == v)
    }
    pub fn validate(&self) -> Result<()> {
        let ok = self.version > 0
            && !self.root.is_empty()
            && !self.root.contains(['\\', '\0'])
            && self.root.split('/').all(|c| c != ".." && c != ".");
        ensure!(ok, "invalid binding root");
        let cred_ok = self.credential_mode == CredentialMode::Ambient
            || !self.credential_ref.as_os_str().is_empty();
        match self.service {
            Service::Fs => {
                let ok = std::path::Path::new(&self.root).is_absolute()
                    && self.encryption_key_ref.is_none();
                ensure!(ok, "invalid fs binding");
            }
            Service::S3 => {
                let s3 = valid_http_endpoint(&self.endpoint)
                    && !self.root.starts_with('/')
                    && !self.bucket.is_empty()
                    && !self.region.is_empty()
                    && cred_ok;
                ensure!(s3, "invalid S3 binding");
            }
            Service::Gcs => {
                let ep_ok = self.endpoint.is_empty() || valid_http_endpoint(&self.endpoint);
                let gcs =
                    ep_ok && !self.root.starts_with('/') && !self.bucket.is_empty() && cred_ok;
                ensure!(gcs, "invalid GCS binding");
            }
            Service::Azblob => {
                let has_ep = !self.endpoint.is_empty();
                let acct_ok = !self.account_name.is_empty() && identifier(&self.account_name);
                let ep_ok = !has_ep || valid_http_endpoint(&self.endpoint);
                let az = ep_ok
                    && (has_ep || acct_ok)
                    && !self.root.starts_with('/')
                    && !self.bucket.is_empty()
                    && cred_ok;
                ensure!(az, "invalid Azure Blob binding");
            }
            Service::Oss => {
                let oss = valid_http_endpoint(&self.endpoint)
                    && !self.root.starts_with('/')
                    && !self.bucket.is_empty()
                    && cred_ok;
                ensure!(oss, "invalid OSS binding");
            }
            Service::Cos => {
                let cos = valid_http_endpoint(&self.endpoint)
                    && !self.root.starts_with('/')
                    && !self.bucket.is_empty()
                    && cred_ok;
                ensure!(cos, "invalid COS binding");
            }
        }
        Ok(())
    }
}

impl Platform {
    pub(super) fn live_count(recs: &BTreeMap<TenantId, Record>) -> usize {
        recs.values()
            .filter(|r| r.tenant.state != State::Purged)
            .count()
    }
    pub fn has_room(&self, recs: &BTreeMap<TenantId, Record>) -> bool {
        Self::live_count(recs) < self.node_resources.max_open_tenants
    }
    pub fn validate(&self, cluster: &str, base: &Config) -> Result<()> {
        let (a, r) = (&self.auth, &self.node_resources);
        ensure!(identifier(cluster), "cluster_id is required");
        let hdr = a.tenant_header.eq_ignore_ascii_case("X-Scope-OrgID");
        ensure!(hdr, "invalid tenant header");
        let auth_ok = match a.mode {
            AuthMode::Jwt => {
                !a.key_ref.as_os_str().is_empty() && !a.issuer.is_empty() && !a.audience.is_empty()
            }
            AuthMode::Oidc => {
                !a.issuer.is_empty()
                    && !a.audience.is_empty()
                    && valid_jwks_url(&a.jwks_url)
                    && (1..=86_400).contains(&a.jwks_refresh_secs)
            }
            AuthMode::TrustedGatewayMtls => {
                identifier(&a.gateway_identity) && !a.identity_dir.as_os_str().is_empty()
            }
        };
        ensure!(auth_ok, "invalid auth config");
        for (name, role) in &a.rbac_roles {
            ensure!(!name.trim().is_empty(), "empty rbac role name");
            role.validate()?;
        }
        let ok_r = (1..=120_000).contains(&r.query_timeout_ms)
            && (1..=65_536).contains(&r.query_queue_capacity)
            && (1..=1000).contains(&r.query_history)
            && r.slow_query_ms <= 86_400_000
            && (1..=1024).contains(&r.archive_upload_concurrency)
            && (1..=1024).contains(&r.cold_read_concurrency)
            && r.index_cache_mib <= 65_536
            && r.disk_cache_gib <= 1_048_576
            && (1..=1024).contains(&r.archive_block_kib)
            && r.archive_range_kib <= 65_536
            && (1..=512).contains(&r.archive_target_mib)
            && r.max_open_tenants >= self.tenants.len().max(1);
        let durs = [
            r.max_temporary_read,
            r.gc_grace,
            r.deletion_grace,
            r.archive_max_wait,
        ];
        ensure!(
            ok_r && durs.iter().all(|t| t.as_millis() < i64::MAX as u128),
            "invalid node resources"
        );
        let mut ns = BTreeSet::new();
        for (id, b) in &self.object_stores {
            ensure!(identifier(id), "invalid storage binding");
            b.validate()?;
            let mut vs = BTreeSet::new();
            for v in &b.previous {
                v.validate()?;
                let ok = v.version < b.version && vs.insert(v.version) && v.previous.is_empty();
                ensure!(ok, "invalid binding history");
            }
            for v in std::iter::once(b).chain(&b.previous) {
                let k = if v.service.is_remote() {
                    (
                        v.service,
                        v.resolved_endpoint().trim_end_matches('/').to_owned(),
                        v.bucket.clone(),
                    )
                } else {
                    (Service::Fs, String::new(), String::new())
                };
                ns.insert((k, PathBuf::from(&v.root).join(cluster).join("tenants")));
            }
        }
        for ((l, root), (rn, next)) in ns.iter().zip(ns.iter().skip(1)) {
            let ok = l != rn || !next.starts_with(root);
            ensure!(ok, "nested tenant storage namespaces");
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
        let name_ok = !t.name.trim().is_empty() && t.name.len() <= 256;
        ensure!(name_ok, "invalid tenant name");
        let st_ok = matches!(
            t.state,
            State::Creating | State::Active | State::ReadOnly | State::Frozen
        );
        ensure!(st_ok, "invalid initial state");
        if let Some(ha) = &t.ha {
            let lbls = [&ha.cluster_label, &ha.replica_label];
            let l_ok = ha.replica_label != ha.cluster_label
                && lbls
                    .iter()
                    .all(|s| identifier(s) && s.as_str() != crate::model::NAME);
            let ok = l_ok
                && (100..=86_400_000).contains(&ha.failover_timeout.as_millis())
                && (1..=65_536).contains(&ha.max_clusters);
            ensure!(ok, "invalid HA policy");
        }
        let bv_ok = t.storage_binding.is_some() || t.storage_binding_version.is_none();
        ensure!(bv_ok, "version without binding");
        let (mut ver, mut bindings) = (0, BTreeMap::new());
        if let Some(id) = &t.storage_binding {
            let act = self.object_stores.get(id).context("unknown binding")?;
            let v = t.storage_binding_version.unwrap_or(act.version);
            let st = act.version(v).context("unknown binding version")?;
            bindings.insert(id.clone(), BTreeMap::from([(st.version, st.fingerprint())]));
            let allow = st.allowed_tenants.is_empty() || st.allowed_tenants.contains(&t.id);
            ensure!(allow, "binding unauthorized");
            ver = st.version;
        }
        ensure!(
            ver > 0 || !t.policy.remote(),
            "object tier requires a binding"
        );
        ensure!(t.quotas.valid(), "invalid tenant quota");
        let mut rec = Record::new(t, ver);
        rec.bindings = bindings;
        rec.engine(base, 0, 1).validate()?;
        Ok(rec)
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
        let (mut c, p, q) = (base.clone(), &self.tenant.policy, &self.tenant.quotas);
        c.minimum_free_mib = base.platform.node_resources.minimum_free_mib;
        c.platform = Default::default();
        (c.tiers, c.backfill_window) = (p.tiers.clone(), p.backfill_window);
        (c.raw_retention, c.raw_storage) = (p.raw_retention, p.raw_storage.clone());
        let (cluster, tenant, dictionary) =
            (base.cluster_id.clone(), self.tenant.id, self.dictionary);
        c.identity = Some(Identity {
            cluster,
            tenant,
            shard,
            dictionary,
        });
        (c.policy_version, c.quotas) = (self.policy_version, q.clone());
        (c.shards, c.retention_hold) = (shards, self.tenant.retention_hold);
        c.tier_since.clone_from(&self.tier_since);
        if q.query_max_samples.is_some() {
            (c.batch_queries, c.query_result_cache) = (false, false);
        }
        let sh = |x: Option<u64>| x.map(|n| share(n, shard, shards));
        (c.quotas.local_bytes, c.quotas.remote_bytes) = (sh(q.local_bytes), sh(q.remote_bytes));
        c.quotas.temporary_bytes = sh(q.temporary_bytes);
        c.series_reservation = sh(q.registered_series).map(|n| n as usize);
        if let Some(n) = q.queued_bytes {
            let cap = (n as usize).div_ceil(1 << 20).max(c.max_request_mib);
            c.max_ingest_mib = c.max_ingest_mib.min(cap);
        }
        let cap = |d: &mut usize, l: Option<u64>| {
            if let Some(n) = l {
                *d = (*d).min(n as usize);
            }
        };
        cap(&mut c.query_memory_mib, q.query_memory_mib);
        cap(&mut c.query_max_series, q.query_max_series);
        cap(&mut c.query_concurrency, q.concurrent_queries);
        c.expected_series = c.expected_series.min(c.max_series).min(4096);
        c
    }
}

pub fn share(n: u64, shard: u32, shards: u32) -> u64 {
    n / shards as u64 + u64::from((shard as u64) < n % shards as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_cloud_store_yaml_aliases_and_validation() {
        // Backwards compatible MinIO / S3 YAML with file creds.
        let s3_legacy: Store = serde_yaml_ng::from_str(
            r#"
service: minio
root: archive
bucket: metrics
endpoint: http://127.0.0.1:9000
credential_ref: /etc/zm/s3.json
"#,
        )
        .unwrap();
        assert_eq!(s3_legacy.service, Service::S3);
        assert_eq!(s3_legacy.credential_mode, CredentialMode::File);
        s3_legacy.validate().unwrap();

        // S3 ambient (IRSA / IMDSv2) requires NO credential_ref.
        let s3_ambient: Store = serde_yaml_ng::from_str(
            r#"
service: s3
root: archive
bucket: prod-metrics
region: us-west-2
endpoint: https://s3.us-west-2.amazonaws.com
credential_mode: iam
"#,
        )
        .unwrap();
        assert_eq!(s3_ambient.credential_mode, CredentialMode::Ambient);
        s3_ambient.validate().unwrap();

        // GCS ambient (Workload Identity) with omitted endpoint.
        let gcs_ambient: Store = serde_yaml_ng::from_str(
            r#"
service: gcs
root: archive
bucket: gcp-metrics
credential_mode: workload_identity
"#,
        )
        .unwrap();
        assert_eq!(gcs_ambient.service, Service::Gcs);
        assert_eq!(gcs_ambient.credential_mode, CredentialMode::Ambient);
        assert_eq!(
            gcs_ambient.resolved_endpoint(),
            "https://storage.googleapis.com"
        );
        gcs_ambient.validate().unwrap();

        // GCS file mode without credential_ref fails validation.
        let gcs_missing_cred: Store = serde_yaml_ng::from_str(
            r#"
service: gcs
root: archive
bucket: gcp-metrics
"#,
        )
        .unwrap();
        assert!(gcs_missing_cred.validate().is_err());

        // Azure Blob via alias `azure` + `managed_identity` + `account_name` only.
        let az_ambient: Store = serde_yaml_ng::from_str(
            r#"
service: azure
root: archive
bucket: metrics-container
account_name: zmstorageacct
credential_mode: managed_identity
"#,
        )
        .unwrap();
        assert_eq!(az_ambient.service, Service::Azblob);
        assert_eq!(az_ambient.credential_mode, CredentialMode::Ambient);
        assert_eq!(
            az_ambient.resolved_endpoint(),
            "https://zmstorageacct.blob.core.windows.net"
        );
        az_ambient.validate().unwrap();

        // Azure Blob without endpoint AND without account_name fails validation.
        let az_invalid: Store = serde_yaml_ng::from_str(
            r#"
service: azblob
root: archive
bucket: metrics-container
credential_mode: ambient
"#,
        )
        .unwrap();
        assert!(az_invalid.validate().is_err());

        // Alibaba OSS ambient + file validation.
        let oss_ambient: Store = serde_yaml_ng::from_str(
            r#"
service: oss
root: archive
bucket: oss-metrics
endpoint: https://oss-cn-hangzhou.aliyuncs.com
credential_mode: ambient
"#,
        )
        .unwrap();
        oss_ambient.validate().unwrap();
        let oss_no_ep: Store = serde_yaml_ng::from_str(
            r#"
service: oss
root: archive
bucket: oss-metrics
credential_mode: ambient
"#,
        )
        .unwrap();
        assert!(oss_no_ep.validate().is_err());

        // Tencent COS ambient + file validation.
        let cos_ambient: Store = serde_yaml_ng::from_str(
            r#"
service: cos
root: archive
bucket: cos-metrics-1250000000
endpoint: https://cos.ap-guangzhou.myqcloud.com
credential_mode: ambient
"#,
        )
        .unwrap();
        cos_ambient.validate().unwrap();
        let cos_missing_cred: Store = serde_yaml_ng::from_str(
            r#"
service: cos
root: archive
bucket: cos-metrics-1250000000
endpoint: https://cos.ap-guangzhou.myqcloud.com
"#,
        )
        .unwrap();
        assert!(cos_missing_cred.validate().is_err());
    }

    #[test]
    fn fingerprint_preserves_legacy_stability_and_tracks_azure_account() {
        let mut s3_a: Store = serde_yaml_ng::from_str(
            r#"
service: s3
root: archive
bucket: b
endpoint: https://s3.amazonaws.com
credential_ref: /tmp/a.json
"#,
        )
        .unwrap();
        let fp1 = s3_a.fingerprint();
        // Switching credential mode or credential path does NOT relocate the bucket.
        s3_a.credential_mode = CredentialMode::Ambient;
        s3_a.credential_ref = PathBuf::new();
        assert_eq!(fp1, s3_a.fingerprint());

        // Azure account name change DOES change the fingerprint.
        let mut az: Store = serde_yaml_ng::from_str(
            r#"
service: azblob
root: archive
bucket: c
account_name: acct1
credential_mode: ambient
"#,
        )
        .unwrap();
        let fp_az1 = az.fingerprint();
        az.account_name = "acct2".into();
        assert_ne!(fp_az1, az.fingerprint());
    }

    #[test]
    fn oidc_auth_config_validation_and_backwards_compat() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            cluster_id: "prod".into(),
            data_dir: dir.path().into(),
            ..Default::default()
        };
        let mut platform: Platform = serde_yaml_ng::from_str(
            r#"
auth:
  mode: oidc
  issuer: https://idp.example.com
  audience: zerometrics
  jwks_url: file:///etc/zm/jwks.json
  jwks_refresh_secs: 120
  tenant_claim: tenant
  roles_claim: realm_access.roles
  rbac_roles:
    team_a_ro:
      actions: [read]
      label_selectors:
        - 'namespace="team-a"'
tenants:
  - id: "1"
    name: acme
"#,
        )
        .unwrap();
        platform.validate(&cfg.cluster_id, &cfg).unwrap();

        // Invalid JWKS URL scheme rejected.
        platform.auth.jwks_url = "ftp://idp.example.com/jwks.json".into();
        assert!(platform.validate(&cfg.cluster_id, &cfg).is_err());

        // Refresh interval of 0 rejected.
        platform.auth.jwks_url = "https://idp.example.com/.well-known/jwks.json".into();
        platform.auth.jwks_refresh_secs = 0;
        assert!(platform.validate(&cfg.cluster_id, &cfg).is_err());

        // Legacy minimal JWT auth config still deserializes with all new fields defaulted.
        let legacy: Auth = serde_yaml_ng::from_str(
            r#"
mode: jwt
issuer: iss
audience: aud
key_ref: /tmp/jwt.key
"#,
        )
        .unwrap();
        assert_eq!(legacy.mode, AuthMode::Jwt);
        assert_eq!(legacy.jwks_refresh_secs, 300);
        assert_eq!(legacy.tenant_claim, "tenant");
        assert_eq!(legacy.roles_claim, "roles");
        assert_eq!(legacy.scope_claim, "scope");
        assert!(legacy.rbac_roles.is_empty());
        cfg.platform.auth = legacy;
    }

    #[test]
    fn valid_jwks_url_and_endpoint_reject_smuggled_and_malformed_urls() {
        for ok in [
            "https://idp.example.com/.well-known/jwks.json",
            "https://idp.example.com:8443/keys?v=1",
            "http://127.0.0.1:8080/jwks.json",
            "http://[::1]:8080/jwks.json",
            "file:///etc/zerometrics/jwks.json",
        ] {
            assert!(valid_jwks_url(ok), "expected valid jwks_url: {ok:?}");
        }

        for bad in [
            "",
            "ftp://idp.example.com/jwks.json",
            "javascript:alert(1)",
            "https://",
            "https:///jwks.json",
            "https://:8443/jwks.json",
            "https://idp.example.com:0/jwks.json",
            "https://idp.example.com:99999/jwks.json",
            "https://user:pass@idp.example.com/jwks.json",
            "https://idp.example.com/jwks.json#frag",
            "https://idp.example.com/jwks.json\r\nX-Injected: 1",
            "https://idp.example.com\\@evil.com/jwks.json",
            "file://relative/jwks.json",
            "file:///",
            "file:///etc/../etc/passwd",
            "file:///etc/jwks.json\0.txt",
        ] {
            assert!(!valid_jwks_url(bad), "expected rejected jwks_url: {bad:?}");
        }

        assert!(valid_http_endpoint("https://s3.us-east-1.amazonaws.com"));
        assert!(valid_http_endpoint("http://[::1]:9000"));
        for bad_ep in [
            "https:///bucket",
            "https://:9000",
            "https://user:pass@s3.example.com",
            "https://s3.example.com\r\nInject: 1",
            "https://s3.example.com?token=secret",
        ] {
            assert!(
                !valid_http_endpoint(bad_ep),
                "expected rejected endpoint: {bad_ep:?}"
            );
        }
    }
}

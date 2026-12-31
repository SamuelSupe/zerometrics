//! Signed, immutable inputs to a generation. The trust anchor is supplied
//! separately from the deployment and is never selected by the document.
mod history;
use super::{
    config::{Access, Deployment},
    ring::Route,
    snapshot,
    wire::{self, Digest, Id},
};
use crate::tenant::{Record, TenantId};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

const FORMAT: &str = "zerometrics/v6";
const DOMAIN: &[u8] = b"ZeroMetrics deployment v6\0";
const COMMIT: &[u8] = b"ZeroMetrics activation v6\0";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    coverage: Option<String>,
    isolated: BTreeSet<String>,
    rolling: bool,
    completed: bool,
    signature: String,
}
fn activation_message(
    hash: Digest,
    coverage: &Option<String>,
    isolated: &BTreeSet<String>,
    rolling: bool,
    completed: bool,
) -> Result<Vec<u8>> {
    let mut bytes = COMMIT.to_vec();
    bytes.extend_from_slice(&hash);
    serde_json::to_writer(&mut bytes, &(coverage, isolated, rolling, completed))?;
    Ok(bytes)
}

pub(super) fn keygen(secret: &Path, public: &Path) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    ensure!(
        secret != public && !public.try_exists()?,
        "choose new key paths"
    );
    let doc = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("Ed25519 key generation failed"))?;
    let pair = Ed25519KeyPair::from_pkcs8(doc.as_ref())
        .map_err(|_| anyhow::anyhow!("invalid generated key"))?;
    for (path, contents, mode) in [
        (secret, doc.as_ref(), 0o600),
        (public, pair.public_key().as_ref(), 0o644),
    ] {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .mode(mode)
            .create_new(true)
            .open(path)?;
        f.write_all(contents)?;
        f.sync_all()?;
    }
    Ok(())
}
pub(super) fn private(path: &Path) -> Result<Ed25519KeyPair> {
    Ed25519KeyPair::from_pkcs8(&fs::read(path)?)
        .map_err(|_| anyhow::anyhow!("expected Ed25519 PKCS#8 signing key"))
}

fn parse(raw: &[u8]) -> Result<Value> {
    ensure!(raw.len() <= 8 << 20, "deployment exceeds 8 MiB");
    let value: serde_yaml_ng::Value = serde_yaml_ng::from_slice(raw)?;
    let value = serde_json::to_value(value)?;
    ensure!(value["cluster"].is_object(), "expected cluster definition");
    Ok(value)
}
fn canonical(v: &mut Value) {
    if let Some(map) = v.as_object_mut() {
        map.sort_keys();
        for val in map.values_mut() {
            canonical(val)
        }
    } else if let Some(a) = v.as_array_mut() {
        for val in a {
            canonical(val)
        }
    }
}
fn digest(v: &mut Value) -> Result<Digest> {
    canonical(v);
    let mut bytes = DOMAIN.to_vec();
    serde_json::to_writer(&mut bytes, v)?;
    Ok(wire::sha256(&bytes))
}

fn unpack(mut v: Value, hash: Digest) -> Result<Deployment> {
    let doc = v.as_object_mut().context("expected deployment")?;
    ensure!(
        doc.remove("api_version") == Some(json!(FORMAT)),
        "expected api_version zerometrics/v6"
    );
    let mut cluster = doc.remove("cluster").context("no cluster")?;
    for k in doc.keys() {
        ensure!(
            matches!(
                k.as_str(),
                "auth"
                    | "object_stores"
                    | "node_resources"
                    | "tenants"
                    | "ingest"
                    | "query"
                    | "policy"
                    | "placement"
                    | "resources"
                    | "transport"
                    | "restore_from"
                    | "indexed_log"
                    | "grouped_log"
            ),
            "unknown deployment field {k}"
        );
    }
    let fields = cluster.as_object_mut().context("invalid cluster")?;
    for key in [
        "generation",
        "parent_digest",
        "issued_at",
        "valid_until",
        "replication_factor",
        "write_mode",
        "quota_strategy",
        "burst_percent",
        "instance_hosts",
        "jwt_keys",
        "revoked_subjects",
    ] {
        if let Some(val) = fields.remove(key) {
            ensure!(doc.insert(key.into(), val).is_none(), "duplicate {key}");
        }
    }
    doc.insert(
        "cluster_id".into(),
        fields.remove("id").context("missing cluster.id")?,
    );
    doc.insert(
        "storage".into(),
        fields
            .remove("storage_nodes")
            .context("missing cluster.storage_nodes")?,
    );
    let mut route = fields
        .remove("routing")
        .context("missing cluster.routing")?;
    let route = route.as_object_mut().context("invalid routing")?;
    ensure!(
        route.remove("algorithm") == Some(json!("rendezvous")),
        "expected rendezvous"
    );
    let slots = route.remove("virtual_slots").unwrap_or(json!(16384));
    doc.insert(
        "shard_count".into(),
        route.remove("ranges").unwrap_or_else(|| slots.clone()),
    );
    doc.insert("virtual_slots".into(), slots);
    doc.insert("routing_version".into(), json!(super::config::VERSION));
    for key in ["previous", "previous_ranges"] {
        if let Some(value) = route.remove(key) {
            doc.insert(key.into(), value);
        }
    }
    ensure!(
        fields.is_empty() && route.is_empty(),
        "unknown cluster or routing setting"
    );
    let mut access = BTreeMap::new();
    for row in doc
        .get_mut("tenants")
        .and_then(Value::as_array_mut)
        .context("missing tenants")?
    {
        let tenant = row.as_object_mut().context("expected tenant")?;
        if let Some(n) = tenant.get("id").and_then(Value::as_u64) {
            tenant.insert("id".into(), json!(n.to_string()));
        }
        let id: TenantId =
            serde_json::from_value(tenant.get("id").context("missing tenant id")?.clone())?;
        let mut settings = json!({});
        for key in [
            "auth_epoch",
            "policy_version",
            "quota_version",
            "revoked_subjects",
            "delete_after",
            "purge",
            "tier_since",
            "binding_history",
        ] {
            if let Some(v) = tenant.remove(key) {
                settings[key] = v;
            }
        }
        if let Some(mut auth) = tenant.remove("authentication") {
            let a = auth
                .as_object_mut()
                .context("invalid tenant authentication")?;
            ensure!(
                a.remove("type") == Some(json!("jwt")),
                "expected tenant JWT"
            );
            settings["public_key"] = a.remove("public_key").context("missing JWT public key")?;
            ensure!(a.is_empty(), "unknown tenant authentication setting");
        }
        let a: Access = serde_json::from_value(settings)?;
        ensure!(
            a.auth_epoch > 0 && a.policy_version > 0 && a.quota_version > 0,
            "invalid tenant generation"
        );
        ensure!(
            !a.purge || a.delete_after.is_some(),
            "purge requires a deletion deadline"
        );
        if let Some(enabled) = tenant.remove("enabled") {
            ensure!(tenant.get("state").is_none(), "use enabled or state");
            tenant.insert(
                "state".into(),
                json!(if enabled.as_bool().context("expected boolean enabled")? {
                    "active"
                } else {
                    "frozen"
                }),
            );
        }
        if a.delete_after.is_some() {
            tenant.insert("state".into(), json!("frozen"));
        }
        ensure!(access.insert(id, a).is_none(), "duplicate tenant");
    }
    let mut deployment: Deployment = serde_json::from_value(v)?;
    deployment.digest = hash;
    deployment.access = access;
    for subject in &deployment.revoked_subjects {
        deployment
            .blocked
            .insert((None, wire::sha256(subject.as_bytes())));
    }
    for (&id, a) in &deployment.access {
        for actor in &a.revoked_subjects {
            deployment
                .blocked
                .insert((Some(id), wire::sha256(actor.as_bytes())));
        }
    }
    deployment.storage.sort_by(|a, b| a.id.cmp(&b.id));
    deployment.transport.clients.sort();
    deployment
        .policy
        .wal
        .get_or_insert(deployment.write_mode.wal());
    deployment.validate()?;
    ensure!(
        deployment.generation > 1
            || deployment.restore_from.is_some()
            || deployment.access.values().all(|a| !a.purge
                && a.delete_after.is_none()
                && a.tier_since.is_empty()
                && a.binding_history.is_empty()),
        "start a fresh cluster without tenant history"
    );
    Ok(deployment)
}

#[derive(Clone)]
pub(super) struct Signed {
    pub data: Arc<[u8]>,
    pub cfg: Arc<Deployment>,
    pub active: bool,
    pub isolated: BTreeSet<String>,
    pub rolling: bool,
    pub completed: bool,
}
impl Signed {
    pub fn verify(data: impl Into<Arc<[u8]>>, key: &[u8]) -> Result<Self> {
        let data = data.into();
        let mut value = parse(&data)?;
        let approval = value
            .as_object_mut()
            .context("invalid deployment")?
            .remove("activation")
            .map(serde_json::from_value::<Approval>)
            .transpose()?;
        let cluster = value["cluster"]
            .as_object_mut()
            .context("cluster missing")?;
        let named = cluster
            .remove("configuration_digest")
            .context("missing configuration_digest")?;
        let sig = cluster.remove("signature").context("unsigned deployment")?;
        let hash = digest(&mut value)?;
        ensure!(
            named == snapshot::name(&hash),
            "configuration digest mismatch"
        );
        UnparsedPublicKey::new(&ED25519, key)
            .verify(
                &hash,
                &STANDARD.decode(sig.as_str().context("invalid signature")?)?,
            )
            .map_err(|_| anyhow::anyhow!("configuration signature rejected"))?;
        let mut cfg = unpack(value, hash)?;
        let active = cfg.generation == 1 || approval.is_some();
        let mut isolated = BTreeSet::new();
        let mut rolling = false;
        let mut completed = cfg.generation == 1;
        if let Some(approval) = approval {
            ensure!(cfg.generation > 1, "unexpected genesis endorsement");
            UnparsedPublicKey::new(&ED25519, key)
                .verify(
                    &activation_message(
                        hash,
                        &approval.coverage,
                        &approval.isolated,
                        approval.rolling,
                        approval.completed,
                    )?,
                    &STANDARD.decode(approval.signature)?,
                )
                .map_err(|_| anyhow::anyhow!("activation signature rejected"))?;
            cfg.coverage_digest = approval.coverage;
            isolated = approval.isolated;
            rolling = approval.rolling;
            completed = approval.completed;
        }
        Ok(Self {
            data,
            cfg: Arc::new(cfg),
            active,
            isolated,
            rolling,
            completed,
        })
    }
    /// A signed candidate can be staged but cannot serve traffic. The
    /// publisher signs this second domain after votes and coverage checks.
    pub fn endorse(
        &self,
        key: &Ed25519KeyPair,
        coverage: Option<String>,
        isolated: BTreeSet<String>,
        rolling: bool,
        completed: bool,
    ) -> Result<Self> {
        ensure!(!self.active, "deployment is already active");
        let signature = STANDARD.encode(
            key.sign(&activation_message(
                self.cfg.digest,
                &coverage,
                &isolated,
                rolling,
                completed,
            )?)
            .as_ref(),
        );
        let mut value = parse(&self.data)?;
        value["activation"] = json!(Approval {
            coverage,
            isolated,
            rolling,
            completed,
            signature
        });
        Self::verify(
            serde_yaml_ng::to_string(&value)?.into_bytes(),
            key.public_key().as_ref(),
        )
    }
    pub fn load(path: &Path, key: &[u8]) -> Result<Self> {
        Self::verify(
            fs::read(path).with_context(|| format!("reading {}", path.display()))?,
            key,
        )
    }
    pub fn for_node(&self, id: &str) -> Result<Arc<Deployment>> {
        let mut cfg = (*self.cfg).clone();
        if let Ok(node) = cfg.named(id) {
            let override_stores = node.object_stores.clone();
            cfg.platform.object_stores.extend(override_stores);
        }
        cfg.platform.validate(&cfg.cluster_id, &cfg.engine())?;
        Ok(Arc::new(cfg))
    }
    /// Only route changes may overlap. Authentication, limits, storage
    /// bindings and the identity of every surviving listener stay fixed.
    pub fn can_roll(&self, next: &Self) -> Result<bool> {
        let normalized = |doc: &Self| -> Result<Value> {
            let mut v = parse(&doc.data)?;
            let doc = v.as_object_mut().context("invalid deployment")?;
            doc.remove("activation");
            // Signing materializes empty history maps even on the first
            // renewal. Compare parsed tenants and grants below.
            doc.remove("tenants");
            let c = v["cluster"].as_object_mut().context("invalid cluster")?;
            for key in [
                "routing",
                "storage_nodes",
                "configuration_digest",
                "signature",
                "generation",
                "parent_digest",
                "issued_at",
                "valid_until",
            ] {
                c.remove(key);
            }
            Ok(v)
        };
        if normalized(self)? != normalized(next)?
            || self.cfg.access != next.cfg.access
            || self.cfg.records()? != next.cfg.records()?
        {
            return Ok(false);
        }
        for node in &self.cfg.storage {
            if let Ok(new) = next.cfg.named(&node.id) {
                let mut comparable = node.clone();
                comparable.weight = new.weight;
                comparable.standby = new.standby;
                if &comparable != new {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    pub fn successor(&self, next: &Self) -> Result<()> {
        let a = &self.cfg;
        let b = &next.cfg;
        ensure!(
            a.layout() == b.layout() && a.cluster_id == b.cluster_id,
            "immutable deployment layout changed"
        );
        ensure!(
            b.generation == a.generation + 1 && b.parent_digest == snapshot::name(&a.digest),
            "generation rollback, gap or fork"
        );
        ensure!(b.issued_at >= a.issued_at, "issuance time regressed");
        ensure!(
            b.restore_from.is_none() || b.restore_from == a.restore_from,
            "cannot select a different recovery source"
        );
        if a.restore_from.is_some() {
            ensure!(
                b.previous.is_empty(),
                "finish disaster recovery before moving slots"
            );
        }
        for old in &a.storage {
            if let Ok(n) = b.named(&old.id) {
                ensure!(
                    n.volume()? == old.volume()?
                        && n.zone == old.zone
                        && n.data_dir == old.data_dir,
                    "storage identity changed"
                );
            }
        }
        let old = a.route()?;
        let new = b.route()?;
        let moves = old.pending.is_some() != new.pending.is_some();
        ensure!(
            !(moves || next.rolling) || self.can_roll(next)?,
            "publish a routing change separately from policy, identity or resource changes"
        );
        ensure!(
            !moves || !next.active || next.rolling,
            "route change needs rolling activation"
        );
        let same = |x: &super::ring::Ring, y: &super::ring::Ring| {
            x.ranges == y.ranges && x.active == y.active
        };
        if let Some(t) = &old.pending
            && new.pending.is_none()
        {
            ensure!(
                same(&t.next, &new.ring),
                "finish the current transition first"
            );
            ensure!(
                !next.active
                    || b.coverage_digest
                        .as_ref()
                        .is_some_and(|v| v.len() == 64 && v.bytes().all(|c| c.is_ascii_hexdigit())),
                "verified transition coverage is required"
            );
        } else {
            ensure!(
                same(&old.ring, &new.ring),
                "membership changes require dual routing from the current ring"
            );
            if let Some(t) = &old.pending {
                ensure!(
                    new.pending.as_ref().is_some_and(|u| same(&t.next, &u.next)),
                    "cannot change an in-progress transition"
                );
            }
            ensure!(
                b.coverage_digest.is_none(),
                "unexpected cutover endorsement"
            );
        }
        history::check_bindings(self, next)?;
        let before = a.records()?;
        let after = b.records()?;
        for (id, r) in &after {
            if !before.contains_key(id) {
                ensure!(
                    r.auth_epoch == 1
                        && r.policy_version == 1
                        && r.quota_version == 1
                        && r.delete_after.is_none(),
                    "new tenant must start at epoch and versions 1"
                );
            }
        }
        for (id, prev) in &before {
            let following = after
                .get(id)
                .context("retain disabled tenant IDs as tombstones")?;
            let access = &b.access[id];
            let existing = &a.access[id];
            ensure!(
                prev.tenant.ha == following.tenant.ha,
                "HA projection is part of the tenant's on-disk routing identity"
            );
            if prev == following && existing == access {
                continue;
            }
            ensure!(
                access.auth_epoch == existing.auth_epoch + 1,
                "tenant {id} requires the next auth_epoch"
            );
            ensure!(
                access.policy_version >= existing.policy_version
                    && access.quota_version >= existing.quota_version,
                "tenant policy regressed"
            );
            if following.tenant.policy != prev.tenant.policy
                || following.tenant.storage_binding != prev.tenant.storage_binding
                || following.binding_version != prev.binding_version
            {
                ensure!(
                    access.policy_version == existing.policy_version + 1,
                    "bump policy_version with policy changes"
                );
            }
            if following.tenant.quotas != prev.tenant.quotas {
                ensure!(
                    access.quota_version == existing.quota_version + 1,
                    "bump quota_version with quota changes"
                );
            }
            ensure!(!existing.purge, "purged tenant ID is reserved");
            if access.purge {
                ensure!(
                    existing
                        .delete_after
                        .is_some_and(|at| at <= b.issued_at * 1000)
                        && access.delete_after == existing.delete_after
                        && !prev.tenant.retention_hold,
                    "deletion grace or hold active"
                );
            } else if let Some(at) = access.delete_after {
                ensure!(
                    existing.delete_after == Some(at)
                        || at
                            >= (b.issued_at * 1000).saturating_add(
                                b.platform.node_resources.deletion_grace.as_millis() as i64
                            ),
                    "deletion grace too short"
                );
            }
            if existing.delete_after.is_none() && access.delete_after.is_none() {
                let mut candidate = following.clone();
                candidate.tenant.state = prev.tenant.state;
                let revised = history::revise(prev, candidate, b.issued_at * 1000)?;
                ensure!(
                    following.tier_since == revised.tier_since
                        && following.bindings == revised.bindings,
                    "changed historical policy or binding"
                );
            } else {
                ensure!(
                    prev.tenant.policy == following.tenant.policy
                        && prev.tenant.quotas == following.tenant.quotas
                        && prev.tier_since == following.tier_since
                        && prev.bindings == following.bindings
                        && prev.tenant.storage_binding == following.tenant.storage_binding
                        && prev.binding_version == following.binding_version,
                    "do not change policy during deletion"
                );
            }
        }
        Ok(())
    }
}

pub(super) fn sign(path: &Path, previous: Option<&Path>, key: &Ed25519KeyPair) -> Result<Signed> {
    let parent = previous
        .map(|p| Signed::load(p, key.public_key().as_ref()))
        .transpose()?;
    let mut raw = parse(&fs::read(path)?)?;
    ensure!(
        raw.is_object() && raw["cluster"].is_object() && raw["cluster"]["routing"].is_object(),
        "invalid cluster deployment or routing section"
    );
    raw["api_version"] = json!(FORMAT);
    raw.as_object_mut()
        .context("invalid deployment")?
        .remove("activation");
    if let Some(p) = &parent {
        ensure!(p.completed, "unpublished parent configuration");
    }
    let mut keys = BTreeMap::new();
    if raw["auth"]["mode"].as_str().unwrap_or("jwt") == "jwt" {
        let mut paths = vec![
            raw["auth"]["key_ref"]
                .as_str()
                .context("auth.key_ref requires an Ed25519 public key")?,
        ];
        for t in raw["tenants"].as_array().context("missing tenants")? {
            if let Some(key) = t["authentication"]["public_key"].as_str() {
                paths.push(key);
            }
        }
        for key in paths {
            if !keys.contains_key(key) {
                let bytes = fs::read(key).with_context(|| format!("JWT verification key {key}"))?;
                ensure!(
                    bytes.len() == 32,
                    "expected a raw 32 byte Ed25519 public key"
                );
                keys.insert(key.to_string(), STANDARD.encode(bytes));
            }
        }
    }
    let ids = raw["transport"]["clients"]
        .as_array()
        .context("missing client list")?
        .iter()
        .filter_map(|n| n.as_str())
        .filter(|s| s.starts_with("insert-") || s.starts_with("select-"))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let cluster = &mut raw["cluster"];
    if cluster.get("instance_hosts").is_none() {
        let host = super::publication::host_id()?;
        cluster["instance_hosts"] =
            json!(ids.iter().map(|n| (n, &host)).collect::<BTreeMap<_, _>>());
    }
    if let Some(p) = &parent
        && cluster["routing"].get("previous").is_some()
    {
        cluster["routing"]["previous_ranges"] = json!(p.cfg.route()?.ring.ranges.len());
    }
    cluster["jwt_keys"] = json!(keys);
    let generation = parent.as_ref().map_or(1, |p| p.cfg.generation + 1);
    let now = super::wall_ms() / 1000;
    cluster["generation"] = json!(generation);
    cluster["parent_digest"] = json!(
        parent
            .as_ref()
            .map(|p| snapshot::name(&p.cfg.digest))
            .unwrap_or_default()
    );
    cluster["issued_at"] = json!(now);
    let cluster_obj = cluster.as_object_mut().context("invalid cluster")?;
    let ttl = cluster_obj
        .remove("lease_seconds")
        .map_or(Ok(86400), |x| x.as_i64().context("invalid lease"))?;
    ensure!((1..=604800).contains(&ttl), "invalid lease_seconds");
    cluster_obj.insert("valid_until".into(), json!(now + ttl));
    for name in ["configuration_digest", "signature", "coverage_digest"] {
        cluster_obj.remove(name);
    }

    for n in cluster["storage_nodes"]
        .as_array_mut()
        .context("missing storage nodes")?
    {
        let id = n["id"].as_str().context("missing storage id")?;
        let old = parent
            .as_ref()
            .and_then(|s| s.cfg.named(id).ok())
            .map(|n| n.volume_id.clone());
        if n.get("volume_id").is_none() {
            n["volume_id"] = json!(
                old.unwrap_or_else(|| format!("{:032x}", u128::from_le_bytes(Id::new().bytes())))
            );
        }
    }
    if let Some(p) = &parent {
        history::preserve(&mut raw, p)?;
    }
    let hash = digest(&mut raw)?;
    raw["cluster"]["configuration_digest"] = json!(snapshot::name(&hash));
    raw["cluster"]["signature"] = json!(STANDARD.encode(key.sign(&hash).as_ref()));
    let next = Signed::verify(
        serde_yaml_ng::to_string(&raw)?.into_bytes(),
        key.public_key().as_ref(),
    )?;
    if let Some(old) = parent {
        old.successor(&next)?;
    } else {
        ensure!(next.cfg.generation == 1, "initial generation required");
    }
    Ok(next)
}

pub(super) fn public_path(path: &Path, custom: Option<&Path>) -> PathBuf {
    custom.map_or_else(|| path.with_extension("pub"), Path::to_owned)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Catalog {
    pub version: u64,
    pub records: BTreeMap<TenantId, Record>,
    pub route: Route,
    pub volumes: BTreeMap<u64, Id>,
}
impl Catalog {
    pub fn local(cfg: &Deployment) -> Result<Self> {
        Ok(Self {
            version: cfg.generation,
            records: cfg.records()?,
            route: cfg.route()?,
            volumes: cfg
                .storage
                .iter()
                .map(|n| Ok((n.number(), n.volume()?)))
                .collect::<Result<_>>()?,
        })
    }
    pub fn available(&self, id: TenantId) -> Option<&Record> {
        self.records.get(&id)
    }
    pub fn epoch(&self, id: TenantId) -> u64 {
        self.records.get(&id).map_or(0, |t| t.policy_version)
    }
}

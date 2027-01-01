//! Signed, immutable inputs to a generation. The trust anchor is supplied separately.
use super::{
    config::{Access, Deployment, VERSION, hex_len, is_gateway},
    ring::{Ring, Route},
    snapshot,
    wire::{self, Digest, Id},
};
use crate::tenant::{Record, TenantId};
use anyhow::{Context, Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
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
const TOP_KEYS: &[&str] = &[
    "auth",
    "object_stores",
    "node_resources",
    "tenants",
    "ingest",
    "query",
    "policy",
    "placement",
    "resources",
    "transport",
    "restore_from",
    "indexed_log",
    "grouped_log",
];
const CLUSTER_KEYS: &[&str] = &[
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
];
const ACCESS_KEYS: &[&str] = &[
    "auth_epoch",
    "policy_version",
    "quota_version",
    "revoked_subjects",
    "delete_after",
    "purge",
    "tier_since",
    "binding_history",
];
const ROLL_SKIP: &[&str] = &[
    "routing",
    "storage_nodes",
    "configuration_digest",
    "signature",
    "generation",
    "parent_digest",
    "issued_at",
    "valid_until",
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    coverage: Option<String>,
    isolated: BTreeSet<String>,
    rolling: bool,
    completed: bool,
    signature: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRouting {
    algorithm: String,
    virtual_slots: Option<u32>,
    ranges: Option<u32>,
    #[serde(default)]
    previous: BTreeMap<String, u32>,
    previous_ranges: Option<u32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTenantAuth {
    #[serde(rename = "type")]
    kind: String,
    public_key: PathBuf,
}

fn activation_msg(hash: Digest, a: &Approval) -> Result<Vec<u8>> {
    let mut b = [COMMIT, &hash].concat();
    serde_json::to_writer(&mut b, &(&a.coverage, &a.isolated, a.rolling, a.completed))?;
    Ok(b)
}

pub(super) fn keygen(secret: &Path, public: &Path) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let ok = secret != public && !public.try_exists()?;
    ensure!(ok, "choose new key paths");
    let rng = ring::rand::SystemRandom::new();
    let doc = Ed25519KeyPair::generate_pkcs8(&rng).map_err(|_| anyhow!("keygen failed"))?;
    let pair = Ed25519KeyPair::from_pkcs8(doc.as_ref()).map_err(|_| anyhow!("invalid key"))?;
    let items = [
        (secret, doc.as_ref(), 0o600),
        (public, pair.public_key().as_ref(), 0o644),
    ];
    for (p, data, mode) in items {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .mode(mode)
            .create_new(true)
            .open(p)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    Ok(())
}

pub(super) fn private(path: &Path) -> Result<Ed25519KeyPair> {
    let raw = fs::read(path)?;
    Ed25519KeyPair::from_pkcs8(&raw).map_err(|_| anyhow!("bad Ed25519 PKCS#8 key"))
}

fn parse(raw: &[u8]) -> Result<Value> {
    ensure!(raw.len() <= 8 << 20, "deployment exceeds 8 MiB");
    let v = serde_json::to_value(serde_yaml_ng::from_slice::<serde_yaml_ng::Value>(raw)?)?;
    ensure!(v["cluster"].is_object(), "expected cluster");
    Ok(v)
}

fn canonical(v: &mut Value) {
    match v {
        Value::Object(m) => {
            m.sort_keys();
            m.values_mut().for_each(canonical);
        }
        Value::Array(a) => a.iter_mut().for_each(canonical),
        _ => {}
    }
}

fn digest(v: &mut Value) -> Result<Digest> {
    canonical(v);
    let mut b = DOMAIN.to_vec();
    serde_json::to_writer(&mut b, v)?;
    Ok(wire::sha256(&b))
}

fn tenant_id(row: &Value) -> Result<TenantId> {
    let raw = row.get("id").context("missing tenant id")?;
    let v = raw
        .as_u64()
        .map_or_else(|| raw.clone(), |n| json!(n.to_string()));
    Ok(serde_json::from_value(v)?)
}

fn move_keys(
    src: &mut Map<String, Value>,
    dst: &mut Map<String, Value>,
    keys: &[&str],
) -> Result<()> {
    for &k in keys {
        if let Some(val) = src.remove(k) {
            ensure!(dst.insert(k.into(), val).is_none(), "dup {k}");
        }
    }
    Ok(())
}

fn parse_tenant(row: &mut Value) -> Result<(TenantId, Access)> {
    let id = tenant_id(row)?;
    let t = row.as_object_mut().context("expected tenant")?;
    if let Some(n) = t.get("id").and_then(Value::as_u64) {
        t.insert("id".into(), json!(n.to_string()));
    }
    let mut cfg = Map::new();
    move_keys(t, &mut cfg, ACCESS_KEYS)?;
    let mut a: Access = serde_json::from_value(Value::Object(cfg))?;
    if let Some(auth) = t.remove("authentication") {
        let ta: RawTenantAuth = serde_json::from_value(auth)?;
        ensure!(ta.kind == "jwt", "expected tenant JWT");
        a.public_key = Some(ta.public_key);
    }
    let gen_ok = a.auth_epoch > 0 && a.policy_version > 0 && a.quota_version > 0;
    ensure!(
        gen_ok && (!a.purge || a.delete_after.is_some()),
        "bad tenant"
    );
    if let Some(en) = t.remove("enabled") {
        ensure!(t.get("state").is_none(), "use enabled or state");
        let st = if en.as_bool().context("boolean enabled")? {
            "active"
        } else {
            "frozen"
        };
        t.insert("state".into(), json!(st));
    }
    if a.delete_after.is_some() {
        t.insert("state".into(), json!("frozen"));
    }
    Ok((id, a))
}

fn unpack(mut v: Value, hash: Digest) -> Result<Deployment> {
    let doc = v.as_object_mut().context("expected deployment")?;
    let ver_ok = doc.remove("api_version") == Some(json!(FORMAT));
    ensure!(ver_ok, "bad api_version");
    let mut cluster = doc.remove("cluster").context("no cluster")?;
    for k in doc.keys() {
        ensure!(TOP_KEYS.contains(&k.as_str()), "unknown {k}");
    }
    let fields = cluster.as_object_mut().context("invalid cluster")?;
    move_keys(fields, doc, CLUSTER_KEYS)?;
    let cid = fields.remove("id").context("no cluster.id")?;
    let st = fields.remove("storage_nodes").context("no storage_nodes")?;
    doc.insert("cluster_id".into(), cid);
    doc.insert("storage".into(), st);
    let route: RawRouting =
        serde_json::from_value(fields.remove("routing").context("no routing")?)?;
    let r_ok = route.algorithm == "rendezvous" && fields.is_empty();
    ensure!(r_ok, "bad cluster/routing");
    let mut access = BTreeMap::new();
    let rows = doc
        .get_mut("tenants")
        .and_then(Value::as_array_mut)
        .context("no tenants")?;
    for row in rows {
        let (id, a) = parse_tenant(row)?;
        ensure!(access.insert(id, a).is_none(), "duplicate tenant");
    }
    let mut d: Deployment = serde_json::from_value(v)?;
    let slots = route.virtual_slots.unwrap_or(16384);
    d.routing_version = VERSION;
    d.shard_count = slots;
    d.initial_shards = route.ranges.unwrap_or(slots);
    d.previous = route.previous;
    d.previous_ranges = route.previous_ranges;
    (d.digest, d.access) = (hash, access);
    for s in &d.revoked_subjects {
        d.blocked.insert((None, wire::sha256(s.as_bytes())));
    }
    for (&id, a) in &d.access {
        for actor in &a.revoked_subjects {
            d.blocked.insert((Some(id), wire::sha256(actor.as_bytes())));
        }
    }
    d.storage.sort_by(|a, b| a.id.cmp(&b.id));
    d.transport.clients.sort();
    d.policy.wal.get_or_insert(d.write_mode.wal());
    d.validate()?;
    let fresh = d.generation > 1
        || d.restore_from.is_some()
        || d.access.values().all(|a| {
            !a.purge
                && a.delete_after.is_none()
                && a.tier_since.is_empty()
                && a.binding_history.is_empty()
        });
    ensure!(fresh, "fresh cluster has history");
    Ok(d)
}

fn revise_record(old: &Record, mut new: Record, at: i64) -> Result<Record> {
    new.tenant.state = old.tenant.state;
    let boundary = old.tier_boundary(&new, at)?;
    old.revise(new, boundary)
}

fn preserve_history(raw: &mut Value, parent: &Signed) -> Result<()> {
    let (prev, draft) = (parent.cfg.records()?, unpack(raw.clone(), [0; 32])?);
    let next = draft.records()?;
    for row in raw["tenants"].as_array_mut().context("bad tenants")? {
        let id = tenant_id(row)?;
        let Some(old) = prev.get(&id) else { continue };
        let cur = &next[&id];
        let hist = if old.delete_after.is_none() && cur.delete_after.is_none() {
            revise_record(old, cur.clone(), draft.issued_at * 1000)?
        } else {
            old.clone()
        };
        let mut bindings = BTreeMap::new();
        for (name, stored) in &hist.bindings {
            let same =
                |v| cur.tenant.storage_binding.as_ref() == Some(name) && cur.binding_version == v;
            let vs: Vec<_> = stored.keys().copied().filter(|&v| !same(v)).collect();
            if !vs.is_empty() {
                bindings.insert(name, vs);
            }
        }
        (row["binding_history"], row["tier_since"]) = (json!(bindings), json!(hist.tier_since));
    }
    Ok(())
}

fn check_bindings(parent: &Signed, next: &Signed) -> Result<()> {
    for n in &parent.cfg.storage {
        let Ok(new) = next.cfg.named(&n.id) else {
            continue;
        };
        if n.object_stores.is_empty() && new.object_stores.is_empty() {
            continue;
        }
        let (before, after) = (
            parent.for_node(&n.id)?.records()?,
            next.for_node(&n.id)?.records()?,
        );
        for (id, r) in before {
            let cur = after.get(&id).context("missing tenant")?;
            for (name, vs) in &r.bindings {
                for (v, d) in vs {
                    let got = cur.bindings.get(name).and_then(|m| m.get(v));
                    ensure!(got == Some(d), "cannot relocate binding");
                }
            }
        }
    }
    Ok(())
}

fn verify_ed25519(key: &[u8], msg: &[u8], b64: &str, err: &str) -> Result<()> {
    let raw = STANDARD.decode(b64)?;
    UnparsedPublicKey::new(&ED25519, key)
        .verify(msg, &raw)
        .map_err(|_| anyhow!("{err}"))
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
        let mut v = parse(&data)?;
        let act = v.as_object_mut().context("bad doc")?.remove("activation");
        let approval = act.map(serde_json::from_value::<Approval>).transpose()?;
        let c = v["cluster"].as_object_mut().context("no cluster")?;
        let named = c.remove("configuration_digest").context("no digest")?;
        let sig = c.remove("signature").context("unsigned")?;
        let hash = digest(&mut v)?;
        ensure!(named == snapshot::name(&hash), "digest mismatch");
        verify_ed25519(key, &hash, sig.as_str().context("bad sig")?, "sig rejected")?;
        let mut cfg = unpack(v, hash)?;
        let active = cfg.generation == 1 || approval.is_some();
        let (mut isolated, mut rolling) = (BTreeSet::new(), false);
        let mut completed = cfg.generation == 1;
        if let Some(a) = approval {
            ensure!(cfg.generation > 1, "genesis endorsement");
            let msg = activation_msg(hash, &a)?;
            verify_ed25519(key, &msg, &a.signature, "activation sig")?;
            cfg.coverage_digest = a.coverage;
            (isolated, rolling, completed) = (a.isolated, a.rolling, a.completed);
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

    pub fn endorse(
        &self,
        key: &Ed25519KeyPair,
        coverage: Option<String>,
        isolated: BTreeSet<String>,
        rolling: bool,
        completed: bool,
    ) -> Result<Self> {
        ensure!(!self.active, "already active");
        let mut a = Approval {
            coverage,
            isolated,
            rolling,
            completed,
            signature: String::new(),
        };
        let msg = activation_msg(self.cfg.digest, &a)?;
        a.signature = STANDARD.encode(key.sign(&msg).as_ref());
        let mut v = parse(&self.data)?;
        v["activation"] = json!(a);
        let raw = serde_yaml_ng::to_string(&v)?.into_bytes();
        Self::verify(raw, key.public_key().as_ref())
    }

    pub fn load(path: &Path, key: &[u8]) -> Result<Self> {
        let raw = fs::read(path).with_context(|| format!("read {}", path.display()))?;
        Self::verify(raw, key)
    }

    pub fn for_node(&self, id: &str) -> Result<Arc<Deployment>> {
        let mut cfg = (*self.cfg).clone();
        if let Ok(n) = cfg.named(id) {
            let ov = n.object_stores.clone();
            cfg.platform.object_stores.extend(ov);
        }
        cfg.platform.validate(&cfg.cluster_id, &cfg.engine())?;
        Ok(Arc::new(cfg))
    }

    pub fn can_roll(&self, next: &Self) -> Result<bool> {
        let norm = |doc: &Self| -> Result<Value> {
            let mut v = parse(&doc.data)?;
            let o = v.as_object_mut().context("bad doc")?;
            o.remove("activation");
            o.remove("tenants");
            let c = v["cluster"].as_object_mut().context("bad cluster")?;
            for k in ROLL_SKIP {
                c.remove(*k);
            }
            Ok(v)
        };
        let ok = norm(self)? == norm(next)?
            && self.cfg.access == next.cfg.access
            && self.cfg.records()? == next.cfg.records()?;
        Ok(ok
            && self.cfg.storage.iter().all(|n| {
                next.cfg.named(&n.id).ok().is_none_or(|new| {
                    let mut cmp = n.clone();
                    (cmp.weight, cmp.standby) = (new.weight, new.standby);
                    &cmp == new
                })
            }))
    }

    pub fn successor(&self, next: &Self) -> Result<()> {
        let (a, b) = (&self.cfg, &next.cfg);
        let (old, new) = (a.route()?, b.route()?);
        let moves = old.pending.is_some() != new.pending.is_some();
        let meta_ok = a.layout() == b.layout()
            && a.cluster_id == b.cluster_id
            && b.generation == a.generation + 1
            && b.parent_digest == snapshot::name(&a.digest)
            && b.issued_at >= a.issued_at
            && (b.restore_from.is_none() || b.restore_from == a.restore_from)
            && (a.restore_from.is_none() || b.previous.is_empty());
        ensure!(meta_ok, "invalid successor metadata");
        let roll_ok = !(moves || next.rolling) || self.can_roll(next)?;
        ensure!(
            roll_ok && (!moves || !next.active || next.rolling),
            "bad roll"
        );
        for n in &a.storage {
            if let Ok(m) = b.named(&n.id) {
                let ok = m.volume()? == n.volume()? && m.zone == n.zone && m.data_dir == n.data_dir;
                ensure!(ok, "storage identity changed");
            }
        }
        let same = |x: &Ring, y: &Ring| x.ranges == y.ranges && x.active == y.active;
        if let Some(t) = &old.pending
            && new.pending.is_none()
        {
            ensure!(same(&t.next, &new.ring), "finish transition");
            let cov = !next.active || b.coverage_digest.as_deref().is_some_and(|v| hex_len(v, 64));
            ensure!(cov, "coverage required");
        } else {
            ensure!(same(&old.ring, &new.ring), "needs dual route");
            if let Some(t) = &old.pending {
                let keep = new.pending.as_ref().is_some_and(|u| same(&t.next, &u.next));
                ensure!(keep, "transition changed");
            }
            ensure!(b.coverage_digest.is_none(), "unexpected cutover");
        }
        check_bindings(self, next)?;
        let (before, after) = (a.records()?, b.records()?);
        let issued_ms = b.issued_at * 1000;
        let grace_ms = b.platform.node_resources.deletion_grace.as_millis() as i64;
        for (id, r) in &after {
            if !before.contains_key(id) {
                let v1 = r.auth_epoch == 1
                    && r.policy_version == 1
                    && r.quota_version == 1
                    && r.delete_after.is_none();
                ensure!(v1, "new tenant must be v1");
            }
        }
        for (id, prev) in &before {
            let fol = after.get(id).context("retain tombstones")?;
            check_tenant_step(
                *id,
                prev,
                fol,
                &a.access[id],
                &b.access[id],
                issued_ms,
                grace_ms,
            )?;
        }
        Ok(())
    }
}

fn check_tenant_step(
    id: TenantId,
    prev: &Record,
    fol: &Record,
    ex: &Access,
    ac: &Access,
    issued_ms: i64,
    grace_ms: i64,
) -> Result<()> {
    ensure!(prev.tenant.ha == fol.tenant.ha, "HA changed");
    if prev == fol && ex == ac {
        return Ok(());
    }
    ensure!(ac.auth_epoch == ex.auth_epoch + 1, "bad auth_epoch {id}");
    let mono = ac.policy_version >= ex.policy_version && ac.quota_version >= ex.quota_version;
    ensure!(mono, "policy regressed");
    let pol = fol.tenant.policy != prev.tenant.policy
        || fol.tenant.storage_binding != prev.tenant.storage_binding
        || fol.binding_version != prev.binding_version;
    let p_ok = !pol || ac.policy_version == ex.policy_version + 1;
    let q_ok = fol.tenant.quotas == prev.tenant.quotas || ac.quota_version == ex.quota_version + 1;
    ensure!(p_ok && q_ok && !ex.purge, "bad version bump");
    if ac.purge {
        let ok = ex.delete_after.is_some_and(|at| at <= issued_ms)
            && ac.delete_after == ex.delete_after
            && !prev.tenant.retention_hold;
        ensure!(ok, "grace or hold active");
    } else if let Some(at) = ac.delete_after {
        let ok = ex.delete_after == Some(at) || at >= issued_ms.saturating_add(grace_ms);
        ensure!(ok, "grace too short");
    }
    if ex.delete_after.is_none() && ac.delete_after.is_none() {
        let rev = revise_record(prev, fol.clone(), issued_ms)?;
        let ok = fol.tier_since == rev.tier_since && fol.bindings == rev.bindings;
        ensure!(ok, "history changed");
    } else {
        let same = prev.tenant.policy == fol.tenant.policy
            && prev.tenant.quotas == fol.tenant.quotas
            && prev.tier_since == fol.tier_since
            && prev.bindings == fol.bindings
            && prev.tenant.storage_binding == fol.tenant.storage_binding
            && prev.binding_version == fol.binding_version;
        ensure!(same, "policy changed in delete");
    }
    Ok(())
}

pub(super) fn sign(path: &Path, previous: Option<&Path>, key: &Ed25519KeyPair) -> Result<Signed> {
    let parent = previous
        .map(|p| Signed::load(p, key.public_key().as_ref()))
        .transpose()?;
    let mut raw = parse(&fs::read(path)?)?;
    let shape =
        raw.is_object() && raw["cluster"].is_object() && raw["cluster"]["routing"].is_object();
    ensure!(shape, "invalid deployment");
    raw["api_version"] = json!(FORMAT);
    raw.as_object_mut().context("bad doc")?.remove("activation");
    if let Some(p) = &parent {
        ensure!(p.completed, "unpublished parent");
    }
    let mut keys = BTreeMap::new();
    if raw["auth"]["mode"].as_str().unwrap_or("jwt") == "jwt" {
        let def = raw["auth"]["key_ref"]
            .as_str()
            .context("auth.key_ref required")?;
        let ts = raw["tenants"].as_array().context("no tenants")?;
        let extra = ts
            .iter()
            .filter_map(|t| t["authentication"]["public_key"].as_str());
        for k in std::iter::once(def).chain(extra) {
            if !keys.contains_key(k) {
                let bytes = fs::read(k).with_context(|| format!("JWT key {k}"))?;
                ensure!(bytes.len() == 32, "bad Ed25519 key");
                keys.insert(k.to_string(), STANDARD.encode(bytes));
            }
        }
    }
    let clients = raw["transport"]["clients"]
        .as_array()
        .context("no clients")?;
    let gw_it = clients
        .iter()
        .filter_map(Value::as_str)
        .filter(|s| is_gateway(s));
    let gw: Vec<_> = gw_it.map(str::to_owned).collect();
    let c = &mut raw["cluster"];
    if c.get("instance_hosts").is_none() {
        let host = super::publication::host_id()?;
        let hosts: BTreeMap<_, _> = gw.iter().map(|n| (n, &host)).collect();
        c["instance_hosts"] = json!(hosts);
    }
    if let Some(p) = &parent
        && c["routing"].get("previous").is_some()
    {
        c["routing"]["previous_ranges"] = json!(p.cfg.route()?.ring.ranges.len());
    }
    let now = super::wall_ms() / 1000;
    c["jwt_keys"] = json!(keys);
    c["generation"] = json!(parent.as_ref().map_or(1, |p| p.cfg.generation + 1));
    let p_dig = parent
        .as_ref()
        .map(|p| snapshot::name(&p.cfg.digest))
        .unwrap_or_default();
    (c["parent_digest"], c["issued_at"]) = (json!(p_dig), json!(now));
    let obj = c.as_object_mut().context("bad cluster")?;
    let ttl = obj
        .remove("lease_seconds")
        .map_or(Ok(86400), |x| x.as_i64().context("bad lease"))?;
    ensure!((1..=604800).contains(&ttl), "bad lease_seconds");
    obj.insert("valid_until".into(), json!(now + ttl));
    for name in ["configuration_digest", "signature", "coverage_digest"] {
        obj.remove(name);
    }
    for n in c["storage_nodes"].as_array_mut().context("no storage")? {
        let id = n["id"].as_str().context("no storage id")?;
        if n.get("volume_id").is_none() {
            let old_v = parent
                .as_ref()
                .and_then(|s| s.cfg.named(id).ok())
                .map(|n| n.volume_id.clone());
            let vol =
                old_v.unwrap_or_else(|| format!("{:032x}", u128::from_le_bytes(Id::new().bytes())));
            n["volume_id"] = json!(vol);
        }
    }
    if let Some(p) = &parent {
        preserve_history(&mut raw, p)?;
    }
    let hash = digest(&mut raw)?;
    raw["cluster"]["configuration_digest"] = json!(snapshot::name(&hash));
    raw["cluster"]["signature"] = json!(STANDARD.encode(key.sign(&hash).as_ref()));
    let yaml = serde_yaml_ng::to_string(&raw)?.into_bytes();
    let next = Signed::verify(yaml, key.public_key().as_ref())?;
    match parent {
        Some(old) => old.successor(&next)?,
        None => ensure!(next.cfg.generation == 1, "genesis required"),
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
        let mut volumes = BTreeMap::new();
        for n in &cfg.storage {
            volumes.insert(n.number(), n.volume()?);
        }
        Ok(Self {
            version: cfg.generation,
            records: cfg.records()?,
            route: cfg.route()?,
            volumes,
        })
    }
    pub fn available(&self, id: TenantId) -> Option<&Record> {
        self.records.get(&id)
    }
    pub fn epoch(&self, id: TenantId) -> u64 {
        self.records.get(&id).map_or(0, |t| t.policy_version)
    }
}

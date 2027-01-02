//! Authoritative manifest mapping sealed windows and raw segments to remote objects.
mod backend;
mod format;
mod read;
pub mod transfer;
mod worker;
use crate::{codec::Id, storage::Snapshot, tenant::Identity};
pub use backend::{Binding, Pool};
pub(super) use format::raw;
pub use read::Budget;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::{fmt::Write as _, sync::Arc, time::Duration};
pub use worker::{Operation, Publisher};

type Hash = [u8; 32];
pub(super) const MAX_OBJECT_BYTES: usize = 256 << 20;

#[inline]
pub(super) fn ms(d: Duration) -> i64 {
    d.as_millis() as i64
}
#[inline]
#[allow(unused_variables)]
pub(super) fn crash(tag: &'static str) {
    #[cfg(feature = "fault-injection")]
    crate::storage::crash_at(tag);
}
pub(super) fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    b.iter().for_each(|v| {
        let _ = write!(s, "{v:02x}");
    });
    s
}
pub(super) fn parse_hex32(s: &str) -> Option<Hash> {
    (s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| std::array::from_fn(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap()))
}
pub(super) fn max_zmo3_index_extent() -> u64 {
    (lz4_flex::block::get_maximum_output_size(MAX_OBJECT_BYTES) + 60) as u64
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowSource {
    pub end: i64,
    pub hash: Hash,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Header {
    pub format: u32,
    pub identity: Identity,
    pub tier: String,
    pub policy: u64,
    pub binding: String,
    pub binding_version: u64,
    pub generation: u64,
    pub upload: [u8; 16],
    pub step: i64,
    pub first: i64,
    pub last: i64,
    pub contributions: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reference {
    pub header: Header,
    pub digest: Hash,
    pub index: Hash,
    pub offset: u64,
    pub size: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Intent {
    pub object: Reference,
    pub sources: Vec<WindowSource>,
    pub auth_epoch: u64,
    pub expected_generation: u64,
    pub sealed_at: i64,
    pub replacing: Option<Hash>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawPart {
    pub object: Arc<Reference>,
    pub index: Vec<u8>,
    pub hashes: Vec<Hash>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawIntent {
    pub file: String,
    pub part: Arc<RawPart>,
    pub epoch: u64,
    pub replacing: Option<Hash>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Retired {
    pub object: Reference,
    pub retired_at: i64,
    pub tombstone: Option<i64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Book {
    pub generation: u64,
    pub sealed_before: i64,
    pub intent: Option<Intent>,
    #[serde(default)]
    pub raw_intent: Option<RawIntent>,
    #[serde(default)]
    pub raw: BTreeMap<String, Arc<RawPart>>,
    pub retired: BTreeMap<String, Retired>,
    pub protections: BTreeMap<String, Vec<Hash>>,
    pub locations: BTreeSet<(String, u64)>,
}
impl Default for Book {
    fn default() -> Self {
        Self {
            generation: 0,
            sealed_before: i64::MIN,
            intent: None,
            raw_intent: None,
            raw: BTreeMap::new(),
            retired: BTreeMap::new(),
            protections: BTreeMap::new(),
            locations: BTreeSet::new(),
        }
    }
}
impl Book {
    pub(super) fn record_loc(&mut self, r: &Reference) {
        self.locations
            .insert((r.header.binding.clone(), r.header.binding_version));
    }
    pub(super) fn retire(&mut self, object: Reference, retired_at: i64) {
        self.record_loc(&object);
        self.retired.entry(hex(&object.digest)).or_insert(Retired {
            object,
            retired_at,
            tombstone: None,
        });
    }
    pub(super) fn pinned(&self, d: &Hash) -> bool {
        let has = |x: &Reference, rep| rep == Some(*d) || x.digest == *d;
        self.raw_intent
            .as_ref()
            .is_some_and(|i| has(&i.part.object, i.replacing))
            || self
                .intent
                .as_ref()
                .is_some_and(|i| has(&i.object, i.replacing))
            || self.protections.values().any(|v| v.contains(d))
    }
}
impl Header {
    pub(super) fn for_binding(
        b: &Binding,
        format: u32,
        tier: &str,
        generation: u64,
        step: i64,
        (first, last): (i64, i64),
        contributions: bool,
    ) -> Self {
        Self {
            format,
            identity: b.scope.clone(),
            tier: tier.into(),
            policy: b.record.policy_version,
            binding: b.name().into(),
            binding_version: b.record.binding_version,
            generation,
            upload: Id::new().bytes(),
            step,
            first,
            last,
            contributions,
        }
    }
}
impl Reference {
    fn key(&self) -> String {
        let h = &self.header;
        let ts = chrono::DateTime::from_timestamp_millis(h.first);
        let day = ts.map_or("out-of-range".into(), |v| v.format("%Y/%m/%d").to_string());
        let (sub, ext) = if h.format == 4 {
            ("raw".into(), "zms")
        } else {
            (format!("tiers/{}", h.tier), "zmo")
        };
        let (s, p, g) = (h.identity.shard, h.policy, h.generation);
        let (u, d) = (hex(&h.upload), hex(&self.digest));
        format!("shards/{s:04}/{sub}/policy-{p}/{day}/{g}-{u}-{d}.{ext}")
    }
    fn sidecar(&self) -> String {
        let h = &self.header;
        format!(
            "shards/{:04}/manifests/{}-{}.zmi",
            h.identity.shard,
            h.generation,
            hex(&self.digest)
        )
    }
    pub(super) fn validate(&self, scope: &Identity) -> anyhow::Result<()> {
        let (h, id) = (&self.header, crate::tenant::identifier);
        let (min, max) = if h.format == 4 {
            (20, MAX_OBJECT_BYTES as u64 + 20)
        } else {
            (64, max_zmo3_index_extent())
        };
        let a = h.format == 3 || (h.format == 4 && h.tier == "raw" && h.step == 1);
        let s = h.step;
        let b =
            s > 0 && h.first <= h.last && h.first.rem_euclid(s) == 0 && h.last.rem_euclid(s) == 0;
        let c = self.size >= min && self.offset < self.size && self.size - self.offset <= max;
        let d = &h.identity == scope && h.policy > 0 && h.binding_version > 0 && h.generation > 0;
        let ok = a && b && c && d && id(&h.tier) && id(&h.binding);
        anyhow::ensure!(ok, "invalid remote reference");
        Ok(())
    }
}
#[derive(Debug, thiserror::Error)]
#[error("confirmed storage damage: {0}")]
pub struct Damaged(pub &'static str);

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum ColdFailure {
    #[error("required archive data unavailable")]
    Unavailable,
    #[error("tenant query budget exhausted")]
    Quota,
}

pub(super) fn source_hash(
    dir: &std::path::Path,
    ps: &[super::segment::Part],
) -> anyhow::Result<Hash> {
    use {
        ring::digest::{Context, SHA256},
        std::io::Read,
    };
    let (mut sum, mut buf) = (Context::new(&SHA256), [0u8; 65536]);
    for p in ps {
        let mut f = std::fs::File::open(dir.join(&p.file))?;
        sum.update(&p.size.to_le_bytes());
        while let n @ 1.. = f.read(&mut buf)? {
            sum.update(&buf[..n]);
        }
    }
    Ok(sum.finish().as_ref().try_into().unwrap())
}

impl Snapshot {
    pub fn storage_usage(&self) -> anyhow::Result<Value> {
        use backend::st;
        let (cfg, d) = (self.config(), &self.state);
        let disk = crate::storage::space::local_bytes(&cfg.data_dir)?;
        let (mut bytes, mut pts) = (0, 0);
        for p in &d.segments {
            (bytes, pts) = (bytes + p.part.size, pts + p.part.count);
        }
        let mut out = {
            let m = self.core.manifest.lock();
            let bk = &m.book;
            let pend = bk.intent.as_ref().map_or(0, |i| i.object.size)
                + bk.raw_intent.as_ref().map_or(0, |i| i.part.object.size);
            let ret: u64 = bk.retired.values().map(|v| v.object.size).sum();
            json!({
                "shard": cfg.identity.as_ref().map(|s| s.shard), "registeredSeries": d.series,
                "rawBlockBytes": bytes, "rawBlockSamples": pts, "headSamples": d.limit,
                "localBytes": disk, "remoteBytes": worker::remote_bytes(&m),
                "pendingUploadBytes": pend, "retiredBytes": ret,
            })
        };
        if let Some(b) = &cfg.archive {
            let (s, tid) = (&b.stats, b.scope.tenant);
            let ((bor, ev), g) = (b.pool.cache.metrics(tid), |k| s.get(k));
            out["objects"] = json!({
                "requests": g(st::REQS), "joinedReads": g(st::JOINED), "downloads": g(st::DL),
                "uploads": g(st::UP), "cacheHits": g(st::HITS), "nodeCacheBorrowedBytes": bor,
                "nodeCacheEvictions": ev, "maintenanceRequests": g(st::M_REQ),
                "maintenanceDownloadBytes": g(st::M_DL), "nodeCacheBytes": b.pool.cache.usage(tid),
                "failures": g(st::FAIL),
            });
        }
        Ok(out)
    }
    pub fn archive_status(&self) -> Value {
        use backend::st;
        let Some(b) = &self.config().archive else {
            return json!({"enabled": false});
        };
        let (m, s) = (self.core.manifest.lock(), &b.stats);
        let (bk, g) = (&m.book, |k| s.get(k));
        let tiers: Vec<_> = m.tiers.iter().filter(|(_, t)| t.policy.storage.remote()).map(|(n, t)| json!({
            "name": n, "localBytes": t.windows.values().flatten().map(|p| p.size).sum::<u64>(),
            "windows": t.windows.len(), "published": t.remote.len(),
            "firstPendingEndMs": t.windows.keys().find(|e| !t.remote.contains_key(e)),
            "publishedThroughMs": t.windows.keys().take_while(|e| t.remote.contains_key(e)).last(),
            "remoteOnly": t.remote.keys().filter(|e| t.windows[e].is_empty()).count(),
        })).collect();
        let refs: Vec<_> = worker::objects(&m).values().map(|r| json!({
            "digest": hex(&r.digest), "bytes": r.size, "tier": r.header.tier, "policy": r.header.policy,
            "generation": r.header.generation, "bindingVersion": r.header.binding_version,
            "first": r.header.first, "last": r.header.last,
        })).collect();
        let raw_rem: u64 = bk.raw.values().map(|v| v.object.size).sum();
        let raw = &bk.raw;
        let raw_loc: u64 = m
            .parts
            .iter()
            .map(|p| if raw.contains_key(&p.file) { 0 } else { p.size })
            .sum();
        let repair: Vec<_> = s.suspect.lock().keys().map(|h| hex(h)).collect();
        json!({
            "enabled": true, "shard": b.scope.shard, "generation": bk.generation, "tiers": tiers,
            "objects": refs, "sealedBeforeMs": bk.sealed_before, "remoteBytes": worker::remote_bytes(&m),
            "archiveDelayMs": b.flow.delay().as_millis() as u64, "repairRequired": repair,
            "repaired": g(st::REP), "maintenanceRequests": g(st::M_REQ),
            "maintenanceDownloadBytes": g(st::M_DL), "retired": bk.retired.len(),
            "pinned": bk.protections.len(),
            "pendingUpload": bk.intent.is_some() || bk.raw_intent.is_some(),
            "raw": { "remoteOnly": bk.raw.len(), "remoteBytes": raw_rem, "localBytes": raw_loc },
            "cacheBytes": b.pool.cache.usage(b.scope.tenant), "cacheHits": g(st::HITS),
            "approvedRequests": g(st::APP_REQ), "approvedBytes": g(st::APP_BYTES),
            "requests": g(st::REQS), "joinedReads": g(st::JOINED),
            "inFlightReads": b.downloads.active(), "downloadedBytes": g(st::DL),
            "uploadedBytes": g(st::UP), "verified": g(st::VER), "failures": g(st::FAIL),
            "lastError": *s.last_error.lock(), "capabilities": s.probe.lock().clone(),
        })
    }
}

#[cfg(test)]
pub(super) mod testutil {
    use super::*;
    use crate::config::Config;
    use crate::tenant::{
        NodeResources, Platform, Policy, Quotas, Record, Service, State, Store, Tenant,
    };
    use std::path::Path;

    pub fn fs_fixture(
        root: &Path,
        tid: &str,
        policy: Policy,
        quotas: Quotas,
        resources: NodeResources,
    ) -> (Arc<Pool>, Record, Config) {
        let obj_dir = root.join("objects");
        std::fs::create_dir_all(&obj_dir).unwrap();
        let store = Store {
            service: Service::Fs,
            version: 1,
            root: obj_dir.to_string_lossy().into(),
            bucket: String::new(),
            endpoint: String::new(),
            region: "us-east-1".into(),
            credential_mode: Default::default(),
            account_name: String::new(),
            credential_ref: Default::default(),
            read_credential_ref: None,
            delete_credential_ref: None,
            encryption_key_ref: None,
            allowed_tenants: Default::default(),
            previous: vec![],
        };
        let fp = store.fingerprint();
        let mut platform = Platform {
            node_resources: resources,
            ..Default::default()
        };
        platform.object_stores.insert("cold".into(), store);
        let mut rec = Record::new(
            Tenant {
                ha: None,
                id: tid.parse().unwrap(),
                name: format!("t-{tid}"),
                state: State::Active,
                placement_id: String::new(),
                storage_binding: Some("cold".into()),
                storage_binding_version: Some(1),
                retention_hold: false,
                quotas,
                policy,
            },
            1,
        );
        rec.bindings.entry("cold".into()).or_default().insert(1, fp);
        let pool = Pool::new(&platform, "test", &root.join("pool"));
        let base = Config {
            cluster_id: "test".into(),
            platform,
            ..Default::default()
        };
        let mut cfg = rec.engine(&base, 0, 1);
        cfg.platform = base.platform;
        cfg.data_dir = root.join("db");
        std::fs::create_dir_all(&cfg.data_dir).unwrap();
        pool.attach(&mut cfg, &rec).unwrap();
        (pool, rec, cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zm_core::prop;

    #[test]
    fn prop_bug37_reference_validate_zmo3_and_zmo4_index_caps() {
        let scope = Identity {
            cluster: "c".into(),
            tenant: "101".parse().unwrap(),
            shard: 0,
            dictionary: 1,
        };
        let max_z3 = max_zmo3_index_extent();
        let gap = max_z3 - (MAX_OBJECT_BYTES as u64 + 60);
        assert!(gap > 0, "LZ4 worst-case expansion must exceed raw 256 MiB");
        prop::check(
            "bug37_reference_validate_zmo3_zmo4_caps",
            128,
            |r| (r.bool(), r.range_u64(0, 4096), r.range_u64(64, 1 << 20)),
            |&(z4, delta, off)| {
                prop::shrink_u64(delta)
                    .into_iter()
                    .map(move |d| (z4, d, off))
                    .collect()
            },
            |&(z4, delta, off)| {
                let mk = |fmt: u32, idx_len: u64| Reference {
                    header: Header {
                        format: fmt,
                        identity: scope.clone(),
                        tier: if fmt == 4 { "raw".into() } else { "t1".into() },
                        policy: 1,
                        binding: "cold".into(),
                        binding_version: 1,
                        generation: 1,
                        upload: [7; 16],
                        step: if fmt == 4 { 1 } else { 60_000 },
                        first: 60_000,
                        last: 120_000,
                        contributions: false,
                    },
                    digest: [1; 32],
                    index: [2; 32],
                    offset: off,
                    size: off + idx_len,
                };
                if z4 {
                    let ok_len = 20 + (delta % (MAX_OBJECT_BYTES as u64 + 1));
                    mk(4, ok_len)
                        .validate(&scope)
                        .map_err(|e| format!("zmo4 valid {ok_len}: {e}"))?;
                    let bad_len = MAX_OBJECT_BYTES as u64 + 21 + delta;
                    if mk(4, bad_len).validate(&scope).is_ok() {
                        return Err(format!("zmo4 accepted oversized index {bad_len}"));
                    }
                } else {
                    let in_lz4_band = MAX_OBJECT_BYTES as u64 + 61 + (delta % gap);
                    mk(3, in_lz4_band).validate(&scope).map_err(|e| {
                        format!("zmo3 LZ4-expanded index {in_lz4_band} rejected: {e}")
                    })?;
                    mk(3, max_z3)
                        .validate(&scope)
                        .map_err(|e| format!("zmo3 exact max {max_z3} rejected: {e}"))?;
                    let over = max_z3 + 1 + delta;
                    if mk(3, over).validate(&scope).is_ok() {
                        return Err(format!("zmo3 accepted over-cap index {over}"));
                    }
                }
                Ok(())
            },
        );
    }
}

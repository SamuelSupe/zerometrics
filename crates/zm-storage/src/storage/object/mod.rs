//! The authoritative manifest maps a sealed window to at most one remote
//! object. Keys are derived from verified identities, never from HTTP input.
mod backend;
mod cache;
mod flow;
mod format;
mod publish;
mod purge;
pub(super) mod raw;
mod read;
mod status;
pub mod transfer;
mod worker;
use crate::tenant::Identity;
pub use backend::{Binding, Pool};
pub use publish::Operation;
pub use read::Budget;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
pub use worker::Publisher;

type Hash = [u8; 32];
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
    pub object: std::sync::Arc<Reference>,
    // The index is durable locally even after eviction. Each page digest
    // authenticates its own bounded range, including disk cache hits.
    pub index: Vec<u8>,
    pub hashes: Vec<Hash>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawIntent {
    pub file: String,
    pub part: std::sync::Arc<RawPart>,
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
    pub raw: BTreeMap<String, std::sync::Arc<RawPart>>,
    pub retired: BTreeMap<String, Retired>,
    pub protections: BTreeMap<String, Vec<Hash>>,
    pub locations: std::collections::BTreeSet<(String, u64)>,
}
impl Default for Book {
    fn default() -> Self {
        Self {
            generation: 0,
            sealed_before: i64::MIN,
            intent: None,
            raw_intent: None,
            raw: Default::default(),
            retired: Default::default(),
            protections: Default::default(),
            locations: Default::default(),
        }
    }
}
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(&mut out, "{b:02x}").unwrap();
    }
    out
}
impl Reference {
    fn key(&self) -> String {
        let h = &self.header;
        let day = chrono::DateTime::from_timestamp_millis(h.first).map_or_else(
            || "out-of-range".to_string(),
            |v| v.format("%Y/%m/%d").to_string(),
        );
        if h.format == 4 {
            return format!(
                "shards/{:04}/raw/policy-{}/{}/{}-{}-{}.zms",
                h.identity.shard,
                h.policy,
                day,
                h.generation,
                hex(&h.upload),
                hex(&self.digest)
            );
        }
        format!(
            "shards/{:04}/tiers/{}/policy-{}/{}/{}-{}-{}.zmo",
            h.identity.shard,
            h.tier,
            h.policy,
            day,
            h.generation,
            hex(&h.upload),
            hex(&self.digest)
        )
    }
    fn sidecar(&self) -> String {
        format!(
            "shards/{:04}/manifests/{}-{}.zmi",
            self.header.identity.shard,
            self.header.generation,
            hex(&self.digest)
        )
    }
    pub(super) fn validate(&self, scope: &Identity) -> anyhow::Result<()> {
        use anyhow::ensure;
        let h = &self.header;
        ensure!(
            &h.identity == scope
                && (h.format == 3 || h.format == 4 && h.tier == "raw" && h.step == 1)
                && h.first <= h.last
                && h.step > 0
                && h.first.rem_euclid(h.step) == 0
                && h.last.rem_euclid(h.step) == 0
                && h.policy > 0
                && h.binding_version > 0
                && h.generation > 0
                && crate::tenant::identifier(&h.tier)
                && crate::tenant::identifier(&h.binding)
                && self.size >= if h.format == 4 { 20 } else { 64 }
                && self.offset < self.size
                && self.size - self.offset <= (256 << 20) + 20,
            "invalid remote reference"
        );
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

impl Book {
    pub(super) fn retire(&mut self, r: Reference, now: i64) {
        self.locations
            .insert((r.header.binding.clone(), r.header.binding_version));
        self.retired.entry(hex(&r.digest)).or_insert(Retired {
            object: r,
            retired_at: now,
            tombstone: None,
        });
    }
}
pub(super) fn source_hash(
    dir: &std::path::Path,
    parts: &[super::segment::Part],
) -> anyhow::Result<Hash> {
    use ring::digest::{Context, SHA256};
    use std::io::Read;
    let mut sum = Context::new(&SHA256);
    let mut buf = [0u8; 65536];
    for part in parts {
        let mut file = std::fs::File::open(dir.join(&part.file))?;
        sum.update(&part.size.to_le_bytes());
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            sum.update(&buf[..n]);
        }
    }
    Ok(sum.finish().as_ref().try_into().unwrap())
}

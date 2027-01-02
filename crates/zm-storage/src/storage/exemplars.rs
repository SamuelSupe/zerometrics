//! Bounded thread-safe circular exemplar store with per-series index, TTL eviction,
//! runtime hot-reload, Prometheus-compatible JSON query output, and atomic `exemplars.bin` snapshots.
use crate::{
    catalog::Matcher,
    config::{ExemplarConfig, ExemplarMode},
    model::{self, MAX_LABELS, NAME},
    storage::journal::{atomic_file, le_u32},
};
use anyhow::{Context, Result, bail, ensure};
use hashbrown::HashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    io::Write,
    path::Path,
    sync::Arc,
};

pub(super) const EXEMPLARS_FILE: &str = "exemplars.bin";
const EXEMPLAR_MAGIC: &[u8; 8] = b"ZMEX0001";
const MAX_EXEMPLAR_LABELS: usize = 64;
const MAX_EXEMPLAR_LABEL_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq)]
pub struct ExemplarInput {
    pub series_labels: Vec<(String, String)>,
    pub exemplar_labels: Vec<(String, String)>,
    pub value: f64,
    pub ts_ms: i64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ExemplarWriteOutcome {
    pub stored: usize,
    pub dropped: usize,
    pub rejected: usize,
}

fn serialize_value_str<S: serde::Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
    if v.is_nan() {
        s.serialize_str("NaN")
    } else if v.is_infinite() {
        s.serialize_str(if v.is_sign_negative() { "-Inf" } else { "+Inf" })
    } else {
        s.serialize_str(&v.to_string())
    }
}

fn deserialize_value_str<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Str(String),
        Num(f64),
    }
    match Raw::deserialize(d)? {
        Raw::Num(v) => Ok(v),
        Raw::Str(s) => match s.as_str() {
            "NaN" | "nan" => Ok(f64::NAN),
            "+Inf" | "Inf" | "+inf" | "inf" => Ok(f64::INFINITY),
            "-Inf" | "-inf" => Ok(f64::NEG_INFINITY),
            _ => s.parse::<f64>().map_err(serde::de::Error::custom),
        },
    }
}

fn serialize_ts_seconds<S: serde::Serializer>(ts_ms: &i64, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_f64(*ts_ms as f64 / 1000.0)
}

fn deserialize_ts_seconds<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    let secs = f64::deserialize(d)?;
    if !secs.is_finite() {
        return Err(serde::de::Error::custom("non-finite exemplar timestamp"));
    }
    Ok((secs * 1000.0).round() as i64)
}

/// Prometheus `/api/v1/query_exemplars` exemplar entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExemplarItem {
    pub labels: BTreeMap<String, String>,
    #[serde(
        serialize_with = "serialize_value_str",
        deserialize_with = "deserialize_value_str"
    )]
    pub value: f64,
    #[serde(
        rename = "timestamp",
        serialize_with = "serialize_ts_seconds",
        deserialize_with = "deserialize_ts_seconds"
    )]
    pub ts_ms: i64,
}

impl ExemplarItem {
    #[inline]
    pub fn timestamp_secs(&self) -> f64 {
        self.ts_ms as f64 / 1000.0
    }
}

/// Prometheus `/api/v1/query_exemplars` per-series response item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExemplarSeries {
    pub series_labels: BTreeMap<String, String>,
    pub exemplars: Vec<ExemplarItem>,
}

#[derive(Clone)]
struct RingEntry {
    seq: u64,
    series_id: u32,
    exemplar_labels: Vec<(String, String)>,
    value: f64,
    ts_ms: i64,
    ingested_ms: i64,
}

struct SeriesBucket {
    labels: Arc<BTreeMap<String, String>>,
    key_bytes: Vec<u8>,
    seqs: VecDeque<u64>,
}

#[derive(Serialize, Deserialize)]
struct PersistedExemplar {
    series_labels: Vec<(String, String)>,
    exemplar_labels: Vec<(String, String)>,
    value: f64,
    ts_ms: i64,
    ingested_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct PersistedSnapshot {
    entries: Vec<PersistedExemplar>,
}

struct Inner {
    config: ExemplarConfig,
    ring: VecDeque<RingEntry>,
    head_seq: u64,
    next_seq: u64,
    max_ts: i64,
    next_series_id: u32,
    series: HashMap<u32, SeriesBucket>,
    series_by_key: HashMap<Vec<u8>, u32>,
    version: u64,
    persisted_version: u64,
}

impl Inner {
    fn new(config: ExemplarConfig) -> Self {
        Self {
            config,
            ring: VecDeque::new(),
            head_seq: 0,
            next_seq: 0,
            max_ts: i64::MIN,
            next_series_id: 0,
            series: HashMap::new(),
            series_by_key: HashMap::new(),
            version: 0,
            persisted_version: 0,
        }
    }

    #[inline]
    fn cutoffs(&self, now_ms: i64) -> Option<(i64, i64)> {
        let ret = i64::try_from(self.config.retention.as_millis()).unwrap_or(i64::MAX);
        if ret <= 0 {
            return None;
        }
        let ts_cut = if self.max_ts == i64::MIN {
            i64::MIN
        } else {
            self.max_ts.saturating_sub(ret)
        };
        let ingest_cut = now_ms.saturating_sub(ret);
        Some((ts_cut, ingest_cut))
    }

    #[inline]
    fn is_expired(entry: &RingEntry, cutoffs: Option<(i64, i64)>) -> bool {
        let Some((ts_cut, ingest_cut)) = cutoffs else {
            return false;
        };
        entry.ts_ms < ts_cut || entry.ingested_ms < ingest_cut
    }

    fn pop_oldest(&mut self) -> bool {
        let Some(old) = self.ring.pop_front() else {
            return false;
        };
        self.head_seq = self.ring.front().map_or(self.next_seq, |e| e.seq);
        if let Some(bucket) = self.series.get_mut(&old.series_id) {
            if bucket.seqs.front() == Some(&old.seq) {
                bucket.seqs.pop_front();
            } else if let Some(pos) = bucket.seqs.iter().position(|&s| s == old.seq) {
                bucket.seqs.remove(pos);
            }
            if bucket.seqs.is_empty() {
                let removed = self.series.remove(&old.series_id).unwrap();
                self.series_by_key.remove(&removed.key_bytes);
            }
        }
        true
    }

    fn evict_front_expired(&mut self, now_ms: i64) -> usize {
        let Some(cutoffs) = self.cutoffs(now_ms) else {
            return 0;
        };
        let mut evicted = 0;
        while let Some(front) = self.ring.front() {
            if Self::is_expired(front, Some(cutoffs)) {
                self.pop_oldest();
                evicted += 1;
            } else {
                break;
            }
        }
        if self.ring.is_empty() {
            self.max_ts = i64::MIN;
        }
        evicted
    }

    /// Full compaction removing both expired entries (even out-of-order) and enforcing `max_entries`.
    fn compact(&mut self, now_ms: i64) -> usize {
        let before = self.ring.len();
        let cutoffs = self.cutoffs(now_ms);
        let cap = self.config.max_entries;
        if cap == 0 {
            if !self.ring.is_empty() {
                self.ring.clear();
                self.series.clear();
                self.series_by_key.clear();
                self.head_seq = self.next_seq;
                self.max_ts = i64::MIN;
                self.version += 1;
            }
            return before;
        }
        let has_expired =
            cutoffs.is_some() && self.ring.iter().any(|e| Self::is_expired(e, cutoffs));
        if !has_expired {
            while self.ring.len() > cap {
                self.pop_oldest();
            }
            let removed = before.saturating_sub(self.ring.len());
            if removed > 0 {
                self.version += 1;
            }
            return removed;
        }

        // Rebuild cleanly so ring remains strictly contiguous in `seq` (head_seq + idx == seq).
        type KeptEntry = (Arc<BTreeMap<String, String>>, Vec<u8>, RingEntry);
        let mut kept: Vec<KeptEntry> = Vec::new();
        for e in self.ring.drain(..) {
            if !Self::is_expired(&e, cutoffs)
                && let Some(bucket) = self.series.get(&e.series_id)
            {
                kept.push((bucket.labels.clone(), bucket.key_bytes.clone(), e));
            }
        }
        if kept.len() > cap {
            let drop_n = kept.len() - cap;
            kept.drain(..drop_n);
        }
        self.series.clear();
        self.series_by_key.clear();
        self.head_seq = 0;
        self.next_seq = 0;
        self.max_ts = i64::MIN;
        self.next_series_id = 0;
        for (labels, key_bytes, mut entry) in kept {
            let sid = match self.series_by_key.get(&key_bytes) {
                Some(&id) => id,
                None => {
                    let id = self.next_series_id;
                    self.next_series_id = self.next_series_id.wrapping_add(1);
                    self.series_by_key.insert(key_bytes.clone(), id);
                    self.series.insert(
                        id,
                        SeriesBucket {
                            labels,
                            key_bytes,
                            seqs: VecDeque::new(),
                        },
                    );
                    id
                }
            };
            let seq = self.next_seq;
            self.next_seq += 1;
            entry.seq = seq;
            entry.series_id = sid;
            self.max_ts = self.max_ts.max(entry.ts_ms);
            self.series.get_mut(&sid).unwrap().seqs.push_back(seq);
            self.ring.push_back(entry);
        }
        let removed = before.saturating_sub(self.ring.len());
        if removed > 0 {
            self.version += 1;
        }
        removed
    }

    fn push_one(
        &mut self,
        series_labels: &[(String, String)],
        exemplar_labels: &[(String, String)],
        value: f64,
        ts_ms: i64,
        ingested_ms: i64,
    ) -> bool {
        if self.config.max_entries == 0 {
            return false;
        }
        let Some((series_map, key_bytes)) = canonicalize_series(series_labels) else {
            return false;
        };
        let Some(ex_labels) = canonicalize_exemplar_labels(exemplar_labels) else {
            return false;
        };

        // Advance max_ts first and reject exemplars already older than the event-time retention window.
        let effective_max = self.max_ts.max(ts_ms);
        let ret = i64::try_from(self.config.retention.as_millis()).unwrap_or(i64::MAX);
        if ret > 0 && ts_ms < effective_max.saturating_sub(ret) {
            return false;
        }

        // Deduplicate against the latest exemplar already stored for this series.
        if let Some(&sid) = self.series_by_key.get(&key_bytes)
            && let Some(bucket) = self.series.get(&sid)
            && let Some(&last_seq) = bucket.seqs.back()
            && last_seq >= self.head_seq
            && let Some(last) = self.ring.get((last_seq - self.head_seq) as usize)
            && last.ts_ms == ts_ms
            && last.value.to_bits() == value.to_bits()
            && last.exemplar_labels == ex_labels
        {
            return false;
        }

        self.max_ts = effective_max;
        self.evict_front_expired(ingested_ms);
        while self.ring.len() >= self.config.max_entries {
            if !self.pop_oldest() {
                break;
            }
        }

        let sid = match self.series_by_key.get(&key_bytes) {
            Some(&id) => id,
            None => {
                let id = self.next_series_id;
                self.next_series_id = self.next_series_id.wrapping_add(1);
                self.series_by_key.insert(key_bytes.clone(), id);
                self.series.insert(
                    id,
                    SeriesBucket {
                        labels: Arc::new(series_map),
                        key_bytes,
                        seqs: VecDeque::new(),
                    },
                );
                id
            }
        };

        let seq = self.next_seq;
        self.next_seq += 1;
        if self.ring.is_empty() {
            self.head_seq = seq;
        }
        self.ring.push_back(RingEntry {
            seq,
            series_id: sid,
            exemplar_labels: ex_labels,
            value,
            ts_ms,
            ingested_ms,
        });
        self.series.get_mut(&sid).unwrap().seqs.push_back(seq);
        self.version += 1;
        true
    }
}

fn canonicalize_series(labels: &[(String, String)]) -> Option<(BTreeMap<String, String>, Vec<u8>)> {
    if labels.is_empty() || labels.len() > MAX_LABELS {
        return None;
    }
    let mut map = BTreeMap::new();
    for (k, v) in labels {
        if k.is_empty() || v.is_empty() {
            continue;
        }
        map.insert(k.clone(), v.clone());
    }
    if !map.contains_key(NAME) || map.len() > MAX_LABELS {
        return None;
    }
    let mut pairs: Vec<(&str, &str)> = map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let mut key_bytes = Vec::new();
    model::encode_key(&mut pairs, &mut key_bytes).ok()?;
    Some((map, key_bytes))
}

fn canonicalize_exemplar_labels(labels: &[(String, String)]) -> Option<Vec<(String, String)>> {
    if labels.len() > MAX_EXEMPLAR_LABELS {
        return None;
    }
    let mut map = BTreeMap::new();
    let mut total_bytes = 0usize;
    for (k, v) in labels {
        if k.is_empty() || v.is_empty() {
            continue;
        }
        total_bytes = total_bytes.saturating_add(k.len() + v.len());
        if total_bytes > MAX_EXEMPLAR_LABEL_BYTES {
            return None;
        }
        map.insert(k.clone(), v.clone());
    }
    Some(map.into_iter().collect())
}

fn matches_series<F>(labels: &BTreeMap<String, String>, matchers: &[Matcher], re: &F) -> bool
where
    F: Fn(usize, &str) -> bool,
{
    matchers.iter().enumerate().all(|(i, m)| {
        let val = labels.get(&m.name).map_or("", String::as_str);
        match m.op {
            0 => val == m.value,
            1 => val != m.value,
            _ => re(i, val),
        }
    })
}

/// Thread-safe bounded exemplar ring + per-series index.
pub struct ExemplarStore {
    inner: RwLock<Inner>,
}

impl ExemplarStore {
    pub fn new(config: ExemplarConfig) -> Self {
        Self {
            inner: RwLock::new(Inner::new(config)),
        }
    }

    /// Open from `exemplars.bin` under `dir`, recovering cleanly if missing or corrupt.
    pub fn open(dir: &Path, config: &ExemplarConfig, now_ms: i64) -> Self {
        let store = Self::new(config.clone());
        let path = dir.join(EXEMPLARS_FILE);
        match fs::read(&path) {
            Ok(bytes) => {
                if let Err(err) = store.load_snapshot_bytes(&bytes, now_ms) {
                    tracing::warn!(
                        %err,
                        path = %path.display(),
                        "ignoring corrupt exemplars.bin snapshot; starting empty"
                    );
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    %err,
                    path = %path.display(),
                    "failed to read exemplars.bin snapshot; starting empty"
                );
            }
        }
        store
    }

    fn load_snapshot_bytes(&self, bytes: &[u8], now_ms: i64) -> Result<()> {
        ensure!(
            bytes.len() >= EXEMPLAR_MAGIC.len() + 4 && &bytes[..8] == EXEMPLAR_MAGIC,
            "invalid exemplars.bin header"
        );
        let payload = &bytes[8..bytes.len() - 4];
        let want_crc = le_u32(&bytes[bytes.len() - 4..]);
        ensure!(
            crc32fast::hash(payload) == want_crc,
            "corrupt exemplars.bin checksum"
        );
        let snap: PersistedSnapshot =
            bincode::deserialize(payload).context("invalid exemplars.bin payload")?;
        let mut inner = self.inner.write();
        let ret = i64::try_from(inner.config.retention.as_millis()).unwrap_or(i64::MAX);
        let ingest_cut = if ret > 0 {
            now_ms.saturating_sub(ret)
        } else {
            i64::MIN
        };
        for item in snap.entries {
            if ret > 0 && item.ingested_ms < ingest_cut {
                continue;
            }
            inner.push_one(
                &item.series_labels,
                &item.exemplar_labels,
                item.value,
                item.ts_ms,
                item.ingested_ms,
            );
        }
        inner.compact(now_ms);
        inner.persisted_version = inner.version;
        Ok(())
    }

    pub fn is_dirty(&self) -> bool {
        let g = self.inner.read();
        g.version != g.persisted_version
    }

    pub fn len(&self) -> usize {
        self.inner.read().ring.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn config(&self) -> ExemplarConfig {
        self.inner.read().config.clone()
    }

    /// Hot-reload exemplar configuration, immediately enforcing new capacity and TTL retention.
    /// Returns the live number of stored exemplars after compaction.
    pub fn update_config(&self, config: &ExemplarConfig, now_ms: i64) -> usize {
        let mut inner = self.inner.write();
        inner.config = config.clone();
        inner.compact(now_ms);
        inner.ring.len()
    }

    /// Evict expired exemplars at `now_ms` and return live count.
    pub fn evict_expired(&self, now_ms: i64) -> usize {
        let mut inner = self.inner.write();
        inner.compact(now_ms);
        inner.ring.len()
    }

    /// Record incoming exemplars according to the active `ExemplarMode`.
    pub fn record(&self, items: &[ExemplarInput], now_ms: i64) -> Result<ExemplarWriteOutcome> {
        if items.is_empty() {
            return Ok(ExemplarWriteOutcome::default());
        }
        let mut inner = self.inner.write();
        match inner.config.mode {
            ExemplarMode::Drop => Ok(ExemplarWriteOutcome {
                stored: 0,
                dropped: items.len(),
                rejected: 0,
            }),
            ExemplarMode::Reject => {
                bail!("exemplars are rejected by configuration")
            }
            ExemplarMode::Store => {
                let mut stored = 0usize;
                for item in items {
                    if inner.push_one(
                        &item.series_labels,
                        &item.exemplar_labels,
                        item.value,
                        item.ts_ms,
                        now_ms,
                    ) {
                        stored += 1;
                    }
                }
                Ok(ExemplarWriteOutcome {
                    stored,
                    dropped: 0,
                    rejected: 0,
                })
            }
        }
    }

    /// Query exemplars matching any selector in `selectors` within `[lo_ms, hi_ms]`.
    pub fn query<F>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo_ms: i64,
        hi_ms: i64,
        limit: usize,
        now_ms: i64,
    ) -> Result<Vec<ExemplarSeries>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if lo_ms > hi_ms {
            return Ok(Vec::new());
        }
        let inner = self.inner.read();
        let cutoffs = inner.cutoffs(now_ms);
        let mut out = Vec::new();
        for bucket in inner.series.values() {
            let matched = selectors.is_empty()
                || selectors
                    .iter()
                    .any(|(ms, f)| matches_series(&bucket.labels, ms, f));
            if !matched {
                continue;
            }
            let mut items = Vec::new();
            for &seq in &bucket.seqs {
                if seq < inner.head_seq {
                    continue;
                }
                let Some(entry) = inner.ring.get((seq - inner.head_seq) as usize) else {
                    continue;
                };
                if entry.ts_ms < lo_ms || entry.ts_ms > hi_ms || Inner::is_expired(entry, cutoffs) {
                    continue;
                }
                items.push(ExemplarItem {
                    labels: entry.exemplar_labels.iter().cloned().collect(),
                    value: entry.value,
                    ts_ms: entry.ts_ms,
                });
            }
            if !items.is_empty() {
                items.sort_by_key(|e| e.ts_ms);
                out.push(ExemplarSeries {
                    series_labels: (*bucket.labels).clone(),
                    exemplars: items,
                });
            }
        }
        out.sort_by(|a, b| a.series_labels.cmp(&b.series_labels));
        if limit > 0 {
            let mut rem = limit;
            out.retain_mut(|series| {
                if rem == 0 {
                    return false;
                }
                if series.exemplars.len() > rem {
                    series.exemplars.truncate(rem);
                }
                rem -= series.exemplars.len();
                !series.exemplars.is_empty()
            });
        }
        Ok(out)
    }

    /// Atomically persist live exemplars to `<dir>/exemplars.bin` if dirty.
    pub fn persist(&self, dir: &Path, now_ms: i64) -> Result<bool> {
        let (version, entries) = {
            let mut inner = self.inner.write();
            inner.compact(now_ms);
            if inner.version == inner.persisted_version {
                return Ok(false);
            }
            let entries: Vec<PersistedExemplar> = inner
                .ring
                .iter()
                .filter_map(|e| {
                    let bucket = inner.series.get(&e.series_id)?;
                    Some(PersistedExemplar {
                        series_labels: bucket
                            .labels
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                        exemplar_labels: e.exemplar_labels.clone(),
                        value: e.value,
                        ts_ms: e.ts_ms,
                        ingested_ms: e.ingested_ms,
                    })
                })
                .collect();
            (inner.version, entries)
        };
        let payload = bincode::serialize(&PersistedSnapshot { entries })
            .context("serialize exemplars snapshot")?;
        let mut buf = Vec::with_capacity(EXEMPLAR_MAGIC.len() + payload.len() + 4);
        buf.extend_from_slice(EXEMPLAR_MAGIC);
        buf.extend_from_slice(&payload);
        buf.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
        atomic_file(dir, EXEMPLARS_FILE, |f| Ok(f.write_all(&buf)?))?;
        let mut inner = self.inner.write();
        if inner.persisted_version < version {
            inner.persisted_version = version;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn sample(metric: &str, env: &str, trace: &str, val: f64, ts_ms: i64) -> ExemplarInput {
        ExemplarInput {
            series_labels: vec![(NAME.into(), metric.into()), ("env".into(), env.into())],
            exemplar_labels: vec![("trace_id".into(), trace.into())],
            value: val,
            ts_ms,
        }
    }

    #[test]
    fn ring_cap_ttl_dedup_query_and_atomic_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 3,
            retention: Duration::from_secs(60),
        };
        let store = ExemplarStore::new(cfg.clone());
        let base = 1_700_000_000_000i64;

        // Deduplicates identical latest exemplar and evicts oldest past max_entries=3.
        let out = store
            .record(
                &[
                    sample("http_dur", "prod", "t1", 0.1, base),
                    sample("http_dur", "prod", "t1", 0.1, base), // duplicate
                    sample("http_dur", "prod", "t2", 0.2, base + 1_000),
                    sample("http_dur", "staging", "t3", 0.3, base + 2_000),
                    sample("http_dur", "prod", "t4", 0.4, base + 3_000), // evicts t1
                ],
                base + 3_000,
            )
            .unwrap();
        assert_eq!(out.stored, 4); // t1, t2, t3, t4 accepted; duplicate t1 skipped; t1 evicted by t4
        assert_eq!(store.len(), 3);

        // Query by matcher & verify Prometheus JSON format.
        let m = [Matcher {
            name: "env".into(),
            op: 0,
            value: "prod".into(),
        }];
        let res = store
            .query(
                &[(&m[..], |_, _| false)],
                base,
                base + 10_000,
                0,
                base + 3_000,
            )
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].exemplars.len(), 2);
        assert_eq!(res[0].exemplars[0].labels["trace_id"], "t2");
        assert_eq!(res[0].exemplars[1].labels["trace_id"], "t4");
        let j = serde_json::to_value(&res[0]).unwrap();
        assert_eq!(j["seriesLabels"]["__name__"], "http_dur");
        assert_eq!(j["exemplars"][0]["value"], "0.2");
        assert!(
            (j["exemplars"][0]["timestamp"].as_f64().unwrap() - (base + 1_000) as f64 / 1000.0)
                .abs()
                < 1e-6
        );

        // Persist and restore across restart.
        assert!(store.persist(dir.path(), base + 3_000).unwrap());
        assert!(!store.is_dirty());
        let restored = ExemplarStore::open(dir.path(), &cfg, base + 5_000);
        assert_eq!(restored.len(), 3);
        let res2 = restored
            .query(
                &[(&m[..], |_, _| false)],
                base,
                base + 10_000,
                1,
                base + 5_000,
            )
            .unwrap();
        assert_eq!(res2.len(), 1);
        assert_eq!(res2[0].exemplars.len(), 1);

        // Hot-reload shrinks capacity and TTL immediately.
        let shrunk = ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 1,
            retention: Duration::from_secs(60),
        };
        assert_eq!(restored.update_config(&shrunk, base + 5_000), 1);
        assert_eq!(restored.len(), 1);

        // TTL expiry removes entries once retention window passes.
        assert_eq!(restored.evict_expired(base + 120_000), 0);
        assert!(restored.is_empty());

        // Corrupt exemplars.bin is handled safely without erroring.
        let path = dir.path().join(EXEMPLARS_FILE);
        let mut bad = fs::read(&path).unwrap();
        bad[10] ^= 0xff;
        fs::write(&path, &bad).unwrap();
        let safe = ExemplarStore::open(dir.path(), &cfg, base + 5_000);
        assert!(safe.is_empty());
    }
}

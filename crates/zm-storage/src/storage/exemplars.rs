//! Bounded thread-safe circular exemplar store with per-series index, TTL eviction,
//! runtime hot-reload, Prometheus-compatible JSON query output, and atomic `exemplars.bin` snapshots.
use crate::{
    catalog::Matcher,
    config::{ExemplarConfig, ExemplarMode},
    model::{self, MAX_LABELS, MAX_SERIES_BYTES, NAME},
    storage::journal::{le_u32, sync_dir},
};
use anyhow::{Context, Result, bail, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::Path,
    sync::Arc,
};

pub(super) const EXEMPLARS_FILE: &str = "exemplars.bin";
const EXEMPLAR_MAGIC: &[u8; 8] = b"ZMEX0001";
pub(crate) const MAX_EXEMPLAR_LABELS: usize = 64;
pub(crate) const MAX_EXEMPLAR_LABEL_BYTES: usize = 4096;
pub(crate) const MAX_EXEMPLARS_PER_SERIES: usize = 256;
pub(crate) const MAX_EXEMPLARS_PER_REQUEST: usize = 4096;
pub(crate) const MAX_REQUEST_EXEMPLAR_BYTES: usize = 8 * 1024 * 1024;
const MAX_EXEMPLAR_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;
const MAX_SNAPSHOT_ENTRIES: usize = 10_000_000;
const MIN_PERSISTED_EXEMPLAR_BYTES: usize = 40;
const MAX_FUTURE_SKEW_MS: i64 = 15 * 60 * 1000;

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
    let ms = (secs * 1000.0).round();
    if !ms.is_finite() || ms < i64::MIN as f64 || ms >= (i64::MAX as f64) {
        return Err(serde::de::Error::custom("exemplar timestamp out of range"));
    }
    Ok(ms as i64)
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
    series_id: u64,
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

#[derive(Serialize)]
struct PersistedExemplar {
    series_labels: Vec<(String, String)>,
    exemplar_labels: Vec<(String, String)>,
    value: f64,
    ts_ms: i64,
    ingested_ms: i64,
}

#[derive(Serialize)]
struct PersistedSnapshot {
    entries: Vec<PersistedExemplar>,
}

struct PreparedExemplar {
    series_map: BTreeMap<String, String>,
    key_bytes: Vec<u8>,
    ex_labels: Vec<(String, String)>,
    value: f64,
    ts_ms: i64,
}

fn prepare_exemplar(
    series_labels: &[(String, String)],
    exemplar_labels: &[(String, String)],
    value: f64,
    ts_ms: i64,
) -> Option<PreparedExemplar> {
    let (series_map, key_bytes) = canonicalize_series(series_labels)?;
    let ex_labels = canonicalize_exemplar_labels(exemplar_labels)?;
    Some(PreparedExemplar {
        series_map,
        key_bytes,
        ex_labels,
        value,
        ts_ms,
    })
}

struct Inner {
    config: ExemplarConfig,
    ring: VecDeque<RingEntry>,
    head_seq: u64,
    next_seq: u64,
    max_ts: i64,
    next_series_id: u64,
    series: HashMap<u64, SeriesBucket>,
    series_by_key: HashMap<Vec<u8>, u64>,
    by_metric: HashMap<String, HashSet<u64>>,
    by_label: HashMap<String, HashMap<String, HashSet<u64>>>,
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
            by_metric: HashMap::new(),
            by_label: HashMap::new(),
            version: 0,
            persisted_version: 0,
        }
    }

    fn index_series(&mut self, sid: u64, labels: &BTreeMap<String, String>) {
        for (k, v) in labels {
            if k == NAME {
                self.by_metric.entry(v.clone()).or_default().insert(sid);
            } else {
                self.by_label
                    .entry(k.clone())
                    .or_default()
                    .entry(v.clone())
                    .or_default()
                    .insert(sid);
            }
        }
    }

    fn unindex_series(&mut self, sid: u64, labels: &BTreeMap<String, String>) {
        for (k, v) in labels {
            if k == NAME {
                if let Some(set) = self.by_metric.get_mut(v.as_str()) {
                    set.remove(&sid);
                    if set.is_empty() {
                        self.by_metric.remove(v.as_str());
                    }
                }
            } else if let Some(vals) = self.by_label.get_mut(k.as_str()) {
                if let Some(set) = vals.get_mut(v.as_str()) {
                    set.remove(&sid);
                    if set.is_empty() {
                        vals.remove(v.as_str());
                    }
                }
                if vals.is_empty() {
                    self.by_label.remove(k.as_str());
                }
            }
        }
    }

    fn clear_indexes(&mut self) {
        self.by_metric.clear();
        self.by_label.clear();
    }

    #[inline]
    fn lookup_eq(&self, name: &str, value: &str) -> Option<&HashSet<u64>> {
        if name == NAME {
            self.by_metric.get(value)
        } else {
            self.by_label.get(name)?.get(value)
        }
    }

    #[inline]
    fn lookup_label_values(&self, name: &str) -> Option<&HashMap<String, HashSet<u64>>> {
        if name == NAME {
            Some(&self.by_metric)
        } else {
            self.by_label.get(name)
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
            self.max_ts
                .min(now_ms.saturating_add(MAX_FUTURE_SKEW_MS))
                .saturating_sub(ret)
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

    fn alloc_series_id(&mut self) -> u64 {
        loop {
            let id = self.next_series_id;
            self.next_series_id = self.next_series_id.wrapping_add(1);
            if !self.series.contains_key(&id) {
                return id;
            }
        }
    }

    fn shrink_if_oversized(&mut self) {
        let cap = self.config.max_entries;
        if cap == 0 {
            self.ring.shrink_to_fit();
            self.series.shrink_to_fit();
            self.series_by_key.shrink_to_fit();
            self.by_metric.shrink_to_fit();
            self.by_label.shrink_to_fit();
            return;
        }
        let threshold = cap.saturating_mul(4).max(64);
        if self.ring.capacity() > threshold {
            self.ring.shrink_to(cap);
        }
        if self.series.capacity() > threshold {
            self.series.shrink_to(self.series.len().max(cap.min(64)));
        }
        if self.series_by_key.capacity() > threshold {
            self.series_by_key
                .shrink_to(self.series_by_key.len().max(cap.min(64)));
        }
        if self.by_metric.capacity() > threshold {
            self.by_metric
                .shrink_to(self.by_metric.len().max(cap.min(64)));
        }
        if self.by_label.capacity() > threshold {
            self.by_label
                .shrink_to(self.by_label.len().max(cap.min(64)));
        }
    }

    fn pop_oldest(&mut self) -> bool {
        let Some(old) = self.ring.pop_front() else {
            return false;
        };
        self.head_seq = self.ring.front().map_or(self.next_seq, |e| e.seq);
        let mut remove_series = false;
        if let Some(bucket) = self.series.get_mut(&old.series_id) {
            if bucket.seqs.front() == Some(&old.seq) {
                bucket.seqs.pop_front();
            } else if let Some(pos) = bucket.seqs.iter().position(|&s| s == old.seq) {
                bucket.seqs.remove(pos);
            }
            remove_series = bucket.seqs.is_empty();
        }
        if remove_series && let Some(removed) = self.series.remove(&old.series_id) {
            self.series_by_key.remove(&removed.key_bytes);
            self.unindex_series(old.series_id, &removed.labels);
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
                self.clear_indexes();
                self.head_seq = self.next_seq;
                self.max_ts = i64::MIN;
                self.version += 1;
            }
            self.shrink_if_oversized();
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
            self.shrink_if_oversized();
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
        self.clear_indexes();
        self.head_seq = 0;
        self.next_seq = 0;
        self.max_ts = i64::MIN;
        self.next_series_id = 0;
        for (labels, key_bytes, mut entry) in kept {
            let sid = match self.series_by_key.get(&key_bytes) {
                Some(&id) => id,
                None => {
                    let id = self.alloc_series_id();
                    self.index_series(id, &labels);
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
            if let Some(bucket) = self.series.get_mut(&sid) {
                bucket.seqs.push_back(seq);
            }
            self.ring.push_back(entry);
        }
        let removed = before.saturating_sub(self.ring.len());
        if removed > 0 {
            self.version += 1;
        }
        self.shrink_if_oversized();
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
        let Some(prep) = prepare_exemplar(series_labels, exemplar_labels, value, ts_ms) else {
            return false;
        };
        self.push_prepared(prep, ingested_ms)
    }

    fn push_prepared(&mut self, prep: PreparedExemplar, ingested_ms: i64) -> bool {
        if self.config.max_entries == 0 {
            return false;
        }
        let PreparedExemplar {
            series_map,
            key_bytes,
            ex_labels,
            value,
            ts_ms,
        } = prep;

        // Reject future-poisoned exemplars beyond MAX_FUTURE_SKEW_MS and those older than retention.
        let ret = i64::try_from(self.config.retention.as_millis()).unwrap_or(i64::MAX);
        if ret > 0 && ts_ms > ingested_ms.saturating_add(MAX_FUTURE_SKEW_MS) {
            return false;
        }
        let effective_max = self
            .max_ts
            .max(ts_ms)
            .min(ingested_ms.saturating_add(MAX_FUTURE_SKEW_MS));
        if ret > 0 && ts_ms < effective_max.saturating_sub(ret) {
            return false;
        }

        // Deduplicate against the latest exemplar already stored for this series.
        if let Some(&sid) = self.series_by_key.get(&key_bytes)
            && let Some(bucket) = self.series.get(&sid)
            && let Some(&last_seq) = bucket.seqs.back()
            && last_seq >= self.head_seq
            && let Ok(off) = usize::try_from(last_seq - self.head_seq)
            && let Some(last) = self.ring.get(off)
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
                let id = self.alloc_series_id();
                self.index_series(id, &series_map);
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
        if let Some(bucket) = self.series.get_mut(&sid) {
            bucket.seqs.push_back(seq);
        }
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

fn read_snapshot_file_bounded(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "exemplars.bin is not a regular file",
        ));
    }
    if meta.len() > MAX_EXEMPLAR_SNAPSHOT_BYTES as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "exemplars.bin exceeds maximum snapshot size",
        ));
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.open(path)?;
    let fmeta = file.metadata()?;
    if !fmeta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "exemplars.bin is not a regular file",
        ));
    }
    if fmeta.len() > MAX_EXEMPLAR_SNAPSHOT_BYTES as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "exemplars.bin exceeds maximum snapshot size",
        ));
    }
    let mut bytes =
        Vec::with_capacity(fmeta.len().min(MAX_EXEMPLAR_SNAPSHOT_BYTES as u64) as usize);
    file.take(MAX_EXEMPLAR_SNAPSHOT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_EXEMPLAR_SNAPSHOT_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "exemplars.bin exceeds maximum snapshot size",
        ));
    }
    Ok(Some(bytes))
}

#[inline]
fn take_bytes<'a>(cur: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = cur
        .split_at_checked(n)
        .context("truncated exemplars.bin payload")?;
    *cur = tail;
    Ok(head)
}

#[inline]
fn take_u64(cur: &mut &[u8]) -> Result<u64> {
    let b = take_bytes(cur, 8)?;
    Ok(u64::from_le_bytes(b.try_into().unwrap()))
}

#[inline]
fn take_i64(cur: &mut &[u8]) -> Result<i64> {
    let b = take_bytes(cur, 8)?;
    Ok(i64::from_le_bytes(b.try_into().unwrap()))
}

#[inline]
fn take_f64(cur: &mut &[u8]) -> Result<f64> {
    let b = take_bytes(cur, 8)?;
    Ok(f64::from_le_bytes(b.try_into().unwrap()))
}

fn take_string(cur: &mut &[u8], max_bytes: usize) -> Result<String> {
    let len_u64 = take_u64(cur)?;
    ensure!(
        len_u64 <= max_bytes as u64 && len_u64 <= cur.len() as u64,
        "exemplars.bin string length out of bounds"
    );
    let raw = take_bytes(cur, len_u64 as usize)?;
    let s = std::str::from_utf8(raw).context("invalid UTF-8 in exemplars.bin")?;
    Ok(s.to_owned())
}

fn take_label_pairs(
    cur: &mut &[u8],
    max_pairs: usize,
    max_total_bytes: usize,
    out: &mut Vec<(String, String)>,
) -> Result<()> {
    let n_u64 = take_u64(cur)?;
    ensure!(
        n_u64 <= max_pairs as u64 && n_u64 <= (cur.len() / 16) as u64,
        "exemplars.bin label count out of bounds"
    );
    let n = n_u64 as usize;
    out.clear();
    let mut total_bytes = 0usize;
    for _ in 0..n {
        let k = take_string(cur, max_total_bytes)?;
        let v = take_string(cur, max_total_bytes)?;
        total_bytes = total_bytes.saturating_add(k.len() + v.len());
        ensure!(
            total_bytes <= max_total_bytes,
            "exemplars.bin labels exceed byte limit"
        );
        out.push((k, v));
    }
    Ok(())
}

/// Thread-safe bounded exemplar ring + per-series index.
pub struct ExemplarStore {
    inner: RwLock<Inner>,
    persist_lock: Mutex<()>,
}

impl ExemplarStore {
    pub fn new(config: ExemplarConfig) -> Self {
        Self {
            inner: RwLock::new(Inner::new(config)),
            persist_lock: Mutex::new(()),
        }
    }

    /// Open from `exemplars.bin` under `dir`, recovering cleanly if missing or corrupt.
    pub fn open(dir: &Path, config: &ExemplarConfig, now_ms: i64) -> Self {
        let store = Self::new(config.clone());
        let path = dir.join(EXEMPLARS_FILE);
        match read_snapshot_file_bounded(&path) {
            Ok(Some(bytes)) => {
                if let Err(err) = store.load_snapshot_bytes(&bytes, now_ms) {
                    tracing::warn!(
                        %err,
                        path = %path.display(),
                        "ignoring corrupt exemplars.bin snapshot; starting empty"
                    );
                }
            }
            Ok(None) => {}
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

    /// Zero-OOM streaming decoder for `ZMEX0001` (exact bincode 1.3 fixint wire format).
    fn load_snapshot_bytes(&self, bytes: &[u8], now_ms: i64) -> Result<()> {
        ensure!(
            bytes.len() <= MAX_EXEMPLAR_SNAPSHOT_BYTES,
            "exemplars.bin exceeds maximum snapshot size"
        );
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

        let cfg = self.inner.read().config.clone();
        let mut loaded = Inner::new(cfg);
        let ret = i64::try_from(loaded.config.retention.as_millis()).unwrap_or(i64::MAX);
        let ingest_cut = if ret > 0 {
            now_ms.saturating_sub(ret)
        } else {
            i64::MIN
        };

        let mut cur = payload;
        let entry_count = take_u64(&mut cur)?;
        ensure!(
            entry_count <= MAX_SNAPSHOT_ENTRIES as u64
                && entry_count <= (cur.len() / MIN_PERSISTED_EXEMPLAR_BYTES) as u64,
            "exemplars.bin entry count out of bounds"
        );

        let mut series_labels = Vec::new();
        let mut exemplar_labels = Vec::new();
        for _ in 0..entry_count {
            take_label_pairs(&mut cur, MAX_LABELS, MAX_SERIES_BYTES, &mut series_labels)?;
            take_label_pairs(
                &mut cur,
                MAX_EXEMPLAR_LABELS,
                MAX_EXEMPLAR_LABEL_BYTES,
                &mut exemplar_labels,
            )?;
            let value = take_f64(&mut cur)?;
            let ts_ms = take_i64(&mut cur)?;
            let ingested_ms = take_i64(&mut cur)?;
            if ret > 0 && ingested_ms < ingest_cut {
                continue;
            }
            let clamped_ingested = ingested_ms.min(now_ms);
            loaded.push_one(
                &series_labels,
                &exemplar_labels,
                value,
                ts_ms,
                clamped_ingested,
            );
        }
        ensure!(cur.is_empty(), "trailing bytes in exemplars.bin payload");

        loaded.compact(now_ms);
        loaded.persisted_version = loaded.version;
        *self.inner.write() = loaded;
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
    /// Pre-canonicalizes label sets OUTSIDE `inner.write()` to minimize write-lock hold time.
    pub fn record(&self, items: &[ExemplarInput], now_ms: i64) -> Result<ExemplarWriteOutcome> {
        if items.is_empty() {
            return Ok(ExemplarWriteOutcome::default());
        }
        let (mode, max_entries) = {
            let g = self.inner.read();
            (g.config.mode, g.config.max_entries)
        };
        match mode {
            ExemplarMode::Drop => {
                return Ok(ExemplarWriteOutcome {
                    stored: 0,
                    dropped: items.len(),
                    rejected: 0,
                });
            }
            ExemplarMode::Reject => {
                bail!("exemplars are rejected by configuration")
            }
            ExemplarMode::Store => {
                if max_entries == 0 {
                    return Ok(ExemplarWriteOutcome::default());
                }
            }
        }
        let prepared: Vec<PreparedExemplar> = items
            .iter()
            .filter_map(|item| {
                prepare_exemplar(
                    &item.series_labels,
                    &item.exemplar_labels,
                    item.value,
                    item.ts_ms,
                )
            })
            .collect();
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
                for prep in prepared {
                    if inner.push_prepared(prep, now_ms) {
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
        if inner.series.is_empty() {
            return Ok(Vec::new());
        }
        let cutoffs = inner.cutoffs(now_ms);
        let mut out = Vec::new();
        let mut collect_bucket = |bucket: &SeriesBucket| {
            let mut items = Vec::new();
            for &seq in &bucket.seqs {
                if seq < inner.head_seq {
                    continue;
                }
                let Ok(off) = usize::try_from(seq - inner.head_seq) else {
                    continue;
                };
                let Some(entry) = inner.ring.get(off) else {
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
        };

        if selectors.is_empty() {
            for bucket in inner.series.values() {
                collect_bucket(bucket);
            }
        } else {
            let dedup_needed = selectors.len() > 1;
            let mut seen = HashSet::<u64>::new();
            let mut visit_sid = |sid: u64, ms: &[Matcher], f: &F| {
                if dedup_needed && seen.contains(&sid) {
                    return;
                }
                if let Some(bucket) = inner.series.get(&sid)
                    && (ms.is_empty() || matches_series(&bucket.labels, ms, f))
                {
                    if dedup_needed {
                        seen.insert(sid);
                    }
                    collect_bucket(bucket);
                }
            };
            for (ms, f) in selectors {
                if ms.is_empty() {
                    for &sid in inner.series.keys() {
                        visit_sid(sid, ms, f);
                    }
                    continue;
                }
                let mut eq_sets: SmallVec<[&HashSet<u64>; 4]> = SmallVec::new();
                let mut impossible = false;
                for m in *ms {
                    if m.op == 0 && !m.value.is_empty() {
                        match inner.lookup_eq(&m.name, &m.value) {
                            Some(set) => eq_sets.push(set),
                            None => {
                                impossible = true;
                                break;
                            }
                        }
                    } else if m.op == 1
                        && m.value.is_empty()
                        && m.name != NAME
                        && inner.lookup_label_values(&m.name).is_none()
                    {
                        impossible = true;
                        break;
                    }
                }
                if impossible {
                    continue;
                }
                if !eq_sets.is_empty() {
                    eq_sets.sort_unstable_by_key(|s| s.len());
                    let first = eq_sets[0];
                    let rest = &eq_sets[1..];
                    for &sid in first {
                        if rest.iter().all(|s| s.contains(&sid)) {
                            visit_sid(sid, ms, f);
                        }
                    }
                    continue;
                }
                // No positive equality matcher: check if a selective regex/non-empty matcher can narrow via by_label/by_metric.
                let mut best_map: Option<(usize, &HashMap<String, HashSet<u64>>)> = None;
                for (mi, m) in ms.iter().enumerate() {
                    if m.op >= 2 && !f(mi, "") {
                        match inner.lookup_label_values(&m.name) {
                            None => {
                                impossible = true;
                                break;
                            }
                            Some(vmap) => {
                                if best_map.is_none_or(|(_, cur)| vmap.len() < cur.len()) {
                                    best_map = Some((mi, vmap));
                                }
                            }
                        }
                    }
                }
                if impossible {
                    continue;
                }
                if let Some((mi, vmap)) = best_map
                    && vmap.len().saturating_mul(2) < inner.series.len()
                {
                    for (val, sids) in vmap {
                        if f(mi, val) {
                            for &sid in sids {
                                visit_sid(sid, ms, f);
                            }
                        }
                    }
                } else {
                    for &sid in inner.series.keys() {
                        visit_sid(sid, ms, f);
                    }
                }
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
        let _persist_guard = self.persist_lock.lock();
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
        let mut tmp = tempfile::Builder::new()
            .prefix(".exemplars.bin.")
            .suffix(".tmp")
            .tempfile_in(dir)
            .context("create temp exemplars.bin")?;
        tmp.as_file_mut().write_all(&buf)?;
        tmp.as_file().sync_all()?;
        tmp.persist(dir.join(EXEMPLARS_FILE))
            .map_err(|e| anyhow::Error::new(e.error).context("rename exemplars.bin"))?;
        sync_dir(dir)?;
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

    fn wrap_snapshot_payload(payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(EXEMPLAR_MAGIC.len() + payload.len() + 4);
        buf.extend_from_slice(EXEMPLAR_MAGIC);
        buf.extend_from_slice(payload);
        buf.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
        buf
    }

    #[test]
    fn snapshot_decoder_rejects_oom_bombs_invalid_utf8_trailing_bytes_and_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 16,
            retention: Duration::from_secs(3600),
        };
        let now = 1_700_000_000_000i64;
        let store = ExemplarStore::new(cfg.clone());

        // 1. OOM bomb: entries.len() = 1_000_000_000 on an 8-byte payload (valid magic + valid CRC!).
        let bomb_entries = wrap_snapshot_payload(&1_000_000_000u64.to_le_bytes());
        assert!(store.load_snapshot_bytes(&bomb_entries, now).is_err());

        // 2. OOM bomb: 1 entry with series_labels.len() = 1_000_000 (padded to >= 40 bytes).
        let mut p_series_bomb = Vec::new();
        p_series_bomb.extend_from_slice(&1u64.to_le_bytes()); // entries = 1
        p_series_bomb.extend_from_slice(&1_000_000u64.to_le_bytes()); // series_labels = 1_000_000
        p_series_bomb.extend_from_slice(&[0u8; 64]);
        assert!(
            store
                .load_snapshot_bytes(&wrap_snapshot_payload(&p_series_bomb), now)
                .is_err()
        );

        // 3. OOM bomb: 1 entry with str_len = 1_000_000_000.
        let mut p_str_bomb = Vec::new();
        p_str_bomb.extend_from_slice(&1u64.to_le_bytes()); // entries = 1
        p_str_bomb.extend_from_slice(&1u64.to_le_bytes()); // series_labels = 1
        p_str_bomb.extend_from_slice(&1_000_000_000u64.to_le_bytes()); // key len = 1e9
        p_str_bomb.extend_from_slice(&[0u8; 64]);
        assert!(
            store
                .load_snapshot_bytes(&wrap_snapshot_payload(&p_str_bomb), now)
                .is_err()
        );

        // 4. Invalid UTF-8 in label string (with valid CRC!).
        let mut p_utf8 = Vec::new();
        p_utf8.extend_from_slice(&1u64.to_le_bytes());
        p_utf8.extend_from_slice(&1u64.to_le_bytes());
        p_utf8.extend_from_slice(&2u64.to_le_bytes());
        p_utf8.extend_from_slice(&[0xff, 0xfe]); // invalid UTF-8
        p_utf8.extend_from_slice(&1u64.to_le_bytes());
        p_utf8.extend_from_slice(b"v");
        p_utf8.extend_from_slice(&0u64.to_le_bytes());
        p_utf8.extend_from_slice(&0f64.to_le_bytes());
        p_utf8.extend_from_slice(&now.to_le_bytes());
        p_utf8.extend_from_slice(&now.to_le_bytes());
        assert!(
            store
                .load_snapshot_bytes(&wrap_snapshot_payload(&p_utf8), now)
                .is_err()
        );

        // 5. Trailing garbage bytes after a valid snapshot must be rejected.
        let mut valid_payload = bincode::serialize(&PersistedSnapshot { entries: vec![] }).unwrap();
        valid_payload.push(0x42);
        assert!(
            store
                .load_snapshot_bytes(&wrap_snapshot_payload(&valid_payload), now)
                .is_err()
        );

        // 6. Symlink at exemplars.bin must be rejected cleanly on open (starts empty, no crash).
        #[cfg(unix)]
        {
            let target = dir.path().join("real_target.bin");
            let valid_empty = wrap_snapshot_payload(
                &bincode::serialize(&PersistedSnapshot {
                    entries: vec![PersistedExemplar {
                        series_labels: vec![(NAME.into(), "sym_metric".into())],
                        exemplar_labels: vec![("trace_id".into(), "t1".into())],
                        value: 1.0,
                        ts_ms: now,
                        ingested_ms: now,
                    }],
                })
                .unwrap(),
            );
            fs::write(&target, &valid_empty).unwrap();
            std::os::unix::fs::symlink(&target, dir.path().join(EXEMPLARS_FILE)).unwrap();
            let opened = ExemplarStore::open(dir.path(), &cfg, now);
            assert!(
                opened.is_empty(),
                "symlinked exemplars.bin must be ignored safely"
            );
            fs::remove_file(dir.path().join(EXEMPLARS_FILE)).unwrap();
        }

        // 7. Oversized snapshot (> MAX_EXEMPLAR_SNAPSHOT_BYTES) is rejected without OOM.
        {
            let big = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(dir.path().join(EXEMPLARS_FILE))
                .unwrap();
            big.set_len(MAX_EXEMPLAR_SNAPSHOT_BYTES as u64 + 1).unwrap();
            drop(big);
            let opened = ExemplarStore::open(dir.path(), &cfg, now);
            assert!(opened.is_empty());
            fs::remove_file(dir.path().join(EXEMPLARS_FILE)).unwrap();
        }

        // 8. Directory at exemplars.bin path is ignored safely without panicking.
        {
            fs::create_dir(dir.path().join(EXEMPLARS_FILE)).unwrap();
            let opened = ExemplarStore::open(dir.path(), &cfg, now);
            assert!(opened.is_empty());
        }
    }

    #[test]
    fn future_timestamp_cannot_poison_max_ts_and_special_floats_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 16,
            retention: Duration::from_secs(60),
        };
        let store = ExemplarStore::new(cfg.clone());
        let now = 1_700_000_000_000i64;

        // Seed legitimate exemplar + special floats (NaN, +Inf, -Inf, -0.0).
        let out = store
            .record(
                &[
                    sample("lat", "prod", "t_ok", 1.5, now - 1_000),
                    sample("lat", "prod", "t_nan", f64::NAN, now - 900),
                    sample("lat", "prod", "t_pinf", f64::INFINITY, now - 800),
                    sample("lat", "prod", "t_ninf", f64::NEG_INFINITY, now - 700),
                    sample("lat", "prod", "t_negz", -0.0, now - 600),
                ],
                now,
            )
            .unwrap();
        assert_eq!(out.stored, 5);

        // Adversarial future-timestamp poison (i64::MAX) must be dropped without evicting valid entries!
        let poison = store
            .record(&[sample("lat", "prod", "t_poison", 99.0, i64::MAX)], now)
            .unwrap();
        assert_eq!(poison.stored, 0);
        assert_eq!(store.len(), 5);

        // Subsequent normal exemplar still accepted!
        let after = store
            .record(&[sample("lat", "prod", "t_after", 2.5, now)], now)
            .unwrap();
        assert_eq!(after.stored, 1);
        assert_eq!(store.len(), 6);

        // Persist, reopen, query, and verify valid JSON rendering for NaN / ±Inf / -0.0.
        assert!(store.persist(dir.path(), now).unwrap());
        let reopened = ExemplarStore::open(dir.path(), &cfg, now + 1_000);
        assert_eq!(reopened.len(), 6);
        let res = reopened
            .query::<fn(usize, &str) -> bool>(&[], now - 10_000, now + 10_000, 0, now + 1_000)
            .unwrap();
        assert_eq!(res.len(), 1);
        let json = serde_json::to_value(&res[0]).unwrap();
        let vals: Vec<&str> = json["exemplars"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["value"].as_str().unwrap())
            .collect();
        assert_eq!(vals, vec!["1.5", "NaN", "+Inf", "-Inf", "-0", "2.5"]);
    }

    #[test]
    fn concurrent_insert_evict_query_hot_shrink_and_persist_no_deadlock_or_panic() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ExemplarStore::new(ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 128,
            retention: Duration::from_secs(60),
        }));
        let base = 1_700_000_000_000i64;
        let mut threads = Vec::new();
        for w in 0..4usize {
            let st = store.clone();
            threads.push(std::thread::spawn(move || {
                for i in 0..200i64 {
                    let item = sample(
                        &format!("m_{}", (w + i as usize) % 8),
                        "prod",
                        &format!("tr-{w}-{i}"),
                        i as f64,
                        base + i * 10,
                    );
                    let _ = st.record(&[item], base + i * 10 + 100);
                }
            }));
        }
        {
            let st = store.clone();
            threads.push(std::thread::spawn(move || {
                for i in 0..80i64 {
                    let _ = st.query::<fn(usize, &str) -> bool>(
                        &[],
                        base,
                        base + 50_000,
                        32,
                        base + i * 20,
                    );
                }
            }));
        }
        {
            let st = store.clone();
            let d = dir.path().to_path_buf();
            threads.push(std::thread::spawn(move || {
                for i in 0..40usize {
                    let cap = if i % 2 == 0 { 16 } else { 128 };
                    let live = st.update_config(
                        &ExemplarConfig {
                            mode: ExemplarMode::Store,
                            max_entries: cap,
                            retention: Duration::from_secs(if i % 3 == 0 { 1 } else { 60 }),
                        },
                        base + 2_000 + (i as i64) * 20,
                    );
                    assert!(live <= cap);
                    let _ = st.persist(&d, base + 2_000 + (i as i64) * 20);
                }
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        assert!(store.len() <= store.config().max_entries);
    }

    #[test]
    fn exemplars_indexed_query_and_eviction_parity() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ExemplarConfig {
            mode: ExemplarMode::Store,
            max_entries: 4_000,
            retention: Duration::from_secs(300),
        };
        let store = ExemplarStore::new(cfg.clone());
        let base = 1_700_000_000_000i64;

        // Seed 3,000 series across 6 metrics, 20 services, 5 zones (some without optional label).
        let mut batch = Vec::with_capacity(3_000);
        for i in 0..3_000usize {
            let metric = format!("w7_metric_{}", i % 6);
            let svc = format!("svc-{:02}", i % 20);
            let pod = format!("pod-{i:05}");
            let mut sl = vec![
                (NAME.into(), metric),
                ("service".into(), svc),
                ("pod".into(), pod),
            ];
            if i % 3 == 0 {
                sl.push(("zone".into(), format!("z-{}", i % 5)));
            }
            batch.push(ExemplarInput {
                series_labels: sl,
                exemplar_labels: vec![("trace_id".into(), format!("tr-{i:05}"))],
                value: (i as f64) * 0.5,
                ts_ms: base + (i as i64) * 10,
            });
        }
        let out = store.record(&batch, base + 40_000).unwrap();
        assert_eq!(out.stored, 3_000);

        // Reference brute-force linear scan over inner.series for exact parity check.
        type SelSpec<'a> = (&'a [Matcher], fn(usize, &str) -> bool);
        let verify_selectors = |store: &ExemplarStore,
                                sels: &[SelSpec<'_>],
                                lo: i64,
                                hi: i64,
                                lim: usize,
                                now: i64| {
            let got = store.query(sels, lo, hi, lim, now).unwrap();
            let inner = store.inner.read();
            let cutoffs = inner.cutoffs(now);
            let mut expected = Vec::new();
            for bucket in inner.series.values() {
                let matched = sels.is_empty()
                    || sels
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
                    if let Some(entry) = inner.ring.get((seq - inner.head_seq) as usize)
                        && entry.ts_ms >= lo
                        && entry.ts_ms <= hi
                        && !Inner::is_expired(entry, cutoffs)
                    {
                        items.push(ExemplarItem {
                            labels: entry.exemplar_labels.iter().cloned().collect(),
                            value: entry.value,
                            ts_ms: entry.ts_ms,
                        });
                    }
                }
                if !items.is_empty() {
                    items.sort_by_key(|e| e.ts_ms);
                    expected.push(ExemplarSeries {
                        series_labels: (*bucket.labels).clone(),
                        exemplars: items,
                    });
                }
            }
            expected.sort_by(|a, b| a.series_labels.cmp(&b.series_labels));
            if lim > 0 {
                let mut rem = lim;
                expected.retain_mut(|s| {
                    if rem == 0 {
                        return false;
                    }
                    if s.exemplars.len() > rem {
                        s.exemplars.truncate(rem);
                    }
                    rem -= s.exemplars.len();
                    !s.exemplars.is_empty()
                });
            }
            assert_eq!(got, expected);
            // Also verify inverted index has zero stale series_ids.
            let live_sids: HashSet<u64> = inner.series.keys().copied().collect();
            for sids in inner.by_metric.values() {
                assert!(!sids.is_empty());
                assert!(sids.iter().all(|id| live_sids.contains(id)));
            }
            for vmap in inner.by_label.values() {
                assert!(!vmap.is_empty());
                for sids in vmap.values() {
                    assert!(!sids.is_empty());
                    assert!(sids.iter().all(|id| live_sids.contains(id)));
                }
            }
        };

        let now = base + 40_000;
        let m_eq = [
            Matcher {
                name: NAME.into(),
                op: 0,
                value: "w7_metric_2".into(),
            },
            Matcher {
                name: "service".into(),
                op: 0,
                value: "svc-04".into(),
            },
        ];
        let m_miss = [
            Matcher {
                name: NAME.into(),
                op: 0,
                value: "w7_metric_2".into(),
            },
            Matcher {
                name: "service".into(),
                op: 0,
                value: "svc-99".into(),
            },
        ];
        let m_empty_eq = [
            Matcher {
                name: NAME.into(),
                op: 0,
                value: "w7_metric_0".into(),
            },
            Matcher {
                name: "zone".into(),
                op: 0,
                value: String::new(),
            },
        ];
        let m_neq_empty = [Matcher {
            name: "zone".into(),
            op: 1,
            value: String::new(),
        }];
        let m_regex = [Matcher {
            name: "service".into(),
            op: 2,
            value: "svc-0[12]".into(),
        }];
        let m_neg = [
            Matcher {
                name: "service".into(),
                op: 1,
                value: "svc-00".into(),
            },
            Matcher {
                name: "zone".into(),
                op: 0,
                value: "z-1".into(),
            },
        ];
        let m_alt = [
            Matcher {
                name: NAME.into(),
                op: 0,
                value: "w7_metric_1".into(),
            },
            Matcher {
                name: "service".into(),
                op: 0,
                value: "svc-05".into(),
            },
        ];
        let no_re: fn(usize, &str) -> bool = |_, _| false;
        let svc_01_02: fn(usize, &str) -> bool = |_, v| v == "svc-01" || v == "svc-02";
        verify_selectors(&store, &[(&m_eq, no_re)], base, now, 0, now);
        verify_selectors(&store, &[(&m_miss, no_re)], base, now, 0, now);
        verify_selectors(&store, &[(&m_empty_eq, no_re)], base, now, 0, now);
        verify_selectors(&store, &[(&m_neq_empty, no_re)], base, now, 50, now);
        verify_selectors(&store, &[(&m_regex, svc_01_02)], base, now, 0, now);
        verify_selectors(&store, &[(&m_neg, no_re)], base, now, 0, now);
        // Multi-selector union + dedup.
        verify_selectors(
            &store,
            &[(&m_eq, no_re), (&m_alt, no_re)],
            base,
            now,
            0,
            now,
        );

        // Trigger FIFO ring eviction by overflowing max_entries, then verify index parity.
        let mut overflow = Vec::with_capacity(2_500);
        for i in 3_000..5_500usize {
            overflow.push(ExemplarInput {
                series_labels: vec![
                    (NAME.into(), format!("w7_metric_{}", i % 6)),
                    ("service".into(), format!("svc-{:02}", i % 20)),
                    ("pod".into(), format!("pod-{i:05}")),
                ],
                exemplar_labels: vec![("trace_id".into(), format!("tr-{i:05}"))],
                value: i as f64,
                ts_ms: base + (i as i64) * 10,
            });
        }
        store.record(&overflow, base + 60_000).unwrap();
        assert_eq!(store.len(), 4_000);
        verify_selectors(
            &store,
            &[(&m_eq, no_re)],
            base,
            base + 60_000,
            0,
            base + 60_000,
        );

        // Trigger compact via shrink + persist + reopen and re-verify index parity.
        assert!(store.persist(dir.path(), base + 60_000).unwrap());
        let reopened = ExemplarStore::open(dir.path(), &cfg, base + 61_000);
        verify_selectors(
            &reopened,
            &[(&m_eq, no_re)],
            base,
            base + 61_000,
            0,
            base + 61_000,
        );
        reopened.update_config(
            &ExemplarConfig {
                mode: ExemplarMode::Store,
                max_entries: 500,
                retention: Duration::from_secs(300),
            },
            base + 61_000,
        );
        assert_eq!(reopened.len(), 500);
        verify_selectors(
            &reopened,
            &[(&m_eq, no_re)],
            base,
            base + 61_000,
            0,
            base + 61_000,
        );
    }
}

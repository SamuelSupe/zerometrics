//! Isolated Remote Write v1/v2 fanout with Snappy/Zstd, symbol-table v2 encoding,
//! dynamic `X-Scope-OrgID` routing, dual-tier memory + `ZMSPOOL1` disk spool, mTLS, and retries.

use crate::config::{
    BasicAuthConfig, Compression, RemoteWriteConfig, RemoteWriteProtocol, TlsConfig,
    ensure_no_control_chars, sanitize_url,
};
use crate::model::{
    AgentBatch, Label, SeriesExemplar, SeriesHistogram, SeriesMetadata, SeriesSample, fingerprint,
    get_label, metric_name, normalize_labels,
};
use crate::relabel::CompiledRelabelConfig;
use crate::spool::{DiskSpool, DiskSpoolOptions, PushOutcome};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine as _;
use hashbrown::HashMap;
use parking_lot::Mutex;
use prost::Message as _;
use reqwest::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
const MAX_SECRET_FILE_BYTES: u64 = 64 * 1024;
const SECRET_CACHE_TTL: Duration = Duration::from_secs(5);
const SPOOL_ENVELOPE_VERSION: u8 = 1;
const CONTENT_TYPE_RW_V1: &str = "application/x-protobuf";
const CONTENT_TYPE_RW_V2: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
const RW_VERSION_HEADER: &str = "X-Prometheus-Remote-Write-Version";

static RING_PROVIDER_INIT: Once = Once::new();

fn ensure_ring_provider() {
    RING_PROVIDER_INIT.call_once(|| {
        #[allow(deprecated)]
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum WireProto {
    V1 = 1,
    V2 = 2,
}

impl WireProto {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::V1),
            2 => Some(Self::V2),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum WireComp {
    Snappy = 1,
    Zstd = 2,
}

impl WireComp {
    fn from_compression(c: Compression) -> Self {
        match c {
            Compression::Snappy => Self::Snappy,
            Compression::Zstd => Self::Zstd,
        }
    }

    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Snappy),
            2 => Some(Self::Zstd),
            _ => None,
        }
    }

    fn as_header(self) -> &'static str {
        match self {
            Self::Snappy => "snappy",
            Self::Zstd => "zstd",
        }
    }
}

/// Bit-exact protobuf `Sample` encoder preserving IEEE-754 `-0.0` (`0x8000_0000_0000_0000`)
/// and NaN payloads (proto3 `optional double` avoids skipping `-0.0 == 0.0`).
#[derive(Clone, PartialEq, prost::Message)]
struct WireSample {
    #[prost(optional, double, tag = "1")]
    value: Option<f64>,
    #[prost(int64, tag = "2")]
    timestamp: i64,
    #[prost(int64, tag = "3")]
    start_timestamp: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WireTimeSeries {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<zm_core::wire::Label>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<WireSample>,
    #[prost(message, repeated, tag = "3")]
    exemplars: Vec<zm_core::wire::Exemplar>,
    #[prost(message, repeated, tag = "4")]
    histograms: Vec<zm_core::wire::Histogram>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WireWriteRequest {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<WireTimeSeries>,
    #[prost(message, repeated, tag = "3")]
    metadata: Vec<zm_core::wire::MetricMetadata>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WireTimeSeriesV2 {
    #[prost(uint32, repeated, tag = "1")]
    labels_refs: Vec<u32>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<WireSample>,
    #[prost(message, repeated, tag = "3")]
    histograms: Vec<zm_core::wire::Histogram>,
    #[prost(message, repeated, tag = "4")]
    exemplars: Vec<zm_core::wire::ExemplarV2>,
    #[prost(message, optional, tag = "5")]
    metadata: Option<zm_core::wire::MetadataV2>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct WireWriteRequestV2 {
    #[prost(string, repeated, tag = "4")]
    symbols: Vec<String>,
    #[prost(message, repeated, tag = "5")]
    timeseries: Vec<WireTimeSeriesV2>,
}

#[inline]
fn encode_sample_exact(value: f64, timestamp: i64, start_timestamp: i64) -> WireSample {
    WireSample {
        // Emit whenever bit pattern is non-zero (preserves `-0.0` = 0x8000_0000_0000_0000 and NaN payloads).
        value: (value.to_bits() != 0).then_some(value),
        timestamp,
        start_timestamp,
    }
}

/// Encode an [`AgentBatch`] into uncompressed Prometheus Remote Write v1 protobuf (`WriteRequest`).
pub fn encode_rw_v1(
    batch: &AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    let mut series_map: HashMap<u64, usize> = HashMap::new();
    let mut timeseries: Vec<WireTimeSeries> = Vec::new();

    let get_or_insert =
        |labels: &[Label], map: &mut HashMap<u64, usize>, out: &mut Vec<WireTimeSeries>| -> usize {
            let fp = fingerprint(labels);
            if let Some(&idx) = map.get(&fp) {
                return idx;
            }
            let mut canon = labels.to_vec();
            normalize_labels(&mut canon);
            let idx = out.len();
            out.push(WireTimeSeries {
                labels: canon
                    .into_iter()
                    .map(|l| zm_core::wire::Label {
                        name: l.name,
                        value: l.value,
                    })
                    .collect(),
                samples: Vec::new(),
                exemplars: Vec::new(),
                histograms: Vec::new(),
            });
            map.insert(fp, idx);
            idx
        };

    for s in &batch.samples {
        let idx = get_or_insert(&s.labels, &mut series_map, &mut timeseries);
        timeseries[idx]
            .samples
            .push(encode_sample_exact(s.value, s.ts_ms, 0));
    }

    if send_histograms {
        for h in &batch.histograms {
            // Custom-bucket histograms (schema -53) require RW v2; skip cleanly in v1.
            if h.histogram.schema == -53 {
                continue;
            }
            let idx = get_or_insert(&h.labels, &mut series_map, &mut timeseries);
            timeseries[idx].histograms.push(h.histogram.clone());
        }
    }

    if send_exemplars {
        for e in &batch.exemplars {
            let idx = get_or_insert(&e.series_labels, &mut series_map, &mut timeseries);
            let mut ex_labels = e.exemplar_labels.clone();
            normalize_labels(&mut ex_labels);
            timeseries[idx].exemplars.push(zm_core::wire::Exemplar {
                labels: ex_labels
                    .into_iter()
                    .map(|l| zm_core::wire::Label {
                        name: l.name,
                        value: l.value,
                    })
                    .collect(),
                value: e.value,
                timestamp: e.ts_ms,
            });
        }
    }

    let metadata = if send_metadata {
        batch
            .metadata
            .iter()
            .map(|m| zm_core::wire::MetricMetadata {
                kind: m.kind,
                metric_family_name: m.metric_family.clone(),
                help: m.help.clone(),
                unit: m.unit.clone(),
            })
            .collect()
    } else {
        Vec::new()
    };

    let req = WireWriteRequest {
        timeseries,
        metadata,
    };
    req.encode_to_vec()
}

/// Encode an [`AgentBatch`] into uncompressed Prometheus Remote Write v2 protobuf (`WriteRequestV2`)
/// with a deduplicated `symbols` table (`symbols[0] == ""`).
pub fn encode_rw_v2(
    batch: &AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    let mut symbols: Vec<String> = vec![String::new()]; // Mandatory RW v2 invariant: symbols[0] == ""
    let mut sym_index: HashMap<String, u32> = HashMap::new();
    sym_index.insert(String::new(), 0);

    let intern = |s: &str, syms: &mut Vec<String>, idx_map: &mut HashMap<String, u32>| -> u32 {
        if s.is_empty() {
            return 0;
        }
        if let Some(&id) = idx_map.get(s) {
            return id;
        }
        let id = syms.len() as u32;
        let owned = s.to_owned();
        syms.push(owned.clone());
        idx_map.insert(owned, id);
        id
    };

    let mut meta_by_family: HashMap<&str, &SeriesMetadata> = HashMap::new();
    if send_metadata {
        for m in &batch.metadata {
            meta_by_family.insert(m.metric_family.as_str(), m);
        }
    }

    let mut series_map: HashMap<u64, usize> = HashMap::new();
    let mut timeseries: Vec<WireTimeSeriesV2> = Vec::new();

    let get_or_insert = |labels: &[Label],
                         map: &mut HashMap<u64, usize>,
                         out: &mut Vec<WireTimeSeriesV2>,
                         syms: &mut Vec<String>,
                         sym_idx: &mut HashMap<String, u32>|
     -> usize {
        let fp = fingerprint(labels);
        if let Some(&idx) = map.get(&fp) {
            return idx;
        }
        let mut canon = labels.to_vec();
        normalize_labels(&mut canon);
        let mut refs = Vec::with_capacity(canon.len() * 2);
        for l in &canon {
            refs.push(intern(&l.name, syms, sym_idx));
            refs.push(intern(&l.value, syms, sym_idx));
        }
        let metadata = if send_metadata {
            metric_name(&canon)
                .and_then(|mn| meta_by_family.get(mn).copied())
                .map(|m| zm_core::wire::MetadataV2 {
                    kind: m.kind,
                    help_ref: intern(&m.help, syms, sym_idx),
                    unit_ref: intern(&m.unit, syms, sym_idx),
                })
        } else {
            None
        };
        let idx = out.len();
        out.push(WireTimeSeriesV2 {
            labels_refs: refs,
            samples: Vec::new(),
            histograms: Vec::new(),
            exemplars: Vec::new(),
            metadata,
        });
        map.insert(fp, idx);
        idx
    };

    for s in &batch.samples {
        let idx = get_or_insert(
            &s.labels,
            &mut series_map,
            &mut timeseries,
            &mut symbols,
            &mut sym_index,
        );
        timeseries[idx]
            .samples
            .push(encode_sample_exact(s.value, s.ts_ms, s.start_ts_ms));
    }

    if send_histograms {
        for h in &batch.histograms {
            let idx = get_or_insert(
                &h.labels,
                &mut series_map,
                &mut timeseries,
                &mut symbols,
                &mut sym_index,
            );
            timeseries[idx].histograms.push(h.histogram.clone());
        }
    }

    if send_exemplars {
        for e in &batch.exemplars {
            let idx = get_or_insert(
                &e.series_labels,
                &mut series_map,
                &mut timeseries,
                &mut symbols,
                &mut sym_index,
            );
            let mut ex_labels = e.exemplar_labels.clone();
            normalize_labels(&mut ex_labels);
            let mut ex_refs = Vec::with_capacity(ex_labels.len() * 2);
            for l in &ex_labels {
                ex_refs.push(intern(&l.name, &mut symbols, &mut sym_index));
                ex_refs.push(intern(&l.value, &mut symbols, &mut sym_index));
            }
            timeseries[idx].exemplars.push(zm_core::wire::ExemplarV2 {
                labels_refs: ex_refs,
                value: e.value,
                timestamp: e.ts_ms,
            });
        }
    }

    let req = WireWriteRequestV2 {
        symbols,
        timeseries,
    };
    req.encode_to_vec()
}

/// Compress a protobuf payload using Snappy block compression or Zstd.
pub fn compress_payload(raw: &[u8], compression: Compression) -> Result<Vec<u8>> {
    match compression {
        Compression::Snappy => snap::raw::Encoder::new()
            .compress_vec(raw)
            .context("snappy compression failed"),
        Compression::Zstd => zstd::bulk::compress(raw, 3).context("zstd compression failed"),
    }
}

/// Decompress a Snappy or Zstd Remote Write payload with a strict decoded size cap.
pub fn decompress_payload(
    data: &[u8],
    compression: Compression,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    match compression {
        Compression::Snappy => {
            let decoded_len =
                snap::raw::decompress_len(data).context("invalid snappy frame header")?;
            ensure!(
                decoded_len <= max_bytes,
                "snappy payload decoded size {decoded_len} exceeds limit {max_bytes}"
            );
            snap::raw::Decoder::new()
                .decompress_vec(data)
                .context("snappy decompression failed")
        }
        Compression::Zstd => {
            zstd::bulk::decompress(data, max_bytes).context("zstd decompression failed")
        }
    }
}

/// Compact queued/spooled block carrying wire payload and metadata for zero-loss delivery.
#[derive(Debug, Clone)]
struct QueuedBlock {
    proto: WireProto,
    comp: WireComp,
    samples: u32,
    histograms: u32,
    exemplars: u32,
    tenant: Option<String>,
    payload: Vec<u8>,
}

impl QueuedBlock {
    fn encode_envelope(&self) -> Result<Vec<u8>> {
        let tenant_bytes = self.tenant.as_deref().unwrap_or("").as_bytes();
        ensure!(
            tenant_bytes.len() <= u16::MAX as usize,
            "tenant header exceeds u16::MAX bytes"
        );
        let total = 18 + tenant_bytes.len() + self.payload.len();
        let mut out = Vec::with_capacity(total);
        out.push(SPOOL_ENVELOPE_VERSION);
        out.push(self.proto as u8);
        out.push(self.comp as u8);
        out.push(0u8);
        out.extend_from_slice(&self.samples.to_le_bytes());
        out.extend_from_slice(&self.histograms.to_le_bytes());
        out.extend_from_slice(&self.exemplars.to_le_bytes());
        out.extend_from_slice(&(tenant_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(tenant_bytes);
        out.extend_from_slice(&self.payload);
        Ok(out)
    }

    fn decode_envelope(raw: &[u8]) -> Result<Self> {
        ensure!(raw.len() >= 18, "truncated spool envelope");
        ensure!(
            raw[0] == SPOOL_ENVELOPE_VERSION,
            "unsupported spool envelope version {}",
            raw[0]
        );
        let proto =
            WireProto::from_u8(raw[1]).context("invalid wire protocol in spool envelope")?;
        let comp = WireComp::from_u8(raw[2]).context("invalid compression in spool envelope")?;
        let samples = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let histograms = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
        let exemplars = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]);
        let tenant_len = u16::from_le_bytes([raw[16], raw[17]]) as usize;
        let payload_start = 18 + tenant_len;
        ensure!(
            raw.len() >= payload_start,
            "truncated tenant in spool envelope"
        );
        let tenant = if tenant_len == 0 {
            None
        } else {
            let s = std::str::from_utf8(&raw[18..payload_start])
                .context("non-UTF-8 tenant in spool envelope")?;
            Some(s.to_owned())
        };
        Ok(Self {
            proto,
            comp,
            samples,
            histograms,
            exemplars,
            tenant,
            payload: raw[payload_start..].to_vec(),
        })
    }

    /// Re-encode a block (used during `Auto` protocol/compression downgrade on HTTP 415 without dropping data).
    fn reencode(&self, new_proto: WireProto, new_comp: WireComp) -> Result<Self> {
        let old_comp = match self.comp {
            WireComp::Snappy => Compression::Snappy,
            WireComp::Zstd => Compression::Zstd,
        };
        let raw_proto = decompress_payload(&self.payload, old_comp, 64 * 1024 * 1024)?;
        let converted_proto = match (self.proto, new_proto) {
            (a, b) if a == b => raw_proto,
            (WireProto::V2, WireProto::V1) => convert_v2_to_v1_proto(&raw_proto)?,
            (WireProto::V1, WireProto::V2) => raw_proto, // Never upgrades V1 -> V2 mid-flight
            _ => unreachable!(),
        };
        let target_comp = match new_comp {
            WireComp::Snappy => Compression::Snappy,
            WireComp::Zstd => Compression::Zstd,
        };
        let compressed = compress_payload(&converted_proto, target_comp)?;
        Ok(Self {
            proto: new_proto,
            comp: new_comp,
            samples: self.samples,
            histograms: self.histograms,
            exemplars: self.exemplars,
            tenant: self.tenant.clone(),
            payload: compressed,
        })
    }
}

fn convert_v2_to_v1_proto(raw_v2: &[u8]) -> Result<Vec<u8>> {
    let req2 = WireWriteRequestV2::decode(raw_v2)
        .context("failed decoding WriteRequestV2 during auto-downgrade")?;
    let syms = &req2.symbols;
    let resolve = |idx: u32| -> String { syms.get(idx as usize).cloned().unwrap_or_default() };
    let mut timeseries = Vec::with_capacity(req2.timeseries.len());
    for ts2 in req2.timeseries {
        let mut labels = Vec::with_capacity(ts2.labels_refs.len() / 2);
        for pair in ts2.labels_refs.as_chunks::<2>().0 {
            labels.push(zm_core::wire::Label {
                name: resolve(pair[0]),
                value: resolve(pair[1]),
            });
        }
        let samples = ts2
            .samples
            .into_iter()
            .map(|mut s| {
                s.start_timestamp = 0;
                s
            })
            .collect();
        let histograms = ts2
            .histograms
            .into_iter()
            .filter(|h| h.schema != -53)
            .collect();
        let exemplars = ts2
            .exemplars
            .into_iter()
            .map(|ex| {
                let mut ex_labels = Vec::with_capacity(ex.labels_refs.len() / 2);
                for pair in ex.labels_refs.as_chunks::<2>().0 {
                    ex_labels.push(zm_core::wire::Label {
                        name: resolve(pair[0]),
                        value: resolve(pair[1]),
                    });
                }
                zm_core::wire::Exemplar {
                    labels: ex_labels,
                    value: ex.value,
                    timestamp: ex.timestamp,
                }
            })
            .collect();
        timeseries.push(WireTimeSeries {
            labels,
            samples,
            exemplars,
            histograms,
        });
    }
    Ok(WireWriteRequest {
        timeseries,
        metadata: Vec::new(),
    }
    .encode_to_vec())
}

/// Live observability snapshot for a single Remote Write destination.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteWriteStatus {
    pub name: String,
    pub url: String,
    pub protocol: String,
    pub compression: String,
    pub queues: usize,
    pub pending_inmemory_blocks: usize,
    pub spool_bytes: u64,
    pub spool_segments: usize,
    pub spool_pending_frames: u64,
    pub sent_samples: u64,
    pub sent_histograms: u64,
    pub sent_exemplars: u64,
    pub sent_bytes: u64,
    pub retries: u64,
    pub non_retryable_errors: u64,
    pub dropped_samples: u64,
    pub dropped_bytes: u64,
    pub last_error: Option<String>,
    pub last_success_ts_ms: Option<i64>,
}

struct CachedSecret {
    value: String,
    loaded_at: Instant,
}

struct AuthResolver {
    bearer_token: Option<String>,
    bearer_token_file: Option<PathBuf>,
    basic_auth: Option<BasicAuthConfig>,
    cache: Mutex<HashMap<PathBuf, CachedSecret>>,
}

impl AuthResolver {
    fn new(cfg: &RemoteWriteConfig) -> Self {
        Self {
            bearer_token: cfg.bearer_token.clone(),
            bearer_token_file: cfg.bearer_token_file.clone(),
            basic_auth: cfg.basic_auth.clone(),
            cache: Mutex::new(HashMap::new()),
        }
    }

    fn read_secret_cached(&self, path: &Path) -> Result<String> {
        {
            let cache = self.cache.lock();
            if let Some(entry) = cache.get(path)
                && entry.loaded_at.elapsed() < SECRET_CACHE_TTL
            {
                return Ok(entry.value.clone());
            }
        }
        let meta = std::fs::metadata(path)
            .map_err(|_| anyhow::anyhow!("failed to stat auth secret file"))?;
        ensure!(
            meta.len() <= MAX_SECRET_FILE_BYTES,
            "auth secret file exceeds {} bytes",
            MAX_SECRET_FILE_BYTES
        );
        let raw = std::fs::read_to_string(path)
            .map_err(|_| anyhow::anyhow!("failed to read auth secret file"))?;
        let trimmed = raw.trim().to_owned();
        ensure_no_control_chars(&trimmed, "auth secret")?;
        let mut cache = self.cache.lock();
        cache.insert(
            path.to_path_buf(),
            CachedSecret {
                value: trimmed.clone(),
                loaded_at: Instant::now(),
            },
        );
        Ok(trimmed)
    }

    fn authorization_header(&self) -> Result<Option<HeaderValue>> {
        if let Some(ref path) = self.bearer_token_file {
            let tok = self.read_secret_cached(path)?;
            let val = HeaderValue::from_str(&format!("Bearer {tok}"))
                .map_err(|_| anyhow::anyhow!("invalid bearer token header value"))?;
            return Ok(Some(val));
        }
        if let Some(ref tok) = self.bearer_token {
            let val = HeaderValue::from_str(&format!("Bearer {tok}"))
                .map_err(|_| anyhow::anyhow!("invalid bearer token header value"))?;
            return Ok(Some(val));
        }
        if let Some(ref ba) = self.basic_auth {
            let user = if let Some(ref uf) = ba.username_file {
                self.read_secret_cached(uf)?
            } else {
                ba.username.clone()
            };
            let pass = if let Some(ref pf) = ba.password_file {
                self.read_secret_cached(pf)?
            } else {
                ba.password.clone().unwrap_or_default()
            };
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            let val = HeaderValue::from_str(&format!("Basic {encoded}"))
                .map_err(|_| anyhow::anyhow!("invalid basic auth header value"))?;
            return Ok(Some(val));
        }
        Ok(None)
    }
}

struct TokenBucketRateLimiter {
    bytes_per_sec: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl TokenBucketRateLimiter {
    fn new(bytes_per_sec: u64, burst: u64) -> Self {
        let cap = burst.max(bytes_per_sec).max(1) as f64;
        Self {
            bytes_per_sec: bytes_per_sec.max(1) as f64,
            burst: cap,
            state: Mutex::new((cap, Instant::now())),
        }
    }

    async fn acquire(&self, bytes: usize) {
        let need = bytes as f64;
        loop {
            let wait = {
                let mut st = self.state.lock();
                let now = Instant::now();
                let elapsed = now.duration_since(st.1).as_secs_f64();
                st.0 = (st.0 + elapsed * self.bytes_per_sec).min(self.burst);
                st.1 = now;
                if st.0 >= need || need > self.burst && st.0 >= self.burst * 0.99 {
                    st.0 = (st.0 - need).max(0.0);
                    None
                } else {
                    let deficit = need.min(self.burst) - st.0;
                    Some(Duration::from_secs_f64(
                        (deficit / self.bytes_per_sec).max(0.001),
                    ))
                }
            };
            match wait {
                None => return,
                Some(d) => tokio::time::sleep(d).await,
            }
        }
    }
}

#[derive(Default)]
struct TargetMetrics {
    pending_inmemory_blocks: AtomicUsize,
    sent_samples: AtomicU64,
    sent_histograms: AtomicU64,
    sent_exemplars: AtomicU64,
    sent_bytes: AtomicU64,
    retries: AtomicU64,
    non_retryable_errors: AtomicU64,
    dropped_samples: AtomicU64,
    dropped_bytes: AtomicU64,
    last_success_ts_ms: AtomicI64,
    last_error: Mutex<Option<String>>,
}

impl TargetMetrics {
    fn set_error(&self, msg: String) {
        *self.last_error.lock() = Some(msg);
    }

    fn clear_error(&self) {
        *self.last_error.lock() = None;
    }
}

/// Optional tuning knobs for deterministic tests (e.g. faster backoff).
#[derive(Debug, Clone, Copy)]
pub struct RemoteWriteOptions {
    pub retry_min_backoff: Duration,
    pub retry_max_backoff: Duration,
    pub shutdown_grace: Duration,
}

impl Default for RemoteWriteOptions {
    fn default() -> Self {
        Self {
            retry_min_backoff: Duration::from_millis(100),
            retry_max_backoff: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(10),
        }
    }
}

struct TargetShared {
    name: String,
    url: String,
    sanitized_url: String,
    cfg: RemoteWriteConfig,
    opts: RemoteWriteOptions,
    relabel: CompiledRelabelConfig,
    client: reqwest::Client,
    static_headers: HeaderMap,
    auth: AuthResolver,
    rate_limiter: Option<TokenBucketRateLimiter>,
    spool: DiskSpool,
    metrics: TargetMetrics,
    active_proto: AtomicU8,
    active_comp: AtomicU8,
    shutdown: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
}

impl TargetShared {
    fn current_proto(&self) -> WireProto {
        WireProto::from_u8(self.active_proto.load(Ordering::Relaxed)).unwrap_or(WireProto::V1)
    }

    fn current_comp(&self) -> WireComp {
        WireComp::from_u8(self.active_comp.load(Ordering::Relaxed)).unwrap_or(WireComp::Snappy)
    }

    fn encode_batch(&self, tenant: Option<String>, batch: &AgentBatch) -> Result<QueuedBlock> {
        let proto = self.current_proto();
        let comp = self.current_comp();
        let raw = match proto {
            WireProto::V1 => encode_rw_v1(
                batch,
                self.cfg.send_exemplars,
                self.cfg.send_native_histograms,
                self.cfg.send_metadata,
            ),
            WireProto::V2 => encode_rw_v2(
                batch,
                self.cfg.send_exemplars,
                self.cfg.send_native_histograms,
                self.cfg.send_metadata,
            ),
        };
        let target_comp = match comp {
            WireComp::Snappy => Compression::Snappy,
            WireComp::Zstd => Compression::Zstd,
        };
        let payload = compress_payload(&raw, target_comp)?;
        Ok(QueuedBlock {
            proto,
            comp,
            samples: batch.samples.len().min(u32::MAX as usize) as u32,
            histograms: batch.histograms.len().min(u32::MAX as usize) as u32,
            exemplars: batch.exemplars.len().min(u32::MAX as usize) as u32,
            tenant,
            payload,
        })
    }

    fn spill_to_spool(&self, block: &QueuedBlock) {
        match block.encode_envelope() {
            Ok(env) => match self.spool.push(&env) {
                Ok(PushOutcome::Stored) => {}
                Ok(PushOutcome::DroppedOverQuota) => {
                    self.metrics
                        .dropped_samples
                        .fetch_add(u64::from(block.samples), Ordering::Relaxed);
                    self.metrics
                        .dropped_bytes
                        .fetch_add(block.payload.len() as u64, Ordering::Relaxed);
                }
                Err(err) => {
                    self.metrics
                        .dropped_samples
                        .fetch_add(u64::from(block.samples), Ordering::Relaxed);
                    self.metrics
                        .dropped_bytes
                        .fetch_add(block.payload.len() as u64, Ordering::Relaxed);
                    self.metrics.set_error(format!("spool write error: {err}"));
                }
            },
            Err(err) => {
                self.metrics
                    .dropped_samples
                    .fetch_add(u64::from(block.samples), Ordering::Relaxed);
                self.metrics.set_error(format!("spool encode error: {err}"));
            }
        }
    }

    fn status(&self) -> RemoteWriteStatus {
        let sp = self.spool.stats();
        let last_ok = self.metrics.last_success_ts_ms.load(Ordering::Relaxed);
        let proto_str = match self.current_proto() {
            WireProto::V1 => "v1",
            WireProto::V2 => "v2",
        };
        let comp_str = self.current_comp().as_header();
        RemoteWriteStatus {
            name: self.name.clone(),
            url: self.sanitized_url.clone(),
            protocol: proto_str.to_owned(),
            compression: comp_str.to_owned(),
            queues: self.cfg.queues,
            pending_inmemory_blocks: self.metrics.pending_inmemory_blocks.load(Ordering::Relaxed),
            spool_bytes: sp.disk_bytes,
            spool_segments: sp.segment_count,
            spool_pending_frames: sp.pending_frames,
            sent_samples: self.metrics.sent_samples.load(Ordering::Relaxed),
            sent_histograms: self.metrics.sent_histograms.load(Ordering::Relaxed),
            sent_exemplars: self.metrics.sent_exemplars.load(Ordering::Relaxed),
            sent_bytes: self.metrics.sent_bytes.load(Ordering::Relaxed),
            retries: self.metrics.retries.load(Ordering::Relaxed),
            non_retryable_errors: self.metrics.non_retryable_errors.load(Ordering::Relaxed),
            dropped_samples: self.metrics.dropped_samples.load(Ordering::Relaxed),
            dropped_bytes: self
                .metrics
                .dropped_bytes
                .load(Ordering::Relaxed)
                .saturating_add(sp.dropped_bytes),
            last_error: self.metrics.last_error.lock().clone(),
            last_success_ts_ms: (last_ok > 0).then_some(last_ok),
        }
    }
}

enum SendOutcome {
    Success,
    Retryable {
        retry_after: Option<Duration>,
        reason: String,
    },
    DowngradeAndRetry(QueuedBlock),
    NonRetryable(String),
}

struct PendingBuffers {
    by_tenant: BTreeMap<Option<String>, AgentBatch>,
}

/// An isolated Remote Write destination worker pool with its own relabeling, batching,
/// bounded memory queue, `ZMSPOOL1` disk spool, and concurrent HTTP senders.
pub struct RemoteWriteTarget {
    shared: Arc<TargetShared>,
    buffers: Arc<Mutex<PendingBuffers>>,
    mem_tx: mpsc::Sender<QueuedBlock>,
    flush_task: Mutex<Option<JoinHandle<()>>>,
    sender_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl RemoteWriteTarget {
    pub fn start(
        index: usize,
        cfg: RemoteWriteConfig,
        spool_root: &Path,
        opts: RemoteWriteOptions,
    ) -> Result<Arc<Self>> {
        let relabel = CompiledRelabelConfig::compile(&cfg.write_relabel_configs)?;
        let client = build_http_client(&cfg)?;
        let static_headers = build_static_headers(&cfg)?;
        let auth = AuthResolver::new(&cfg);
        let rate_limiter = cfg
            .rate_limit_bytes_per_sec
            .filter(|&bps| bps > 0)
            .map(|bps| TokenBucketRateLimiter::new(bps, cfg.max_block_bytes));

        let url_hash = xxh3_64(cfg.url.as_bytes());
        let target_spool_dir = spool_root.join(format!("rw-{index:02}-{url_hash:016x}"));
        let spool = DiskSpool::open_with_options(
            &target_spool_dir,
            DiskSpoolOptions {
                max_disk_usage: cfg.max_disk_usage,
                drop_on_full: cfg.drop_on_full,
                ..Default::default()
            },
        )
        .with_context(|| {
            format!(
                "failed to open spool for remote_write[{index}] ({})",
                sanitize_url(&cfg.url)
            )
        })?;

        let init_proto = match cfg.protocol {
            RemoteWriteProtocol::V1 => WireProto::V1,
            RemoteWriteProtocol::V2 | RemoteWriteProtocol::Auto => WireProto::V2,
        };
        let init_comp = WireComp::from_compression(cfg.effective_compression());
        let sanitized_url = sanitize_url(&cfg.url);
        let name = cfg.name.clone().unwrap_or_else(|| format!("rw-{index}"));

        let (shutdown_tx, _) = watch::channel(false);
        let shared = Arc::new(TargetShared {
            name,
            url: cfg.url.clone(),
            sanitized_url,
            cfg: cfg.clone(),
            opts,
            relabel,
            client,
            static_headers,
            auth,
            rate_limiter,
            spool,
            metrics: TargetMetrics::default(),
            active_proto: AtomicU8::new(init_proto as u8),
            active_comp: AtomicU8::new(init_comp as u8),
            shutdown: AtomicBool::new(false),
            shutdown_tx,
        });

        let buffers = Arc::new(Mutex::new(PendingBuffers {
            by_tenant: BTreeMap::new(),
        }));
        let (mem_tx, mem_rx) = mpsc::channel::<QueuedBlock>(cfg.max_inmemory_blocks.max(1));
        let mem_rx = Arc::new(tokio::sync::Mutex::new(mem_rx));

        // Periodic flush timer draining partial per-tenant batch buffers.
        let flush_shared = Arc::clone(&shared);
        let flush_buffers = Arc::clone(&buffers);
        let flush_tx = mem_tx.clone();
        let flush_interval = cfg.flush_interval;
        let mut flush_shutdown_rx = shared.shutdown_tx.subscribe();
        let flush_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(flush_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                if *flush_shutdown_rx.borrow() {
                    flush_pending_buffers(&flush_shared, &flush_buffers, &flush_tx);
                    break;
                }
                tokio::select! {
                    biased;
                    _ = wait_shutdown(&mut flush_shutdown_rx) => {
                        flush_pending_buffers(&flush_shared, &flush_buffers, &flush_tx);
                        break;
                    }
                    _ = interval.tick() => {
                        flush_pending_buffers(&flush_shared, &flush_buffers, &flush_tx);
                    }
                }
            }
        });

        // Concurrent HTTP sender workers draining memory queue & disk spool.
        let mut sender_tasks = Vec::with_capacity(cfg.queues);
        for _ in 0..cfg.queues {
            let w_shared = Arc::clone(&shared);
            let w_rx = Arc::clone(&mem_rx);
            let w_shutdown_rx = shared.shutdown_tx.subscribe();
            sender_tasks.push(tokio::spawn(async move {
                sender_worker_loop(w_shared, w_rx, w_shutdown_rx).await;
            }));
        }

        Ok(Arc::new(Self {
            shared,
            buffers,
            mem_tx,
            flush_task: Mutex::new(Some(flush_task)),
            sender_tasks: Mutex::new(sender_tasks),
        }))
    }

    /// Push a batch into this target (non-blocking: applies `write_relabel_configs`,
    /// splits by `tenant_label`, batches, and enqueues to memory or spills to `ZMSPOOL1`).
    pub fn push(&self, batch: &AgentBatch) {
        if batch.is_empty() || self.shared.shutdown.load(Ordering::Relaxed) {
            return;
        }
        let tenant_label = self.shared.cfg.tenant_label.as_deref();
        let relabel = &self.shared.relabel;

        let mut ready_blocks: Vec<(Option<String>, AgentBatch)> = Vec::new();
        {
            let mut bufs = self.buffers.lock();

            for s in &batch.samples {
                let mut labels = s.labels.clone();
                if !relabel.is_empty() && !relabel.apply(&mut labels) {
                    continue;
                }
                let tenant = extract_tenant(&labels, tenant_label);
                let acc = bufs.by_tenant.entry(tenant.clone()).or_default();
                acc.samples.push(SeriesSample {
                    labels,
                    value: s.value,
                    ts_ms: s.ts_ms,
                    start_ts_ms: s.start_ts_ms,
                });
                if should_flush_batch(acc, &self.shared.cfg) {
                    let full = std::mem::take(acc);
                    ready_blocks.push((tenant, full));
                }
            }

            if self.shared.cfg.send_native_histograms {
                for h in &batch.histograms {
                    let mut labels = h.labels.clone();
                    if !relabel.is_empty() && !relabel.apply(&mut labels) {
                        continue;
                    }
                    let tenant = extract_tenant(&labels, tenant_label);
                    let acc = bufs.by_tenant.entry(tenant.clone()).or_default();
                    acc.histograms.push(SeriesHistogram {
                        labels,
                        histogram: h.histogram.clone(),
                    });
                    if should_flush_batch(acc, &self.shared.cfg) {
                        let full = std::mem::take(acc);
                        ready_blocks.push((tenant, full));
                    }
                }
            }

            if self.shared.cfg.send_exemplars {
                for e in &batch.exemplars {
                    let mut labels = e.series_labels.clone();
                    if !relabel.is_empty() && !relabel.apply(&mut labels) {
                        continue;
                    }
                    let tenant = extract_tenant(&labels, tenant_label);
                    let acc = bufs.by_tenant.entry(tenant.clone()).or_default();
                    acc.exemplars.push(SeriesExemplar {
                        series_labels: labels,
                        exemplar_labels: e.exemplar_labels.clone(),
                        value: e.value,
                        ts_ms: e.ts_ms,
                    });
                    if should_flush_batch(acc, &self.shared.cfg) {
                        let full = std::mem::take(acc);
                        ready_blocks.push((tenant, full));
                    }
                }
            }

            if self.shared.cfg.send_metadata && !batch.metadata.is_empty() {
                if bufs.by_tenant.is_empty() {
                    bufs.by_tenant
                        .entry(None)
                        .or_default()
                        .metadata
                        .extend(batch.metadata.iter().cloned());
                } else {
                    for acc in bufs.by_tenant.values_mut() {
                        acc.metadata.extend(batch.metadata.iter().cloned());
                    }
                }
            }
        }

        for (tenant, full_batch) in ready_blocks {
            enqueue_or_spill(&self.shared, &self.mem_tx, tenant, full_batch);
        }
    }

    /// Immediately flush any buffered partial blocks into the dispatch queue / spool.
    pub fn flush(&self) {
        flush_pending_buffers(&self.shared, &self.buffers, &self.mem_tx);
    }

    /// Return a live observability snapshot for this target.
    pub fn status(&self) -> RemoteWriteStatus {
        self.shared.status()
    }

    /// Gracefully flush buffered data, wait up to `shutdown_grace` for inflight sends,
    /// and persist any undelivered memory blocks into `ZMSPOOL1` before exiting.
    pub async fn shutdown(&self) {
        self.shared.shutdown.store(true, Ordering::Release);
        flush_pending_buffers(&self.shared, &self.buffers, &self.mem_tx);
        let _ = self.shared.shutdown_tx.send(true);

        let flush_handle = self.flush_task.lock().take();
        if let Some(h) = flush_handle {
            let _ = h.await;
        }
        let tasks = std::mem::take(&mut *self.sender_tasks.lock());
        let grace = self.shared.opts.shutdown_grace;
        let _ = tokio::time::timeout(grace, async {
            for t in tasks {
                let _ = t.await;
            }
        })
        .await;
        self.shared.spool.close();
        let _ = self.shared.spool.sync();
    }
}

/// Manages a fanout of completely isolated [`RemoteWriteTarget`] workers (one per URL).
pub struct RemoteWriteFanout {
    targets: Vec<Arc<RemoteWriteTarget>>,
}

impl RemoteWriteFanout {
    pub fn new(configs: &[RemoteWriteConfig], spool_root: &Path) -> Result<Self> {
        Self::with_options(configs, spool_root, RemoteWriteOptions::default())
    }

    pub fn with_options(
        configs: &[RemoteWriteConfig],
        spool_root: &Path,
        opts: RemoteWriteOptions,
    ) -> Result<Self> {
        let mut targets = Vec::with_capacity(configs.len());
        for (idx, cfg) in configs.iter().enumerate() {
            targets.push(RemoteWriteTarget::start(
                idx,
                cfg.clone(),
                spool_root,
                opts,
            )?);
        }
        Ok(Self { targets })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.targets.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.targets.len()
    }

    /// Fan out a batch to every isolated Remote Write destination without blocking.
    pub fn push(&self, batch: &AgentBatch) {
        if batch.is_empty() {
            return;
        }
        for target in &self.targets {
            target.push(batch);
        }
    }

    /// Flush all targets' partial buffers immediately.
    pub fn flush(&self) {
        for target in &self.targets {
            target.flush();
        }
    }

    /// Return live status snapshots for all configured Remote Write targets.
    pub fn statuses(&self) -> Vec<RemoteWriteStatus> {
        self.targets.iter().map(|t| t.status()).collect()
    }

    /// Gracefully flush and shut down all targets.
    pub async fn shutdown(&self) {
        for target in &self.targets {
            target.shutdown().await;
        }
    }
}

fn should_flush_batch(batch: &AgentBatch, cfg: &RemoteWriteConfig) -> bool {
    batch.observation_count() >= cfg.max_block_samples
        || (batch.estimate_bytes() as u64) >= cfg.max_block_bytes
}

fn extract_tenant(labels: &[Label], tenant_label: Option<&str>) -> Option<String> {
    let key = tenant_label?;
    let val = get_label(labels, key)?;
    if val.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(val.to_owned())
}

fn flush_pending_buffers(
    shared: &Arc<TargetShared>,
    buffers: &Arc<Mutex<PendingBuffers>>,
    mem_tx: &mpsc::Sender<QueuedBlock>,
) {
    let drained: Vec<(Option<String>, AgentBatch)> = {
        let mut guard = buffers.lock();
        std::mem::take(&mut guard.by_tenant)
            .into_iter()
            .filter(|(_, b)| !b.is_empty())
            .collect()
    };
    for (tenant, batch) in drained {
        enqueue_or_spill(shared, mem_tx, tenant, batch);
    }
}

fn enqueue_or_spill(
    shared: &Arc<TargetShared>,
    mem_tx: &mpsc::Sender<QueuedBlock>,
    tenant: Option<String>,
    batch: AgentBatch,
) {
    if batch.is_empty() {
        return;
    }
    let block = match shared.encode_batch(tenant, &batch) {
        Ok(b) => b,
        Err(err) => {
            shared
                .metrics
                .dropped_samples
                .fetch_add(batch.samples.len() as u64, Ordering::Relaxed);
            shared.metrics.set_error(format!("encode failed: {err}"));
            return;
        }
    };

    // If spool already has backlog, preserve FIFO order by spilling directly to spool.
    if shared.spool.stats().pending_frames > 0 {
        shared.spill_to_spool(&block);
        return;
    }

    match mem_tx.try_send(block) {
        Ok(()) => {
            shared
                .metrics
                .pending_inmemory_blocks
                .fetch_add(1, Ordering::Relaxed);
        }
        Err(mpsc::error::TrySendError::Full(blk)) | Err(mpsc::error::TrySendError::Closed(blk)) => {
            shared.spill_to_spool(&blk);
        }
    }
}

async fn sender_worker_loop(
    shared: Arc<TargetShared>,
    mem_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<QueuedBlock>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = Duration::ZERO;
    loop {
        if *shutdown_rx.borrow() {
            let mut rx = mem_rx.lock().await;
            while let Ok(rem) = rx.try_recv() {
                shared
                    .metrics
                    .pending_inmemory_blocks
                    .fetch_sub(1, Ordering::Relaxed);
                shared.spill_to_spool(&rem);
            }
            break;
        }

        // Prefer draining disk spool FIFO first so backlog recovers in order.
        match shared.spool.pop() {
            Ok(Some(spool_item)) => {
                let block = match QueuedBlock::decode_envelope(spool_item.payload()) {
                    Ok(b) => b,
                    Err(err) => {
                        shared
                            .metrics
                            .set_error(format!("corrupt spool envelope skipped: {err}"));
                        spool_item.ack();
                        continue;
                    }
                };
                match deliver_with_downgrade(&shared, block).await.0 {
                    SendOutcome::Success => {
                        spool_item.ack();
                        backoff = Duration::ZERO;
                    }
                    SendOutcome::NonRetryable(msg) => {
                        shared
                            .metrics
                            .non_retryable_errors
                            .fetch_add(1, Ordering::Relaxed);
                        shared.metrics.set_error(msg);
                        spool_item.ack();
                        backoff = Duration::ZERO;
                    }
                    SendOutcome::Retryable {
                        retry_after,
                        reason,
                    } => {
                        shared.metrics.retries.fetch_add(1, Ordering::Relaxed);
                        shared.metrics.set_error(reason);
                        spool_item.nack();
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        backoff = next_backoff(backoff, retry_after, &shared.opts);
                        sleep_or_shutdown(&mut shutdown_rx, backoff).await;
                    }
                    SendOutcome::DowngradeAndRetry(_) => {
                        spool_item.nack();
                    }
                }
                continue;
            }
            Ok(None) => {}
            Err(err) => {
                shared.metrics.set_error(format!("spool read error: {err}"));
            }
        }

        // Next try receiving from the fast in-memory channel.
        let maybe_block = {
            let mut rx = mem_rx.lock().await;
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => {
                    while let Ok(rem) = rx.try_recv() {
                        shared
                            .metrics
                            .pending_inmemory_blocks
                            .fetch_sub(1, Ordering::Relaxed);
                        shared.spill_to_spool(&rem);
                    }
                    break;
                }
                blk = rx.recv() => blk,
                _ = tokio::time::sleep(Duration::from_millis(25)) => {
                    continue;
                }
            }
        };

        let Some(block) = maybe_block else {
            break;
        };
        shared
            .metrics
            .pending_inmemory_blocks
            .fetch_sub(1, Ordering::Relaxed);

        if *shutdown_rx.borrow() {
            shared.spill_to_spool(&block);
            continue;
        }

        match deliver_with_downgrade(&shared, block).await {
            (SendOutcome::Success, _) => {
                backoff = Duration::ZERO;
            }
            (SendOutcome::NonRetryable(msg), _) => {
                shared
                    .metrics
                    .non_retryable_errors
                    .fetch_add(1, Ordering::Relaxed);
                shared.metrics.set_error(msg);
                backoff = Duration::ZERO;
            }
            (
                SendOutcome::Retryable {
                    retry_after,
                    reason,
                },
                latest_block,
            ) => {
                shared.metrics.retries.fetch_add(1, Ordering::Relaxed);
                shared.metrics.set_error(reason);
                // Persist failed in-memory block into ZMSPOOL1 immediately for crash safety!
                shared.spill_to_spool(&latest_block);
                if *shutdown_rx.borrow() {
                    break;
                }
                backoff = next_backoff(backoff, retry_after, &shared.opts);
                sleep_or_shutdown(&mut shutdown_rx, backoff).await;
            }
            (SendOutcome::DowngradeAndRetry(_), latest_block) => {
                shared.spill_to_spool(&latest_block);
            }
        }
    }
}

async fn deliver_with_downgrade(
    shared: &TargetShared,
    mut block: QueuedBlock,
) -> (SendOutcome, QueuedBlock) {
    // At most two downgrades per block: Zstd -> Snappy, then (in Auto mode) V2 -> V1.
    for _ in 0..3 {
        match deliver_block(shared, block.clone()).await {
            SendOutcome::DowngradeAndRetry(reencoded) => {
                block = reencoded;
            }
            outcome => return (outcome, block),
        }
    }
    (
        SendOutcome::Retryable {
            retry_after: None,
            reason: format!(
                "downgrade retry limit exceeded for {}",
                shared.sanitized_url
            ),
        },
        block,
    )
}

async fn deliver_block(shared: &TargetShared, block: QueuedBlock) -> SendOutcome {
    if let Some(ref rl) = shared.rate_limiter {
        rl.acquire(block.payload.len()).await;
    }

    let mut headers = shared.static_headers.clone();
    match block.proto {
        WireProto::V1 => {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_RW_V1));
            headers.insert(
                HeaderName::from_static("x-prometheus-remote-write-version"),
                HeaderValue::from_static("0.1.0"),
            );
        }
        WireProto::V2 => {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_RW_V2));
            headers.insert(
                HeaderName::from_static("x-prometheus-remote-write-version"),
                HeaderValue::from_static("2.0.0"),
            );
        }
    }
    headers.insert(
        CONTENT_ENCODING,
        HeaderValue::from_static(block.comp.as_header()),
    );
    if let Some(ref tenant) = block.tenant
        && let Ok(hv) = HeaderValue::from_str(tenant)
    {
        headers.insert(HeaderName::from_static("x-scope-orgid"), hv);
    }
    match shared.auth.authorization_header() {
        Ok(Some(auth_hv)) => {
            headers.insert(AUTHORIZATION, auth_hv);
        }
        Ok(None) => {}
        Err(err) => {
            return SendOutcome::Retryable {
                retry_after: None,
                reason: format!("auth header resolution failed: {err}"),
            };
        }
    }

    let payload_len = block.payload.len() as u64;
    let resp = match shared
        .client
        .post(&shared.url)
        .headers(headers)
        .body(block.payload.clone())
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => {
            return SendOutcome::Retryable {
                retry_after: None,
                reason: format!(
                    "network error sending to {}: {}",
                    shared.sanitized_url,
                    sanitize_reqwest_err(&err)
                ),
            };
        }
    };

    let status = resp.status();
    if status.is_success() {
        shared
            .metrics
            .sent_samples
            .fetch_add(u64::from(block.samples), Ordering::Relaxed);
        shared
            .metrics
            .sent_histograms
            .fetch_add(u64::from(block.histograms), Ordering::Relaxed);
        shared
            .metrics
            .sent_exemplars
            .fetch_add(u64::from(block.exemplars), Ordering::Relaxed);
        shared
            .metrics
            .sent_bytes
            .fetch_add(payload_len, Ordering::Relaxed);
        shared
            .metrics
            .last_success_ts_ms
            .store(now_ms(), Ordering::Relaxed);
        shared.metrics.clear_error();
        return SendOutcome::Success;
    }

    let retry_after = parse_retry_after(resp.headers());
    let body_snippet = read_bounded_error_body(resp).await;

    // Protocol/compression negotiation fallback on 415 Unsupported Media Type:
    // - Always downgrade Zstd -> Snappy on 415 (whether protocol is Auto, V2, or V1) so
    //   explicit V2/V1 + Zstd targets cleanly interoperate with Snappy-only receivers
    //   without dropping samples.
    // - Additionally downgrade V2 -> V1 when protocol is Auto.
    if status.as_u16() == 415 {
        if block.comp == WireComp::Zstd {
            shared
                .active_comp
                .store(WireComp::Snappy as u8, Ordering::Relaxed);
            if let Ok(reencoded) = block.reencode(block.proto, WireComp::Snappy) {
                return SendOutcome::DowngradeAndRetry(reencoded);
            }
        } else if block.proto == WireProto::V2 && shared.cfg.protocol == RemoteWriteProtocol::Auto {
            shared
                .active_proto
                .store(WireProto::V1 as u8, Ordering::Relaxed);
            shared
                .active_comp
                .store(WireComp::Snappy as u8, Ordering::Relaxed);
            if let Ok(reencoded) = block.reencode(WireProto::V1, WireComp::Snappy) {
                return SendOutcome::DowngradeAndRetry(reencoded);
            }
        }
    }

    let code = status.as_u16();
    if code == 429 || (500..=599).contains(&code) {
        return SendOutcome::Retryable {
            retry_after,
            reason: format!("HTTP {code} from {}: {body_snippet}", shared.sanitized_url),
        };
    }

    // Non-retryable 4xx: drop block and record structured counters.
    shared
        .metrics
        .dropped_samples
        .fetch_add(u64::from(block.samples), Ordering::Relaxed);
    shared
        .metrics
        .dropped_bytes
        .fetch_add(payload_len, Ordering::Relaxed);
    SendOutcome::NonRetryable(format!(
        "non-retryable HTTP {code} from {}: {body_snippet}",
        shared.sanitized_url
    ))
}

async fn read_bounded_error_body(mut resp: reqwest::Response) -> String {
    let mut buf = Vec::new();
    while buf.len() < MAX_ERROR_BODY_BYTES {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let take = (MAX_ERROR_BODY_BYTES - buf.len()).min(chunk.len());
                buf.extend_from_slice(&chunk[..take]);
                if take < chunk.len() {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf)
        .trim()
        .chars()
        .take(512)
        .collect()
}

fn sanitize_reqwest_err(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "request timed out".to_owned()
    } else if err.is_connect() {
        "connection failed".to_owned()
    } else if err.is_request() {
        "request transmission error".to_owned()
    } else {
        "http client error".to_owned()
    }
}

fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    let secs = raw.parse::<u64>().ok()?;
    Some(Duration::from_secs(secs.min(300)))
}

fn next_backoff(
    current: Duration,
    retry_after: Option<Duration>,
    opts: &RemoteWriteOptions,
) -> Duration {
    let exp = if current.is_zero() {
        opts.retry_min_backoff
    } else {
        current.saturating_mul(2).min(opts.retry_max_backoff)
    };
    match retry_after {
        Some(ra) => ra.max(opts.retry_min_backoff).min(opts.retry_max_backoff),
        None => exp,
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

async fn sleep_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>, d: Duration) {
    if *shutdown_rx.borrow() {
        return;
    }
    tokio::select! {
        biased;
        _ = wait_shutdown(shutdown_rx) => {}
        _ = tokio::time::sleep(d) => {}
    }
}

fn build_static_headers(cfg: &RemoteWriteConfig) -> Result<HeaderMap> {
    let mut map = HeaderMap::new();
    for (k, v) in &cfg.headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .with_context(|| format!("invalid remote_write header name {k:?}"))?;
        let val = HeaderValue::from_str(v)
            .with_context(|| format!("invalid remote_write header value for {k:?}"))?;
        map.insert(name, val);
    }
    let _ = RW_VERSION_HEADER;
    Ok(map)
}

fn build_http_client(cfg: &RemoteWriteConfig) -> Result<reqwest::Client> {
    ensure_ring_provider();
    let mut builder = reqwest::Client::builder()
        .timeout(cfg.remote_timeout)
        .tls_backend_rustls()
        .user_agent(concat!("zeroagent/", env!("CARGO_PKG_VERSION")));

    if let Some(ref tls) = cfg.tls_config {
        builder = apply_tls_config(builder, tls)?;
    }

    builder
        .build()
        .context("failed to build remote_write HTTP client")
}

fn apply_tls_config(
    mut builder: reqwest::ClientBuilder,
    tls: &TlsConfig,
) -> Result<reqwest::ClientBuilder> {
    if let Some(ref ca_path) = tls.ca_file {
        let pem = std::fs::read(ca_path).context("failed to read tls_config.ca_file")?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .context("failed to parse CA certificates from tls_config.ca_file")?;
        builder = builder.tls_certs_merge(certs);
    }
    if let (Some(cert_path), Some(key_path)) = (&tls.cert_file, &tls.key_file) {
        let mut combined =
            std::fs::read(cert_path).context("failed to read tls_config.cert_file")?;
        if !combined.ends_with(b"\n") {
            combined.push(b'\n');
        }
        let key_bytes = std::fs::read(key_path).context("failed to read tls_config.key_file")?;
        combined.extend_from_slice(&key_bytes);
        let id = reqwest::Identity::from_pem(&combined)
            .context("failed to parse client identity from tls_config cert_file + key_file")?;
        builder = builder.identity(id);
    }
    if tls.insecure_skip_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    if let Some(ref mv) = tls.min_version {
        let ver = match mv.trim().to_ascii_uppercase().as_str() {
            "TLS12" | "TLS1.2" => reqwest::tls::Version::TLS_1_2,
            "TLS13" | "TLS1.3" => reqwest::tls::Version::TLS_1_3,
            other => bail!("unsupported tls_config.min_version {other:?}"),
        };
        builder = builder.min_tls_version(ver);
    }
    Ok(builder)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::STALE_NAN;
    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::routing::post;
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    #[test]
    fn rw_v1_and_v2_roundtrip_bit_exact_and_symbol_dedup() {
        let mut batch = AgentBatch::new();
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("job", "api"),
                Label::new("__name__", "http_requests_total"),
                Label::new("status", "200"),
            ],
            value: -0.0,
            ts_ms: 1000,
            start_ts_ms: 500,
        });
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("job", "api"),
                Label::new("status", "200"),
            ],
            value: STALE_NAN,
            ts_ms: 2000,
            start_ts_ms: 500,
        });
        batch.histograms.push(SeriesHistogram {
            labels: vec![
                Label::new("__name__", "req_dur_seconds"),
                Label::new("job", "api"),
            ],
            histogram: zm_core::wire::Histogram {
                count: Some(zm_core::wire::Count::Int(10)),
                sum: 42.5,
                schema: 3,
                zero_threshold: 0.001,
                zero_count: Some(zm_core::wire::ZeroCount::Int(1)),
                timestamp: 2000,
                start_timestamp: 500,
                ..Default::default()
            },
        });
        batch.exemplars.push(SeriesExemplar {
            series_labels: vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("job", "api"),
                Label::new("status", "200"),
            ],
            exemplar_labels: vec![Label::new("trace_id", "abc123")],
            value: 0.123,
            ts_ms: 2000,
        });
        batch.metadata.push(SeriesMetadata {
            metric_family: "http_requests_total".into(),
            kind: 1,
            help: "Total HTTP requests".into(),
            unit: "requests".into(),
        });

        // RW v1 + Snappy roundtrip
        let raw_v1 = encode_rw_v1(&batch, true, true, true);
        let compressed_v1 = compress_payload(&raw_v1, Compression::Snappy).unwrap();
        let decompressed_v1 =
            decompress_payload(&compressed_v1, Compression::Snappy, 1024 * 1024).unwrap();
        let decoded_v1 = zm_core::wire::WriteRequest::decode(decompressed_v1.as_slice()).unwrap();
        assert_eq!(decoded_v1.timeseries.len(), 2);
        assert_eq!(decoded_v1.metadata.len(), 1);
        let http_ts = decoded_v1
            .timeseries
            .iter()
            .find(|t| t.samples.len() == 2)
            .unwrap();
        assert_eq!(http_ts.samples[0].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(http_ts.samples[1].value.to_bits(), STALE_NAN.to_bits());
        assert_eq!(http_ts.exemplars.len(), 1);

        // RW v2 + Zstd roundtrip
        let raw_v2 = encode_rw_v2(&batch, true, true, true);
        let compressed_v2 = compress_payload(&raw_v2, Compression::Zstd).unwrap();
        let decompressed_v2 =
            decompress_payload(&compressed_v2, Compression::Zstd, 1024 * 1024).unwrap();
        let decoded_v2 = zm_core::wire::WriteRequestV2::decode(decompressed_v2.as_slice()).unwrap();
        assert_eq!(decoded_v2.symbols[0], "");
        // "job" and "api" are shared across both series, proving symbol deduplication!
        let job_occurrences = decoded_v2
            .symbols
            .iter()
            .filter(|s| s.as_str() == "job")
            .count();
        assert_eq!(job_occurrences, 1);
        let http_ts2 = decoded_v2
            .timeseries
            .iter()
            .find(|t| t.samples.len() == 2)
            .unwrap();
        assert_eq!(http_ts2.samples[0].start_timestamp, 500);
        assert_eq!(http_ts2.samples[0].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(http_ts2.samples[1].value.to_bits(), STALE_NAN.to_bits());
        assert_eq!(http_ts2.exemplars.len(), 1);
        let md = http_ts2.metadata.as_ref().unwrap();
        assert_eq!(
            decoded_v2.symbols[md.help_ref as usize],
            "Total HTTP requests"
        );
        assert_eq!(decoded_v2.symbols[md.unit_ref as usize], "requests");
    }

    type ReceivedRequest = (Option<String>, String, String, Vec<u8>);

    #[derive(Clone)]
    struct MockServerState {
        status_code: Arc<AtomicUsize>,
        received: Arc<Mutex<Vec<ReceivedRequest>>>,
    }

    async fn mock_rw_handler(
        State(st): State<MockServerState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> (StatusCode, &'static str) {
        let code = st.status_code.load(Ordering::Acquire) as u16;
        if code == 204 || code == 200 {
            let tenant = headers
                .get("x-scope-orgid")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let ct = headers
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let ce = headers
                .get(CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            st.received.lock().push((tenant, ct, ce, body.to_vec()));
            return (StatusCode::NO_CONTENT, "");
        }
        (
            StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            "simulated failure",
        )
    }

    async fn spawn_mock_server(initial_code: u16) -> (String, MockServerState, JoinHandle<()>) {
        let state = MockServerState {
            status_code: Arc::new(AtomicUsize::new(initial_code as usize)),
            received: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route("/api/v1/write", post(mock_rw_handler))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/api/v1/write"), state, handle)
    }

    #[tokio::test]
    async fn fanout_live_204_503_spool_recovery_400_drop_and_tenant_routing() {
        let (url, srv, server_handle) = spawn_mock_server(204).await;
        let spool_dir = tempdir().unwrap();

        let cfg = RemoteWriteConfig {
            url: url.clone(),
            protocol: RemoteWriteProtocol::V2,
            compression: Some(Compression::Zstd),
            flush_interval: Duration::from_millis(20),
            max_block_samples: 10,
            queues: 2,
            max_inmemory_blocks: 2,
            max_disk_usage: 10 * 1024 * 1024,
            tenant_label: Some("tenant".into()),
            ..Default::default()
        };
        let opts = RemoteWriteOptions {
            retry_min_backoff: Duration::from_millis(20),
            retry_max_backoff: Duration::from_millis(100),
            shutdown_grace: Duration::from_secs(2),
        };
        let fanout = RemoteWriteFanout::with_options(&[cfg], spool_dir.path(), opts).unwrap();

        // 1. Live 204 delivery with dynamic X-Scope-OrgID tenant splitting.
        let mut batch = AgentBatch::new();
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "up"),
                Label::new("tenant", "team-alpha"),
            ],
            value: 1.0,
            ts_ms: 1000,
            start_ts_ms: 0,
        });
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "up"),
                Label::new("tenant", "team-beta"),
            ],
            value: 2.0,
            ts_ms: 1000,
            start_ts_ms: 0,
        });
        fanout.push(&batch);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].sent_samples < 2 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("initial 204 delivery timed out");

        {
            let rx = srv.received.lock();
            let tenants: Vec<Option<String>> = rx.iter().map(|r| r.0.clone()).collect();
            assert!(tenants.contains(&Some("team-alpha".into())));
            assert!(tenants.contains(&Some("team-beta".into())));
            assert!(
                rx.iter()
                    .all(|r| r.1 == CONTENT_TYPE_RW_V2 && r.2 == "zstd")
            );
        }

        // 2. Outage (503) -> spills to ZMSPOOL1 -> recovery (204) replays with ZERO loss!
        srv.status_code.store(503, Ordering::Release);
        for i in 0..5 {
            let mut b = AgentBatch::new();
            b.samples.push(SeriesSample {
                labels: vec![
                    Label::new("__name__", "outage_metric"),
                    Label::new("tenant", "team-alpha"),
                    Label::new("seq", i.to_string()),
                ],
                value: i as f64,
                ts_ms: 2000 + i,
                start_ts_ms: 0,
            });
            fanout.push(&b);
            fanout.flush();
        }

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].spool_pending_frames == 0
                || fanout.statuses()[0].retries == 0
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected 503 outage to spill into ZMSPOOL1");

        // Recover server to 204 -> all 5 spooled samples must drain with zero loss!
        srv.status_code.store(204, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(5), async {
            while fanout.statuses()[0].sent_samples < 7
                || fanout.statuses()[0].spool_pending_frames > 0
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected spooled backlog to replay completely on recovery");

        // 3. Non-retryable 400 -> dropped + metric incremented without infinite retry!
        srv.status_code.store(400, Ordering::Release);
        let mut bad = AgentBatch::new();
        bad.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "bad_metric"),
                Label::new("tenant", "team-alpha"),
            ],
            value: 99.0,
            ts_ms: 5000,
            start_ts_ms: 0,
        });
        fanout.push(&bad);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].non_retryable_errors == 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("expected 400 to record non_retryable_errors");

        let st = fanout.statuses()[0].clone();
        assert_eq!(st.sent_samples, 7);
        assert_eq!(st.non_retryable_errors, 1);
        assert_eq!(st.dropped_samples, 1);

        fanout.shutdown().await;
        server_handle.abort();
    }

    #[tokio::test]
    async fn fanout_auto_protocol_downgrade_v2_zstd_to_v1_snappy_zero_loss() {
        let received = Arc::new(Mutex::new(Vec::<(String, String, Vec<u8>)>::new()));
        let rx_clone = Arc::clone(&received);
        let app = Router::new().route(
            "/api/v1/write",
            post(move |headers: HeaderMap, body: Bytes| {
                let rx = Arc::clone(&rx_clone);
                async move {
                    let ct = headers
                        .get(CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let ce = headers
                        .get(CONTENT_ENCODING)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    // Simulate a V1-only Snappy-only receiver rejecting Zstd or V2 with 415.
                    if ce != "snappy" || ct.contains("write.v2") {
                        return (StatusCode::UNSUPPORTED_MEDIA_TYPE, "v1 snappy only");
                    }
                    rx.lock().push((ct, ce, body.to_vec()));
                    (StatusCode::NO_CONTENT, "")
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let spool_dir = tempdir().unwrap();
        let cfg = RemoteWriteConfig {
            url: format!("http://{addr}/api/v1/write"),
            protocol: RemoteWriteProtocol::Auto,
            compression: Some(Compression::Zstd),
            flush_interval: Duration::from_millis(20),
            queues: 1,
            ..Default::default()
        };
        let opts = RemoteWriteOptions {
            retry_min_backoff: Duration::from_millis(20),
            retry_max_backoff: Duration::from_millis(50),
            shutdown_grace: Duration::from_secs(2),
        };
        let fanout = RemoteWriteFanout::with_options(&[cfg], spool_dir.path(), opts).unwrap();

        let mut batch = AgentBatch::new();
        batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "auto_negotiated_metric")],
            value: 42.0,
            ts_ms: 1000,
            start_ts_ms: 100,
        });
        fanout.push(&batch);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].sent_samples < 1 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("auto downgrade timed out");

        let st = fanout.statuses()[0].clone();
        assert_eq!(st.protocol, "v1");
        assert_eq!(st.compression, "snappy");
        assert_eq!(st.sent_samples, 1);
        assert_eq!(st.dropped_samples, 0);

        {
            let rx = received.lock();
            assert_eq!(rx.len(), 1);
            let raw = decompress_payload(&rx[0].2, Compression::Snappy, 1024 * 1024).unwrap();
            let decoded = zm_core::wire::WriteRequest::decode(raw.as_slice()).unwrap();
            assert_eq!(decoded.timeseries.len(), 1);
            assert_eq!(decoded.timeseries[0].samples[0].value, 42.0);
        }

        fanout.shutdown().await;
        server_handle.abort();
    }

    #[tokio::test]
    async fn fanout_explicit_v2_zstd_downgrades_to_v2_snappy_on_415_zero_loss() {
        let received = Arc::new(Mutex::new(Vec::<(String, String, Vec<u8>)>::new()));
        let zstd_rejects = Arc::new(AtomicUsize::new(0));
        let rx_clone = Arc::clone(&received);
        let rej_clone = Arc::clone(&zstd_rejects);
        let app = Router::new().route(
            "/api/v1/write",
            post(move |headers: HeaderMap, body: Bytes| {
                let rx = Arc::clone(&rx_clone);
                let rej = Arc::clone(&rej_clone);
                async move {
                    let ct = headers
                        .get(CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    let ce = headers
                        .get(CONTENT_ENCODING)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    // Explicit V2 target must NEVER downgrade to V1.
                    if !ct.contains("io.prometheus.write.v2.Request") {
                        return (StatusCode::BAD_REQUEST, "expected RW v2");
                    }
                    // Simulate a Snappy-only RW v2 receiver returning HTTP 415 for Zstd.
                    if ce != "snappy" {
                        rej.fetch_add(1, Ordering::Relaxed);
                        return (
                            StatusCode::UNSUPPORTED_MEDIA_TYPE,
                            "Remote Write requires Snappy block compression",
                        );
                    }
                    rx.lock().push((ct, ce, body.to_vec()));
                    (StatusCode::NO_CONTENT, "")
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let spool_dir = tempdir().unwrap();
        let cfg = RemoteWriteConfig {
            url: format!("http://{addr}/api/v1/write"),
            protocol: RemoteWriteProtocol::V2,
            compression: Some(Compression::Zstd),
            send_exemplars: true,
            flush_interval: Duration::from_millis(20),
            queues: 1,
            ..Default::default()
        };
        let opts = RemoteWriteOptions {
            retry_min_backoff: Duration::from_millis(20),
            retry_max_backoff: Duration::from_millis(50),
            shutdown_grace: Duration::from_secs(2),
        };
        let fanout = RemoteWriteFanout::with_options(&[cfg], spool_dir.path(), opts).unwrap();

        // Batch 1 triggers Zstd -> Snappy downgrade on 415 and succeeds on retry with 0 loss.
        let mut batch1 = AgentBatch::new();
        batch1.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "explicit_v2_metric"),
                Label::new("svc", "api"),
            ],
            value: 17.5,
            ts_ms: 2_000,
            start_ts_ms: 1_000,
        });
        batch1.exemplars.push(SeriesExemplar {
            series_labels: vec![
                Label::new("__name__", "explicit_v2_metric"),
                Label::new("svc", "api"),
            ],
            exemplar_labels: vec![Label::new("trace_id", "trace-v2-fallback")],
            value: 17.5,
            ts_ms: 2_000,
        });
        fanout.push(&batch1);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].sent_samples < 1 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("explicit V2+Zstd -> V2+Snappy downgrade timed out");

        // Batch 2 must go out directly as V2 + Snappy without another 415 roundtrip.
        let mut batch2 = AgentBatch::new();
        batch2.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "explicit_v2_metric"),
                Label::new("svc", "api"),
            ],
            value: 33.25,
            ts_ms: 3_000,
            start_ts_ms: 1_000,
        });
        fanout.push(&batch2);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].sent_samples < 2 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("second batch after downgrade timed out");

        let st = fanout.statuses()[0].clone();
        assert_eq!(st.protocol, "v2");
        assert_eq!(st.compression, "snappy");
        assert_eq!(st.sent_samples, 2);
        assert_eq!(st.sent_exemplars, 1);
        assert_eq!(st.dropped_samples, 0);
        assert_eq!(st.non_retryable_errors, 0);
        assert_eq!(zstd_rejects.load(Ordering::Relaxed), 1);

        {
            let rx = received.lock();
            assert_eq!(rx.len(), 2);
            let raw1 = decompress_payload(&rx[0].2, Compression::Snappy, 1024 * 1024).unwrap();
            let req1 = zm_core::wire::WriteRequestV2::decode(raw1.as_slice()).unwrap();
            assert_eq!(req1.timeseries.len(), 1);
            assert_eq!(req1.timeseries[0].samples[0].value, 17.5);
            assert_eq!(req1.timeseries[0].samples[0].start_timestamp, 1_000);
            assert_eq!(req1.timeseries[0].exemplars.len(), 1);

            let raw2 = decompress_payload(&rx[1].2, Compression::Snappy, 1024 * 1024).unwrap();
            let req2 = zm_core::wire::WriteRequestV2::decode(raw2.as_slice()).unwrap();
            assert_eq!(req2.timeseries[0].samples[0].value, 33.25);
        }

        fanout.shutdown().await;
        server_handle.abort();
    }

    #[tokio::test]
    async fn fanout_target_isolation_and_bearer_token_file_and_write_relabel() {
        let auth_seen = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let auth_clone = Arc::clone(&auth_seen);
        let received_samples = Arc::new(AtomicUsize::new(0));
        let rx_samples_clone = Arc::clone(&received_samples);

        let good_app = Router::new().route(
            "/api/v1/write",
            post(move |headers: HeaderMap, body: Bytes| {
                let auth_seen = Arc::clone(&auth_clone);
                let rx_cnt = Arc::clone(&rx_samples_clone);
                async move {
                    let auth = headers
                        .get(AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    auth_seen.lock().push(auth);
                    if let Ok(raw) = decompress_payload(&body, Compression::Snappy, 1024 * 1024)
                        && let Ok(req) = zm_core::wire::WriteRequest::decode(raw.as_slice())
                    {
                        let n: usize = req.timeseries.iter().map(|t| t.samples.len()).sum();
                        rx_cnt.fetch_add(n, Ordering::Relaxed);
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let good_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let good_addr = good_listener.local_addr().unwrap();
        let good_handle = tokio::spawn(async move {
            let _ = axum::serve(good_listener, good_app).await;
        });

        let (bad_url, _bad_srv, bad_handle) = spawn_mock_server(503).await;
        let tmp = tempdir().unwrap();
        let token_path = tmp.path().join("bearer.token");
        std::fs::write(&token_path, "secret-k8s-token-123\n").unwrap();

        let good_cfg = RemoteWriteConfig {
            url: format!("http://{good_addr}/api/v1/write"),
            name: Some("healthy".into()),
            protocol: RemoteWriteProtocol::V1,
            flush_interval: Duration::from_millis(20),
            bearer_token_file: Some(token_path),
            write_relabel_configs: vec![crate::config::RelabelConfig {
                action: crate::config::RelabelAction::DropMetrics,
                regex: "secret_internal_.*".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let bad_cfg = RemoteWriteConfig {
            url: bad_url,
            name: Some("outage".into()),
            protocol: RemoteWriteProtocol::V1,
            flush_interval: Duration::from_millis(20),
            ..Default::default()
        };
        let opts = RemoteWriteOptions {
            retry_min_backoff: Duration::from_millis(25),
            retry_max_backoff: Duration::from_millis(100),
            shutdown_grace: Duration::from_secs(2),
        };
        let fanout =
            RemoteWriteFanout::with_options(&[good_cfg, bad_cfg], &tmp.path().join("spool"), opts)
                .unwrap();

        let mut batch = AgentBatch::new();
        batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "keep_me")],
            value: 1.0,
            ts_ms: 1000,
            start_ts_ms: 0,
        });
        batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "secret_internal_metric")],
            value: 2.0,
            ts_ms: 1000,
            start_ts_ms: 0,
        });
        fanout.push(&batch);
        fanout.flush();

        tokio::time::timeout(Duration::from_secs(3), async {
            while fanout.statuses()[0].sent_samples < 1 || fanout.statuses()[1].retries < 1 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("expected isolated healthy target to succeed while unhealthy target retries");

        let statuses = fanout.statuses();
        assert_eq!(statuses[0].sent_samples, 1);
        assert_eq!(received_samples.load(Ordering::Relaxed), 1);
        assert_eq!(
            auth_seen.lock().as_slice(),
            &[Some("Bearer secret-k8s-token-123".to_owned())]
        );
        assert!(statuses[1].spool_pending_frames >= 1);
        assert!(
            !statuses[1]
                .last_error
                .as_deref()
                .unwrap_or("")
                .contains("secret-k8s-token")
        );

        fanout.shutdown().await;
        good_handle.abort();
        bad_handle.abort();
    }
}

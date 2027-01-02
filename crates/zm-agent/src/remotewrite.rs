//! Isolated Remote Write v1/v2 fanout with Snappy/Zstd, zero-clone symbol-table v2 encoding,
//! inline exemplars/histograms, shared multi-URL fanout encoding, bounded global-cap multi-tenant
//! `X-Scope-OrgID` routing, async disk spool offload (`ZMSPOOL1`), mTLS, and retries.

use crate::config::{
    BasicAuthConfig, Compression, RemoteWriteConfig, RemoteWriteProtocol, TlsConfig,
    ensure_no_control_chars, sanitize_url,
};
use crate::model::{
    AgentBatch, FingerprintBuildHasher, FlatBatch, Label, SeriesExemplar, SeriesHistogram,
    SeriesMetadata, SeriesSample, fingerprint_canonical, get_label, is_canonical,
    metric_name_canonical, normalize_labels,
};
use crate::relabel::CompiledRelabelConfig;
use crate::spool::{DiskSpool, DiskSpoolOptions, PushOutcome};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine as _;
use bytes::Bytes;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use prost::Message as _;
use prost::encoding::{encode_varint, encoded_len_varint};
use reqwest::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue,
};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Notify, mpsc, watch};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum WireProto {
    V1 = 1,
    V2 = 2,
}

impl WireProto {
    pub(crate) fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::V1),
            2 => Some(Self::V2),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum WireComp {
    Snappy = 1,
    Zstd = 2,
}

impl WireComp {
    pub(crate) fn from_compression(c: Compression) -> Self {
        match c {
            Compression::Snappy => Self::Snappy,
            Compression::Zstd => Self::Zstd,
        }
    }

    pub(crate) fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Snappy),
            2 => Some(Self::Zstd),
            _ => None,
        }
    }

    pub(crate) fn as_header(self) -> &'static str {
        match self {
            Self::Snappy => "snappy",
            Self::Zstd => "zstd",
        }
    }

    #[inline]
    fn to_compression(self) -> Compression {
        match self {
            Self::Snappy => Compression::Snappy,
            Self::Zstd => Compression::Zstd,
        }
    }
}

/// Validated pre-encoded Remote Write block forwarded with zero re-encoding when edge
/// transforms are disabled and downstream targets match `(proto, comp)`.
#[derive(Debug, Clone)]
pub(crate) struct PassthroughBlock {
    pub proto: WireProto,
    pub comp: WireComp,
    pub samples: u32,
    pub histograms: u32,
    pub exemplars: u32,
    pub has_metadata: bool,
    pub raw_bytes: usize,
    pub payload: Bytes,
}

/// Bit-exact protobuf `Sample` decoder/encoder used during 415 V2->V1 auto-downgrade.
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

const MAX_RETAINED_SCRATCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_RETAINED_SCRATCH_ITEMS: usize = 32_768;

#[derive(Clone, Copy)]
enum LabelSrc {
    Flat(u32),
    LegacySample(u32),
    Histogram(u32),
    ExemplarSeries(u32),
    CanonScratch(u32),
}

#[derive(Clone, Copy)]
struct SeriesGroup {
    label_src: LabelSrc,
    first_sample: u32,
    last_sample: u32,
    first_hist: u32,
    last_hist: u32,
    first_ex: u32,
    last_ex: u32,
}

struct EncodeScratch {
    raw_buf: Vec<u8>,
    comp_buf: Vec<u8>,
    snappy: snap::raw::Encoder,
    zstd: Option<zstd::bulk::Compressor<'static>>,
    series_map: HashMap<u64, usize, FingerprintBuildHasher>,
    groups: Vec<SeriesGroup>,
    next_sample: Vec<u32>,
    next_hist: Vec<u32>,
    next_ex: Vec<u32>,
    canon_labels: Vec<Vec<Label>>,
    ex_canon_idx: Vec<u32>,
    refs_flat: Vec<u32>,
    group_refs: Vec<(u32, u32)>,
    ex_refs: Vec<(u32, u32)>,
    group_meta: Vec<Option<(i32, u32, u32)>>,
}

impl EncodeScratch {
    fn new() -> Self {
        Self {
            raw_buf: Vec::new(),
            comp_buf: Vec::new(),
            snappy: snap::raw::Encoder::new(),
            zstd: None,
            series_map: HashMap::with_hasher(FingerprintBuildHasher::default()),
            groups: Vec::new(),
            next_sample: Vec::new(),
            next_hist: Vec::new(),
            next_ex: Vec::new(),
            canon_labels: Vec::new(),
            ex_canon_idx: Vec::new(),
            refs_flat: Vec::new(),
            group_refs: Vec::new(),
            ex_refs: Vec::new(),
            group_meta: Vec::new(),
        }
    }

    fn trim_oversized(&mut self) {
        if self.raw_buf.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.raw_buf.clear();
            self.raw_buf.shrink_to(MAX_RETAINED_SCRATCH_BYTES);
        }
        if self.comp_buf.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.comp_buf.clear();
            self.comp_buf.shrink_to(MAX_RETAINED_SCRATCH_BYTES);
        }
        if self.series_map.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.series_map.clear();
            self.series_map.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.groups.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.groups.clear();
            self.groups.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.next_sample.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.next_sample.clear();
            self.next_sample.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.next_hist.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.next_hist.clear();
            self.next_hist.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.next_ex.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.next_ex.clear();
            self.next_ex.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.canon_labels.capacity() > 1024 {
            self.canon_labels.clear();
            self.canon_labels.shrink_to(1024);
        } else {
            self.canon_labels.clear();
        }
        if self.ex_canon_idx.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.ex_canon_idx.clear();
            self.ex_canon_idx.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.refs_flat.capacity() > MAX_RETAINED_SCRATCH_ITEMS * 16 {
            self.refs_flat.clear();
            self.refs_flat.shrink_to(MAX_RETAINED_SCRATCH_ITEMS * 16);
        }
        if self.group_refs.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.group_refs.clear();
            self.group_refs.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.ex_refs.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.ex_refs.clear();
            self.ex_refs.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
        if self.group_meta.capacity() > MAX_RETAINED_SCRATCH_ITEMS {
            self.group_meta.clear();
            self.group_meta.shrink_to(MAX_RETAINED_SCRATCH_ITEMS);
        }
    }

    fn compress_raw_buf(&mut self, compression: Compression) -> Result<Bytes> {
        let out = match compression {
            Compression::Snappy => {
                let max_len = snap::raw::max_compress_len(self.raw_buf.len());
                if self.comp_buf.len() < max_len {
                    self.comp_buf.resize(max_len, 0);
                }
                let written = self
                    .snappy
                    .compress(&self.raw_buf, &mut self.comp_buf[..max_len])
                    .context("snappy compression failed")?;
                Bytes::copy_from_slice(&self.comp_buf[..written])
            }
            Compression::Zstd => {
                let max_len = self
                    .raw_buf
                    .len()
                    .saturating_add(self.raw_buf.len() / 64)
                    .saturating_add(1024);
                if self.comp_buf.len() < max_len {
                    self.comp_buf.resize(max_len, 0);
                }
                if self.zstd.is_none() {
                    self.zstd = Some(
                        zstd::bulk::Compressor::new(3)
                            .context("failed to initialize zstd compressor")?,
                    );
                }
                let Some(ref mut comp) = self.zstd else {
                    bail!("zstd compressor unavailable");
                };
                let written = comp
                    .compress_to_buffer(&self.raw_buf, &mut self.comp_buf[..max_len])
                    .context("zstd compression failed")?;
                Bytes::copy_from_slice(&self.comp_buf[..written])
            }
        };
        Ok(out)
    }

    fn compress_to_bytes(&mut self, raw: &[u8], compression: Compression) -> Result<Bytes> {
        let out = match compression {
            Compression::Snappy => {
                let max_len = snap::raw::max_compress_len(raw.len());
                if self.comp_buf.len() < max_len {
                    self.comp_buf.resize(max_len, 0);
                }
                let written = self
                    .snappy
                    .compress(raw, &mut self.comp_buf[..max_len])
                    .context("snappy compression failed")?;
                Bytes::copy_from_slice(&self.comp_buf[..written])
            }
            Compression::Zstd => {
                let max_len = raw
                    .len()
                    .saturating_add(raw.len() / 64)
                    .saturating_add(1024);
                if self.comp_buf.len() < max_len {
                    self.comp_buf.resize(max_len, 0);
                }
                if self.zstd.is_none() {
                    self.zstd = Some(
                        zstd::bulk::Compressor::new(3)
                            .context("failed to initialize zstd compressor")?,
                    );
                }
                let Some(ref mut comp) = self.zstd else {
                    bail!("zstd compressor unavailable");
                };
                let written = comp
                    .compress_to_buffer(raw, &mut self.comp_buf[..max_len])
                    .context("zstd compression failed")?;
                Bytes::copy_from_slice(&self.comp_buf[..written])
            }
        };
        Ok(out)
    }
}

thread_local! {
    static ENCODE_SCRATCH: RefCell<EncodeScratch> = RefCell::new(EncodeScratch::new());
}

#[inline]
fn bytes_field_len(b: &[u8]) -> usize {
    if b.is_empty() {
        0
    } else {
        1 + encoded_len_varint(b.len() as u64) + b.len()
    }
}

#[inline]
fn write_bytes_field(tag: u8, b: &[u8], out: &mut Vec<u8>) {
    if !b.is_empty() {
        out.push(tag);
        encode_varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }
}

#[inline]
fn write_repeated_bytes_field(tag: u8, b: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    encode_varint(b.len() as u64, out);
    out.extend_from_slice(b);
}

#[inline]
fn pair_msg_len(name: &[u8], val: &[u8]) -> usize {
    bytes_field_len(name) + bytes_field_len(val)
}

#[inline]
fn write_pair_field(tag: u8, name: &[u8], val: &[u8], out: &mut Vec<u8>) {
    let len = pair_msg_len(name, val);
    out.push(tag);
    encode_varint(len as u64, out);
    write_bytes_field(0x0a, name, out);
    write_bytes_field(0x12, val, out);
}

#[inline]
fn wire_sample_len(value: f64, ts_ms: i64, start_ts_ms: i64) -> usize {
    let v_len = if value.to_bits() != 0 { 9 } else { 0 };
    let ts_len = if ts_ms != 0 {
        1 + encoded_len_varint(ts_ms as u64)
    } else {
        0
    };
    let st_len = if start_ts_ms != 0 {
        1 + encoded_len_varint(start_ts_ms as u64)
    } else {
        0
    };
    v_len + ts_len + st_len
}

#[inline]
fn write_wire_sample_field(tag: u8, value: f64, ts_ms: i64, start_ts_ms: i64, out: &mut Vec<u8>) {
    let len = wire_sample_len(value, ts_ms, start_ts_ms);
    out.push(tag);
    encode_varint(len as u64, out);
    if value.to_bits() != 0 {
        out.push(0x09); // tag 1, WireType::SixtyFourBit
        out.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    if ts_ms != 0 {
        out.push(0x10); // tag 2, WireType::Varint
        encode_varint(ts_ms as u64, out);
    }
    if start_ts_ms != 0 {
        out.push(0x18); // tag 3, WireType::Varint
        encode_varint(start_ts_ms as u64, out);
    }
}

#[inline]
fn wire_exemplar_v1_len(labels: &[Label], value: f64, ts_ms: i64) -> usize {
    let mut len = 0usize;
    for l in labels {
        let l_len = pair_msg_len(l.name.as_bytes(), l.value.as_bytes());
        len += 1 + encoded_len_varint(l_len as u64) + l_len;
    }
    if value != 0.0 {
        len += 9;
    }
    if ts_ms != 0 {
        len += 1 + encoded_len_varint(ts_ms as u64);
    }
    len
}

#[inline]
fn write_wire_exemplar_v1_field(
    tag: u8,
    labels: &[Label],
    value: f64,
    ts_ms: i64,
    out: &mut Vec<u8>,
) {
    let len = wire_exemplar_v1_len(labels, value, ts_ms);
    out.push(tag);
    encode_varint(len as u64, out);
    for l in labels {
        write_pair_field(0x0a, l.name.as_bytes(), l.value.as_bytes(), out);
    }
    if value != 0.0 {
        out.push(0x11); // tag 2, WireType::SixtyFourBit
        out.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    if ts_ms != 0 {
        out.push(0x18); // tag 3, WireType::Varint
        encode_varint(ts_ms as u64, out);
    }
}

#[inline]
fn wire_exemplar_v2_len(refs: &[u32], value: f64, ts_ms: i64) -> (usize, usize) {
    let mut refs_byte_len = 0usize;
    for &r in refs {
        refs_byte_len += encoded_len_varint(u64::from(r));
    }
    let mut len = if refs_byte_len > 0 {
        1 + encoded_len_varint(refs_byte_len as u64) + refs_byte_len
    } else {
        0
    };
    if value != 0.0 {
        len += 9;
    }
    if ts_ms != 0 {
        len += 1 + encoded_len_varint(ts_ms as u64);
    }
    (len, refs_byte_len)
}

#[inline]
fn write_wire_exemplar_v2_field(tag: u8, refs: &[u32], value: f64, ts_ms: i64, out: &mut Vec<u8>) {
    let (len, refs_byte_len) = wire_exemplar_v2_len(refs, value, ts_ms);
    out.push(tag);
    encode_varint(len as u64, out);
    if refs_byte_len > 0 {
        out.push(0x0a); // tag 1, packed uint32
        encode_varint(refs_byte_len as u64, out);
        for &r in refs {
            encode_varint(u64::from(r), out);
        }
    }
    if value != 0.0 {
        out.push(0x11); // tag 2, fixed64 double
        out.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    if ts_ms != 0 {
        out.push(0x18); // tag 3, int64 varint
        encode_varint(ts_ms as u64, out);
    }
}

#[inline]
fn metadata_v2_msg_len(kind: i32, help_ref: u32, unit_ref: u32) -> usize {
    let k = if kind != 0 {
        1 + encoded_len_varint(kind as i64 as u64)
    } else {
        0
    };
    let h = if help_ref != 0 {
        1 + encoded_len_varint(u64::from(help_ref))
    } else {
        0
    };
    let u = if unit_ref != 0 {
        1 + encoded_len_varint(u64::from(unit_ref))
    } else {
        0
    };
    k + h + u
}

#[inline]
fn write_metadata_v2_field(tag: u8, kind: i32, help_ref: u32, unit_ref: u32, out: &mut Vec<u8>) {
    let len = metadata_v2_msg_len(kind, help_ref, unit_ref);
    out.push(tag);
    encode_varint(len as u64, out);
    if kind != 0 {
        out.push(0x08); // tag 1, int32
        encode_varint(kind as i64 as u64, out);
    }
    if help_ref != 0 {
        out.push(0x18); // tag 3, uint32
        encode_varint(u64::from(help_ref), out);
    }
    if unit_ref != 0 {
        out.push(0x20); // tag 4, uint32
        encode_varint(u64::from(unit_ref), out);
    }
}

#[inline]
fn write_metric_metadata_field(tag: u8, m: &SeriesMetadata, out: &mut Vec<u8>) {
    let k = if m.kind != 0 {
        1 + encoded_len_varint(m.kind as i64 as u64)
    } else {
        0
    };
    let len = k
        + bytes_field_len(m.metric_family.as_bytes())
        + bytes_field_len(m.help.as_bytes())
        + bytes_field_len(m.unit.as_bytes());
    out.push(tag);
    encode_varint(len as u64, out);
    if m.kind != 0 {
        out.push(0x08); // tag 1, int32 kind
        encode_varint(m.kind as i64 as u64, out);
    }
    write_bytes_field(0x12, m.metric_family.as_bytes(), out); // tag 2
    write_bytes_field(0x22, m.help.as_bytes(), out); // tag 4
    write_bytes_field(0x2a, m.unit.as_bytes(), out); // tag 5
}

/// Group all samples (`flat` + `legacy`), histograms, and exemplars by canonical series
/// fingerprint inside `scratch` without cloning any canonical labels or `prost` structs.
#[allow(clippy::too_many_arguments)]
fn build_series_groups(
    flat: &FlatBatch,
    flat_range: Range<usize>,
    samples: &[SeriesSample],
    histograms: &[SeriesHistogram],
    exemplars: &[SeriesExemplar],
    send_exemplars: bool,
    send_histograms: bool,
    skip_custom_hist: bool,
    scratch: &mut EncodeScratch,
) {
    scratch.series_map.clear();
    scratch.groups.clear();
    scratch.canon_labels.clear();
    scratch.ex_canon_idx.clear();

    let flat_len = flat_range.len();
    let total_samples = flat_len + samples.len();
    let hist_len = if send_histograms { histograms.len() } else { 0 };
    let ex_len = if send_exemplars { exemplars.len() } else { 0 };

    scratch.next_sample.clear();
    scratch.next_sample.resize(total_samples, u32::MAX);
    scratch.next_hist.clear();
    if hist_len > 0 {
        scratch.next_hist.resize(hist_len, u32::MAX);
    }
    scratch.next_ex.clear();
    if ex_len > 0 {
        scratch.next_ex.resize(ex_len, u32::MAX);
        scratch.ex_canon_idx.resize(ex_len, u32::MAX);
    }

    let est_groups = total_samples.saturating_add(hist_len);
    scratch.series_map.reserve(est_groups);
    scratch.groups.reserve(est_groups);

    // 1. Flat samples (zero-alloc, reusing `cached_fp` directly from StalenessTracker!).
    for (rel_i, abs_i) in flat_range.enumerate() {
        let fp = flat.sample_fingerprint(abs_i);
        let idx = rel_i as u32;
        if let Some(&g) = scratch.series_map.get(&fp) {
            let last = scratch.groups[g].last_sample;
            if last != u32::MAX {
                scratch.next_sample[last as usize] = idx;
            } else {
                scratch.groups[g].first_sample = idx;
            }
            scratch.groups[g].last_sample = idx;
        } else {
            let g = scratch.groups.len();
            scratch.groups.push(SeriesGroup {
                label_src: LabelSrc::Flat(abs_i as u32),
                first_sample: idx,
                last_sample: idx,
                first_hist: u32::MAX,
                last_hist: u32::MAX,
                first_ex: u32::MAX,
                last_ex: u32::MAX,
            });
            scratch.series_map.insert(fp, g);
        }
    }

    // 2. Legacy `SeriesSample` slice.
    for (i, s) in samples.iter().enumerate() {
        let (fp, src) = if is_canonical(&s.labels) {
            (
                fingerprint_canonical(&s.labels),
                LabelSrc::LegacySample(i as u32),
            )
        } else {
            let mut canon = s.labels.clone();
            normalize_labels(&mut canon);
            let fp = fingerprint_canonical(&canon);
            let cidx = scratch.canon_labels.len() as u32;
            scratch.canon_labels.push(canon);
            (fp, LabelSrc::CanonScratch(cidx))
        };
        let idx = (flat_len + i) as u32;
        if let Some(&g) = scratch.series_map.get(&fp) {
            let last = scratch.groups[g].last_sample;
            if last != u32::MAX {
                scratch.next_sample[last as usize] = idx;
            } else {
                scratch.groups[g].first_sample = idx;
            }
            scratch.groups[g].last_sample = idx;
        } else {
            let g = scratch.groups.len();
            scratch.groups.push(SeriesGroup {
                label_src: src,
                first_sample: idx,
                last_sample: idx,
                first_hist: u32::MAX,
                last_hist: u32::MAX,
                first_ex: u32::MAX,
                last_ex: u32::MAX,
            });
            scratch.series_map.insert(fp, g);
        }
    }

    // 3. Inline histograms (no `prost` fallback!).
    if send_histograms {
        for (i, h) in histograms.iter().enumerate() {
            if skip_custom_hist && h.histogram.schema == -53 {
                continue;
            }
            let (fp, src) = if is_canonical(&h.labels) {
                (
                    fingerprint_canonical(&h.labels),
                    LabelSrc::Histogram(i as u32),
                )
            } else {
                let mut canon = h.labels.clone();
                normalize_labels(&mut canon);
                let fp = fingerprint_canonical(&canon);
                let cidx = scratch.canon_labels.len() as u32;
                scratch.canon_labels.push(canon);
                (fp, LabelSrc::CanonScratch(cidx))
            };
            let idx = i as u32;
            if let Some(&g) = scratch.series_map.get(&fp) {
                let last = scratch.groups[g].last_hist;
                if last != u32::MAX {
                    scratch.next_hist[last as usize] = idx;
                } else {
                    scratch.groups[g].first_hist = idx;
                }
                scratch.groups[g].last_hist = idx;
            } else {
                let g = scratch.groups.len();
                scratch.groups.push(SeriesGroup {
                    label_src: src,
                    first_sample: u32::MAX,
                    last_sample: u32::MAX,
                    first_hist: idx,
                    last_hist: idx,
                    first_ex: u32::MAX,
                    last_ex: u32::MAX,
                });
                scratch.series_map.insert(fp, g);
            }
        }
    }

    // 4. Inline exemplars (attaches directly to existing `series_fp` group — eliminates 4.3x regression!).
    if send_exemplars {
        for (i, e) in exemplars.iter().enumerate() {
            if !is_canonical(&e.exemplar_labels) {
                let mut canon_ex = e.exemplar_labels.clone();
                normalize_labels(&mut canon_ex);
                let cidx = scratch.canon_labels.len() as u32;
                scratch.canon_labels.push(canon_ex);
                scratch.ex_canon_idx[i] = cidx;
            }
            let (fp, src) = if is_canonical(&e.series_labels) {
                (
                    fingerprint_canonical(&e.series_labels),
                    LabelSrc::ExemplarSeries(i as u32),
                )
            } else {
                let mut canon = e.series_labels.clone();
                normalize_labels(&mut canon);
                let fp = fingerprint_canonical(&canon);
                let cidx = scratch.canon_labels.len() as u32;
                scratch.canon_labels.push(canon);
                (fp, LabelSrc::CanonScratch(cidx))
            };
            let idx = i as u32;
            if let Some(&g) = scratch.series_map.get(&fp) {
                let last = scratch.groups[g].last_ex;
                if last != u32::MAX {
                    scratch.next_ex[last as usize] = idx;
                } else {
                    scratch.groups[g].first_ex = idx;
                }
                scratch.groups[g].last_ex = idx;
            } else {
                let g = scratch.groups.len();
                scratch.groups.push(SeriesGroup {
                    label_src: src,
                    first_sample: u32::MAX,
                    last_sample: u32::MAX,
                    first_hist: u32::MAX,
                    last_hist: u32::MAX,
                    first_ex: idx,
                    last_ex: idx,
                });
                scratch.series_map.insert(fp, g);
            }
        }
    }
}

/// Unified zero-clone fast RW v1 protobuf writer handling flat samples, legacy samples,
/// inline exemplars, inline histograms, and metadata.
#[allow(clippy::too_many_arguments)]
fn encode_rw_v1_fast(
    flat: &FlatBatch,
    flat_range: Range<usize>,
    samples: &[SeriesSample],
    histograms: &[SeriesHistogram],
    exemplars: &[SeriesExemplar],
    metadata: &[SeriesMetadata],
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
    scratch: &mut EncodeScratch,
) {
    scratch.raw_buf.clear();
    let flat_start = flat_range.start;
    let flat_len = flat_range.len();
    build_series_groups(
        flat,
        flat_range,
        samples,
        histograms,
        exemplars,
        send_exemplars,
        send_histograms,
        true,
        scratch,
    );

    let est = scratch
        .groups
        .len()
        .saturating_mul(96)
        .saturating_add((flat_len + samples.len()).saturating_mul(20));
    scratch.raw_buf.reserve(est);

    for g_idx in 0..scratch.groups.len() {
        let g = scratch.groups[g_idx];
        let mut ts_len = 0usize;

        match g.label_src {
            LabelSrc::Flat(abs_i) => {
                for l in flat.sample_labels(abs_i as usize) {
                    let l_len = pair_msg_len(
                        flat.slice_at(l.name_off, l.name_len),
                        flat.slice_at(l.val_off, l.val_len),
                    );
                    ts_len += 1 + encoded_len_varint(l_len as u64) + l_len;
                }
            }
            src => {
                let ls: &[Label] = match src {
                    LabelSrc::LegacySample(i) => &samples[i as usize].labels,
                    LabelSrc::Histogram(i) => &histograms[i as usize].labels,
                    LabelSrc::ExemplarSeries(i) => &exemplars[i as usize].series_labels,
                    LabelSrc::CanonScratch(i) => &scratch.canon_labels[i as usize],
                    LabelSrc::Flat(_) => unreachable!(),
                };
                for l in ls {
                    let l_len = pair_msg_len(l.name.as_bytes(), l.value.as_bytes());
                    ts_len += 1 + encoded_len_varint(l_len as u64) + l_len;
                }
            }
        }

        let mut cur = g.first_sample;
        while cur != u32::MAX {
            let (val, ts) = if (cur as usize) < flat_len {
                let s = flat.samples[flat_start + cur as usize];
                (s.value, s.ts_ms)
            } else {
                let s = &samples[(cur as usize) - flat_len];
                (s.value, s.ts_ms)
            };
            let s_len = wire_sample_len(val, ts, 0);
            ts_len += 1 + encoded_len_varint(s_len as u64) + s_len;
            cur = scratch.next_sample[cur as usize];
        }

        let mut cur_ex = g.first_ex;
        while cur_ex != u32::MAX {
            let ex = &exemplars[cur_ex as usize];
            let ex_labels: &[Label] = match scratch.ex_canon_idx[cur_ex as usize] {
                u32::MAX => &ex.exemplar_labels,
                cidx => &scratch.canon_labels[cidx as usize],
            };
            let ex_len = wire_exemplar_v1_len(ex_labels, ex.value, ex.ts_ms);
            ts_len += 1 + encoded_len_varint(ex_len as u64) + ex_len;
            cur_ex = scratch.next_ex[cur_ex as usize];
        }

        let mut cur_h = g.first_hist;
        while cur_h != u32::MAX {
            let h_len = histograms[cur_h as usize].histogram.encoded_len();
            ts_len += 1 + encoded_len_varint(h_len as u64) + h_len;
            cur_h = scratch.next_hist[cur_h as usize];
        }

        scratch.raw_buf.push(0x0a); // WriteRequest.timeseries (tag 1)
        encode_varint(ts_len as u64, &mut scratch.raw_buf);

        // Emit labels (tag 1 = 0x0a)
        match g.label_src {
            LabelSrc::Flat(abs_i) => {
                for l in flat.sample_labels(abs_i as usize) {
                    write_pair_field(
                        0x0a,
                        flat.slice_at(l.name_off, l.name_len),
                        flat.slice_at(l.val_off, l.val_len),
                        &mut scratch.raw_buf,
                    );
                }
            }
            src => {
                let ls: &[Label] = match src {
                    LabelSrc::LegacySample(i) => &samples[i as usize].labels,
                    LabelSrc::Histogram(i) => &histograms[i as usize].labels,
                    LabelSrc::ExemplarSeries(i) => &exemplars[i as usize].series_labels,
                    LabelSrc::CanonScratch(i) => &scratch.canon_labels[i as usize],
                    LabelSrc::Flat(_) => unreachable!(),
                };
                for l in ls {
                    write_pair_field(
                        0x0a,
                        l.name.as_bytes(),
                        l.value.as_bytes(),
                        &mut scratch.raw_buf,
                    );
                }
            }
        }

        // Emit samples (tag 2 = 0x12)
        let mut cur = g.first_sample;
        while cur != u32::MAX {
            let (val, ts) = if (cur as usize) < flat_len {
                let s = flat.samples[flat_start + cur as usize];
                (s.value, s.ts_ms)
            } else {
                let s = &samples[(cur as usize) - flat_len];
                (s.value, s.ts_ms)
            };
            write_wire_sample_field(0x12, val, ts, 0, &mut scratch.raw_buf);
            cur = scratch.next_sample[cur as usize];
        }

        // Emit exemplars (tag 3 = 0x1a)
        let mut cur_ex = g.first_ex;
        while cur_ex != u32::MAX {
            let ex = &exemplars[cur_ex as usize];
            let ex_labels: &[Label] = match scratch.ex_canon_idx[cur_ex as usize] {
                u32::MAX => &ex.exemplar_labels,
                cidx => &scratch.canon_labels[cidx as usize],
            };
            write_wire_exemplar_v1_field(0x1a, ex_labels, ex.value, ex.ts_ms, &mut scratch.raw_buf);
            cur_ex = scratch.next_ex[cur_ex as usize];
        }

        // Emit histograms (tag 4 = 0x22)
        let mut cur_h = g.first_hist;
        while cur_h != u32::MAX {
            let hist = &histograms[cur_h as usize].histogram;
            let h_len = hist.encoded_len();
            scratch.raw_buf.push(0x22);
            encode_varint(h_len as u64, &mut scratch.raw_buf);
            let _ = hist.encode(&mut scratch.raw_buf);
            cur_h = scratch.next_hist[cur_h as usize];
        }
    }

    if send_metadata {
        for m in metadata {
            write_metric_metadata_field(0x1a, m, &mut scratch.raw_buf);
        }
    }
}

/// Unified zero-clone fast RW v2 protobuf writer handling flat samples, legacy samples,
/// inline exemplars, inline histograms, and metadata with a single borrowed `&[u8]` symbol table.
#[allow(clippy::too_many_arguments)]
fn encode_rw_v2_fast(
    flat: &FlatBatch,
    flat_range: Range<usize>,
    samples: &[SeriesSample],
    histograms: &[SeriesHistogram],
    exemplars: &[SeriesExemplar],
    metadata: &[SeriesMetadata],
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
    scratch: &mut EncodeScratch,
) {
    scratch.raw_buf.clear();
    scratch.refs_flat.clear();
    scratch.group_refs.clear();
    scratch.ex_refs.clear();
    scratch.group_meta.clear();

    let flat_start = flat_range.start;
    let flat_len = flat_range.len();
    build_series_groups(
        flat,
        flat_range,
        samples,
        histograms,
        exemplars,
        send_exemplars,
        send_histograms,
        false,
        scratch,
    );

    let mut meta_by_family: HashMap<&[u8], &SeriesMetadata> = HashMap::new();
    if send_metadata && !metadata.is_empty() {
        meta_by_family.reserve(metadata.len());
        for m in metadata {
            meta_by_family.insert(m.metric_family.as_bytes(), m);
        }
    }

    let syms_est = scratch.groups.len().min(4096) + 16;
    let mut syms: Vec<&[u8]> = Vec::with_capacity(syms_est);
    syms.push(b""); // Mandatory RW v2 invariant: symbols[0] == ""
    let mut sym_idx: HashMap<&[u8], u32> = HashMap::with_capacity(syms_est);
    sym_idx.insert(b"", 0);
    let mut name_cache: HashMap<&[u8], u32> = HashMap::with_capacity(32);

    #[inline]
    fn intern_bytes<'a>(
        b: &'a [u8],
        syms: &mut Vec<&'a [u8]>,
        idx_map: &mut HashMap<&'a [u8], u32>,
    ) -> u32 {
        if b.is_empty() {
            return 0;
        }
        if let Some(&id) = idx_map.get(b) {
            return id;
        }
        let id = syms.len() as u32;
        syms.push(b);
        idx_map.insert(b, id);
        id
    }

    #[inline]
    fn intern_name<'a>(
        b: &'a [u8],
        syms: &mut Vec<&'a [u8]>,
        idx_map: &mut HashMap<&'a [u8], u32>,
        name_cache: &mut HashMap<&'a [u8], u32>,
    ) -> u32 {
        if let Some(&id) = name_cache.get(b) {
            return id;
        }
        let id = intern_bytes(b, syms, idx_map);
        if name_cache.len() < 64 {
            name_cache.insert(b, id);
        }
        id
    }

    let ex_len = if send_exemplars { exemplars.len() } else { 0 };
    scratch.group_refs.reserve(scratch.groups.len());
    if !meta_by_family.is_empty() {
        scratch.group_meta.reserve(scratch.groups.len());
    }
    if ex_len > 0 {
        scratch.ex_refs.resize(ex_len, (0, 0));
    }

    // Intern series labels, metadata, and exemplar labels borrowing directly from source slices!
    for g in &scratch.groups {
        let start = scratch.refs_flat.len() as u32;
        let metric_name_bytes: Option<&[u8]> = match g.label_src {
            LabelSrc::Flat(abs_i) => {
                for l in flat.sample_labels(abs_i as usize) {
                    scratch.refs_flat.push(intern_name(
                        flat.slice_at(l.name_off, l.name_len),
                        &mut syms,
                        &mut sym_idx,
                        &mut name_cache,
                    ));
                    scratch.refs_flat.push(intern_bytes(
                        flat.slice_at(l.val_off, l.val_len),
                        &mut syms,
                        &mut sym_idx,
                    ));
                }
                if !meta_by_family.is_empty() {
                    flat.metric_name_bytes(abs_i as usize)
                } else {
                    None
                }
            }
            src => {
                let ls: &[Label] = match src {
                    LabelSrc::LegacySample(i) => &samples[i as usize].labels,
                    LabelSrc::Histogram(i) => &histograms[i as usize].labels,
                    LabelSrc::ExemplarSeries(i) => &exemplars[i as usize].series_labels,
                    LabelSrc::CanonScratch(i) => &scratch.canon_labels[i as usize],
                    LabelSrc::Flat(_) => unreachable!(),
                };
                for l in ls {
                    scratch.refs_flat.push(intern_name(
                        l.name.as_bytes(),
                        &mut syms,
                        &mut sym_idx,
                        &mut name_cache,
                    ));
                    scratch.refs_flat.push(intern_bytes(
                        l.value.as_bytes(),
                        &mut syms,
                        &mut sym_idx,
                    ));
                }
                if !meta_by_family.is_empty() {
                    metric_name_canonical(ls).map(str::as_bytes)
                } else {
                    None
                }
            }
        };
        let count = (scratch.refs_flat.len() as u32) - start;
        scratch.group_refs.push((start, count));

        if !meta_by_family.is_empty() {
            let md = metric_name_bytes
                .and_then(|mn| meta_by_family.get(mn).copied())
                .map(|m| {
                    (
                        m.kind,
                        intern_bytes(m.help.as_bytes(), &mut syms, &mut sym_idx),
                        intern_bytes(m.unit.as_bytes(), &mut syms, &mut sym_idx),
                    )
                });
            scratch.group_meta.push(md);
        }

        // Intern attached exemplars for this series right into the same symbol table!
        let mut cur_ex = g.first_ex;
        while cur_ex != u32::MAX {
            let ex = &exemplars[cur_ex as usize];
            let ex_labels: &[Label] = match scratch.ex_canon_idx[cur_ex as usize] {
                u32::MAX => &ex.exemplar_labels,
                cidx => &scratch.canon_labels[cidx as usize],
            };
            let ex_start = scratch.refs_flat.len() as u32;
            for l in ex_labels {
                scratch.refs_flat.push(intern_name(
                    l.name.as_bytes(),
                    &mut syms,
                    &mut sym_idx,
                    &mut name_cache,
                ));
                scratch
                    .refs_flat
                    .push(intern_bytes(l.value.as_bytes(), &mut syms, &mut sym_idx));
            }
            let ex_cnt = (scratch.refs_flat.len() as u32) - ex_start;
            scratch.ex_refs[cur_ex as usize] = (ex_start, ex_cnt);
            cur_ex = scratch.next_ex[cur_ex as usize];
        }
    }

    let est = syms
        .len()
        .saturating_mul(16)
        .saturating_add(scratch.groups.len().saturating_mul(32))
        .saturating_add((flat_len + samples.len()).saturating_mul(22));
    scratch.raw_buf.reserve(est);

    // Emit WriteRequestV2.symbols (field 4, tag 0x22).
    for s in &syms {
        write_repeated_bytes_field(0x22, s, &mut scratch.raw_buf);
    }

    // Emit WriteRequestV2.timeseries (field 5, tag 0x2a).
    let has_meta = !scratch.group_meta.is_empty();
    for (g_idx, g) in scratch.groups.iter().enumerate() {
        let (refs_start, refs_len) = scratch.group_refs[g_idx];
        let refs = &scratch.refs_flat[refs_start as usize..(refs_start + refs_len) as usize];

        let mut refs_byte_len = 0usize;
        for &r in refs {
            refs_byte_len += encoded_len_varint(u64::from(r));
        }
        let mut ts_len = if refs_byte_len > 0 {
            1 + encoded_len_varint(refs_byte_len as u64) + refs_byte_len
        } else {
            0
        };

        let mut cur = g.first_sample;
        while cur != u32::MAX {
            let (val, ts, st_ts) = if (cur as usize) < flat_len {
                let s = flat.samples[flat_start + cur as usize];
                (s.value, s.ts_ms, s.start_ts_ms)
            } else {
                let s = &samples[(cur as usize) - flat_len];
                (s.value, s.ts_ms, s.start_ts_ms)
            };
            let s_len = wire_sample_len(val, ts, st_ts);
            ts_len += 1 + encoded_len_varint(s_len as u64) + s_len;
            cur = scratch.next_sample[cur as usize];
        }

        let mut cur_h = g.first_hist;
        while cur_h != u32::MAX {
            let h_len = histograms[cur_h as usize].histogram.encoded_len();
            ts_len += 1 + encoded_len_varint(h_len as u64) + h_len;
            cur_h = scratch.next_hist[cur_h as usize];
        }

        let mut cur_ex = g.first_ex;
        while cur_ex != u32::MAX {
            let ex = &exemplars[cur_ex as usize];
            let (es, el) = scratch.ex_refs[cur_ex as usize];
            let erefs = &scratch.refs_flat[es as usize..(es + el) as usize];
            let (ex_len, _) = wire_exemplar_v2_len(erefs, ex.value, ex.ts_ms);
            ts_len += 1 + encoded_len_varint(ex_len as u64) + ex_len;
            cur_ex = scratch.next_ex[cur_ex as usize];
        }

        let md_opt = if has_meta {
            scratch.group_meta[g_idx]
        } else {
            None
        };
        if let Some((kind, help_ref, unit_ref)) = md_opt {
            let md_len = metadata_v2_msg_len(kind, help_ref, unit_ref);
            ts_len += 1 + encoded_len_varint(md_len as u64) + md_len;
        }

        scratch.raw_buf.push(0x2a); // WriteRequestV2.timeseries (tag 5)
        encode_varint(ts_len as u64, &mut scratch.raw_buf);

        // Field 1: labels_refs
        if refs_byte_len > 0 {
            scratch.raw_buf.push(0x0a);
            encode_varint(refs_byte_len as u64, &mut scratch.raw_buf);
            for &r in refs {
                encode_varint(u64::from(r), &mut scratch.raw_buf);
            }
        }

        // Field 2: samples
        let mut cur = g.first_sample;
        while cur != u32::MAX {
            let (val, ts, st_ts) = if (cur as usize) < flat_len {
                let s = flat.samples[flat_start + cur as usize];
                (s.value, s.ts_ms, s.start_ts_ms)
            } else {
                let s = &samples[(cur as usize) - flat_len];
                (s.value, s.ts_ms, s.start_ts_ms)
            };
            write_wire_sample_field(0x12, val, ts, st_ts, &mut scratch.raw_buf);
            cur = scratch.next_sample[cur as usize];
        }

        // Field 3: histograms
        let mut cur_h = g.first_hist;
        while cur_h != u32::MAX {
            let hist = &histograms[cur_h as usize].histogram;
            let h_len = hist.encoded_len();
            scratch.raw_buf.push(0x1a);
            encode_varint(h_len as u64, &mut scratch.raw_buf);
            let _ = hist.encode(&mut scratch.raw_buf);
            cur_h = scratch.next_hist[cur_h as usize];
        }

        // Field 4: exemplars
        let mut cur_ex = g.first_ex;
        while cur_ex != u32::MAX {
            let ex = &exemplars[cur_ex as usize];
            let (es, el) = scratch.ex_refs[cur_ex as usize];
            let erefs = &scratch.refs_flat[es as usize..(es + el) as usize];
            write_wire_exemplar_v2_field(0x22, erefs, ex.value, ex.ts_ms, &mut scratch.raw_buf);
            cur_ex = scratch.next_ex[cur_ex as usize];
        }

        // Field 5: metadata
        if let Some((kind, help_ref, unit_ref)) = md_opt {
            write_metadata_v2_field(0x2a, kind, help_ref, unit_ref, &mut scratch.raw_buf);
        }
    }
}

/// Encode an owned [`AgentBatch`] into uncompressed Prometheus Remote Write v1 protobuf
/// (`WriteRequest`) with zero `Label`/`String` cloning (including exemplars & histograms).
pub fn encode_rw_v1_owned(
    batch: AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    encode_rw_v1(&batch, send_exemplars, send_histograms, send_metadata)
}

/// Encode an owned [`AgentBatch`] into uncompressed Prometheus Remote Write v2 protobuf
/// (`WriteRequestV2`) with zero `Label`/`String` cloning (including exemplars & histograms).
pub fn encode_rw_v2_owned(
    batch: AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    encode_rw_v2(&batch, send_exemplars, send_histograms, send_metadata)
}

/// Encode a borrowed [`AgentBatch`] into uncompressed Prometheus Remote Write v1 protobuf
/// (`WriteRequest`) using the zero-clone fast wire writer.
pub fn encode_rw_v1(
    batch: &AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    ENCODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        encode_rw_v1_fast(
            &batch.flat,
            0..batch.flat.len(),
            &batch.samples,
            &batch.histograms,
            &batch.exemplars,
            &batch.metadata,
            send_exemplars,
            send_histograms,
            send_metadata,
            &mut scratch,
        );
        let out = scratch.raw_buf.clone();
        scratch.trim_oversized();
        out
    })
}

/// Encode a borrowed [`AgentBatch`] into uncompressed Prometheus Remote Write v2 protobuf
/// (`WriteRequestV2`) with a deduplicated `symbols` table (`symbols[0] == ""`) using the
/// zero-clone fast wire writer.
pub fn encode_rw_v2(
    batch: &AgentBatch,
    send_exemplars: bool,
    send_histograms: bool,
    send_metadata: bool,
) -> Vec<u8> {
    ENCODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        encode_rw_v2_fast(
            &batch.flat,
            0..batch.flat.len(),
            &batch.samples,
            &batch.histograms,
            &batch.exemplars,
            &batch.metadata,
            send_exemplars,
            send_histograms,
            send_metadata,
            &mut scratch,
        );
        let out = scratch.raw_buf.clone();
        scratch.trim_oversized();
        out
    })
}

/// Compress a protobuf payload using Snappy block compression or Zstd (reusing thread-local encoders).
pub fn compress_payload(raw: &[u8], compression: Compression) -> Result<Vec<u8>> {
    ENCODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        let bytes = scratch.compress_to_bytes(raw, compression)?;
        scratch.trim_oversized();
        Ok(bytes.to_vec())
    })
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
    tenant: Option<Box<str>>,
    payload: Bytes,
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
            Some(Box::<str>::from(s))
        };
        Ok(Self {
            proto,
            comp,
            samples,
            histograms,
            exemplars,
            tenant,
            payload: Bytes::copy_from_slice(&raw[payload_start..]),
        })
    }

    fn reencode(&self, new_proto: WireProto, new_comp: WireComp) -> Result<Self> {
        let old_comp = self.comp.to_compression();
        let raw_proto = decompress_payload(&self.payload, old_comp, 64 * 1024 * 1024)?;
        let converted_proto = match (self.proto, new_proto) {
            (a, b) if a == b => raw_proto,
            (WireProto::V2, WireProto::V1) => convert_v2_to_v1_proto(&raw_proto)?,
            (WireProto::V1, WireProto::V2) => raw_proto,
            _ => unreachable!(),
        };
        let target_comp = new_comp.to_compression();
        let compressed = ENCODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let b = scratch.compress_to_bytes(&converted_proto, target_comp)?;
            scratch.trim_oversized();
            Ok::<Bytes, anyhow::Error>(b)
        })?;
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
            retry_min_backoff: Duration::from_millis(50),
            retry_max_backoff: Duration::from_millis(500),
            shutdown_grace: Duration::from_secs(10),
        }
    }
}

struct MemQueue {
    capacity: usize,
    queue: Mutex<VecDeque<QueuedBlock>>,
}

impl MemQueue {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            queue: Mutex::new(VecDeque::with_capacity(cap.min(256))),
        }
    }

    #[inline]
    fn try_push(&self, block: QueuedBlock) -> std::result::Result<(), QueuedBlock> {
        let mut q = self.queue.lock();
        if q.len() >= self.capacity {
            return Err(block);
        }
        q.push_back(block);
        Ok(())
    }

    #[inline]
    fn try_pop(&self) -> Option<QueuedBlock> {
        self.queue.lock().pop_front()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.queue.lock().is_empty()
    }

    fn drain_all(&self) -> Vec<QueuedBlock> {
        let mut q = self.queue.lock();
        q.drain(..).collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct EncodeSpec {
    proto: WireProto,
    comp: WireComp,
    send_exemplars: bool,
    send_native_histograms: bool,
    send_metadata: bool,
}

struct EncodeBatchSlice<'a> {
    flat: &'a FlatBatch,
    flat_range: Range<usize>,
    samples: &'a [SeriesSample],
    histograms: &'a [SeriesHistogram],
    exemplars: &'a [SeriesExemplar],
    metadata: &'a [SeriesMetadata],
}

fn encode_spec_block(
    spec: EncodeSpec,
    tenant: Option<Box<str>>,
    slice: EncodeBatchSlice<'_>,
) -> Result<QueuedBlock> {
    let EncodeBatchSlice {
        flat,
        flat_range,
        samples,
        histograms,
        exemplars,
        metadata,
    } = slice;
    let sample_count = (flat_range.len() + samples.len()).min(u32::MAX as usize) as u32;
    let hist_count = if spec.send_native_histograms {
        histograms.len().min(u32::MAX as usize) as u32
    } else {
        0
    };
    let ex_count = if spec.send_exemplars {
        exemplars.len().min(u32::MAX as usize) as u32
    } else {
        0
    };
    let target_comp = spec.comp.to_compression();
    let payload = ENCODE_SCRATCH.with(|cell| -> Result<Bytes> {
        let mut scratch = cell.borrow_mut();
        match spec.proto {
            WireProto::V1 => encode_rw_v1_fast(
                flat,
                flat_range,
                samples,
                histograms,
                exemplars,
                metadata,
                spec.send_exemplars,
                spec.send_native_histograms,
                spec.send_metadata,
                &mut scratch,
            ),
            WireProto::V2 => encode_rw_v2_fast(
                flat,
                flat_range,
                samples,
                histograms,
                exemplars,
                metadata,
                spec.send_exemplars,
                spec.send_native_histograms,
                spec.send_metadata,
                &mut scratch,
            ),
        }
        let compressed = scratch.compress_raw_buf(target_comp)?;
        scratch.trim_oversized();
        Ok(compressed)
    })?;

    Ok(QueuedBlock {
        proto: spec.proto,
        comp: spec.comp,
        samples: sample_count,
        histograms: hist_count,
        exemplars: ex_count,
        tenant,
        payload,
    })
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
    mem_queue: MemQueue,
    spool: DiskSpool,
    spool_tx: RwLock<Option<mpsc::Sender<QueuedBlock>>>,
    spool_queued: AtomicUsize,
    work_notify: Notify,
    recovery_notify: Notify,
    sleeping_workers: AtomicUsize,
    metrics: TargetMetrics,
    active_proto: AtomicU8,
    active_comp: AtomicU8,
    shutdown: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
}

impl TargetShared {
    #[inline]
    fn current_proto(&self) -> WireProto {
        WireProto::from_u8(self.active_proto.load(Ordering::Relaxed)).unwrap_or(WireProto::V1)
    }

    #[inline]
    fn current_comp(&self) -> WireComp {
        WireComp::from_u8(self.active_comp.load(Ordering::Relaxed)).unwrap_or(WireComp::Snappy)
    }

    #[inline]
    fn current_encode_spec(&self) -> EncodeSpec {
        EncodeSpec {
            proto: self.current_proto(),
            comp: self.current_comp(),
            send_exemplars: self.cfg.send_exemplars,
            send_native_histograms: self.cfg.send_native_histograms,
            send_metadata: self.cfg.send_metadata,
        }
    }

    fn encode_batch_borrowed(
        &self,
        tenant: Option<Box<str>>,
        batch: &AgentBatch,
    ) -> Result<QueuedBlock> {
        encode_spec_block(
            self.current_encode_spec(),
            tenant,
            EncodeBatchSlice {
                flat: &batch.flat,
                flat_range: 0..batch.flat.len(),
                samples: &batch.samples,
                histograms: &batch.histograms,
                exemplars: &batch.exemplars,
                metadata: &batch.metadata,
            },
        )
    }

    fn encode_samples_slice(
        &self,
        tenant: Option<Box<str>>,
        flat: &FlatBatch,
        flat_range: Range<usize>,
        samples: &[SeriesSample],
        metadata: &[SeriesMetadata],
    ) -> Result<QueuedBlock> {
        encode_spec_block(
            self.current_encode_spec(),
            tenant,
            EncodeBatchSlice {
                flat,
                flat_range,
                samples,
                histograms: &[],
                exemplars: &[],
                metadata,
            },
        )
    }

    /// Offload disk spooling onto this target's dedicated background blocking spooler task so a
    /// slow or dead disk NEVER head-of-line blocks sibling healthy fanout URLs!
    fn enqueue_spool_async(&self, block: QueuedBlock) {
        self.spool_queued.fetch_add(1, Ordering::AcqRel);
        let guard = self.spool_tx.read();
        if let Some(ref tx) = *guard {
            match tx.try_send(block) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Full(blk)) => {
                    drop(guard);
                    self.spool_queued.fetch_sub(1, Ordering::AcqRel);
                    self.spill_to_spool(&blk);
                    self.work_notify.notify_one();
                    return;
                }
                Err(mpsc::error::TrySendError::Closed(blk)) => {
                    drop(guard);
                    self.spool_queued.fetch_sub(1, Ordering::AcqRel);
                    self.spill_to_spool(&blk);
                    return;
                }
            }
        }
        drop(guard);
        self.spool_queued.fetch_sub(1, Ordering::AcqRel);
        self.spill_to_spool(&block);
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
        let queued = self.spool_queued.load(Ordering::Relaxed) as u64;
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
            spool_pending_frames: sp.pending_frames.saturating_add(queued),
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

#[derive(Default)]
struct BatchAccumulator {
    batch: AgentBatch,
    est_bytes: usize,
}

impl BatchAccumulator {
    #[inline]
    fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }

    #[inline]
    fn push_sample(&mut self, sample: SeriesSample) -> usize {
        let added = sample.estimate_bytes();
        self.est_bytes = self.est_bytes.saturating_add(added);
        self.batch.samples.push(sample);
        added
    }

    #[inline]
    fn push_histogram(&mut self, hist: SeriesHistogram) -> usize {
        let added = hist.estimate_bytes();
        self.est_bytes = self.est_bytes.saturating_add(added);
        self.batch.histograms.push(hist);
        added
    }

    #[inline]
    fn push_exemplar(&mut self, ex: SeriesExemplar) -> usize {
        let added = ex.estimate_bytes();
        self.est_bytes = self.est_bytes.saturating_add(added);
        self.batch.exemplars.push(ex);
        added
    }

    #[inline]
    fn push_metadata(&mut self, meta: SeriesMetadata) -> usize {
        let added = meta.estimate_bytes();
        self.est_bytes = self.est_bytes.saturating_add(added);
        self.batch.metadata.push(meta);
        added
    }

    #[inline]
    fn extend_batch(&mut self, other: AgentBatch) -> usize {
        let added = other
            .estimate_bytes()
            .saturating_sub(std::mem::size_of::<AgentBatch>());
        self.est_bytes = self.est_bytes.saturating_add(added);
        self.batch.extend(other);
        added
    }

    #[inline]
    fn should_flush(&self, cfg: &RemoteWriteConfig) -> bool {
        self.batch.observation_count() >= cfg.max_block_samples
            || (self
                .est_bytes
                .saturating_add(std::mem::size_of::<AgentBatch>()) as u64)
                >= cfg.max_block_bytes
    }

    #[inline]
    fn take(&mut self) -> (AgentBatch, usize) {
        let bytes = self.est_bytes;
        self.est_bytes = 0;
        (std::mem::take(&mut self.batch), bytes)
    }
}

/// Global byte-capped per-tenant batch buffer table keeping 100+ tenants strictly bounded in RSS!
struct PendingBuffers {
    default_tenant: BatchAccumulator,
    by_tenant: HashMap<Box<str>, BatchAccumulator>,
    total_est_bytes: usize,
    max_total_buffered_bytes: usize,
}

impl PendingBuffers {
    fn new(cfg: &RemoteWriteConfig) -> Self {
        let max_total_buffered_bytes =
            ((cfg.max_block_bytes as usize).saturating_mul(2)).max(8 << 20);
        Self {
            default_tenant: BatchAccumulator::default(),
            by_tenant: HashMap::new(),
            total_est_bytes: 0,
            max_total_buffered_bytes,
        }
    }

    fn enforce_global_cap(&mut self, ready: &mut Vec<(Option<Box<str>>, AgentBatch)>) {
        while self.total_est_bytes > self.max_total_buffered_bytes {
            // Find largest tenant accumulator (or default_tenant) and pop it immediately!
            let mut best_bytes = self.default_tenant.est_bytes;
            let mut best_key: Option<Box<str>> = None;
            for (k, acc) in &self.by_tenant {
                if acc.est_bytes > best_bytes {
                    best_bytes = acc.est_bytes;
                    best_key = Some(k.clone());
                }
            }
            if best_bytes == 0 {
                self.total_est_bytes = 0;
                break;
            }
            match best_key {
                Some(k) => {
                    if let Some(mut acc) = self.by_tenant.remove(&k) {
                        let (b, freed) = acc.take();
                        self.total_est_bytes = self.total_est_bytes.saturating_sub(freed);
                        if !b.is_empty() {
                            ready.push((Some(k), b));
                        }
                    } else {
                        break;
                    }
                }
                None => {
                    let (b, freed) = self.default_tenant.take();
                    self.total_est_bytes = self.total_est_bytes.saturating_sub(freed);
                    if !b.is_empty() {
                        ready.push((None, b));
                    }
                }
            }
        }
    }

    fn merge_tenant_batch(
        &mut self,
        tenant: Option<Box<str>>,
        batch: AgentBatch,
        cfg: &RemoteWriteConfig,
        ready: &mut Vec<(Option<Box<str>>, AgentBatch)>,
    ) {
        if batch.is_empty() {
            return;
        }
        match tenant {
            None => {
                let added = self.default_tenant.extend_batch(batch);
                self.total_est_bytes = self.total_est_bytes.saturating_add(added);
                if self.default_tenant.should_flush(cfg) {
                    let (full, freed) = self.default_tenant.take();
                    self.total_est_bytes = self.total_est_bytes.saturating_sub(freed);
                    ready.push((None, full));
                }
            }
            Some(tk) => {
                let should_pop = if let Some(acc) = self.by_tenant.get_mut(&*tk) {
                    let added = acc.extend_batch(batch);
                    self.total_est_bytes = self.total_est_bytes.saturating_add(added);
                    acc.should_flush(cfg)
                } else {
                    let mut acc = BatchAccumulator::default();
                    let added = acc.extend_batch(batch);
                    self.total_est_bytes = self.total_est_bytes.saturating_add(added);
                    let flush_now = acc.should_flush(cfg);
                    if flush_now {
                        let (full, freed) = acc.take();
                        self.total_est_bytes = self.total_est_bytes.saturating_sub(freed);
                        ready.push((Some(tk), full));
                        self.enforce_global_cap(ready);
                        return;
                    }
                    self.by_tenant.insert(tk.clone(), acc);
                    false
                };
                if should_pop && let Some(mut acc) = self.by_tenant.remove(&*tk) {
                    let (full, freed) = acc.take();
                    self.total_est_bytes = self.total_est_bytes.saturating_sub(freed);
                    ready.push((Some(tk), full));
                }
            }
        }
        self.enforce_global_cap(ready);
    }

    fn drain_all(&mut self) -> Vec<(Option<Box<str>>, AgentBatch)> {
        let mut out = Vec::with_capacity(self.by_tenant.len() + 1);
        if !self.default_tenant.is_empty() {
            let (b, _) = self.default_tenant.take();
            out.push((None, b));
        }
        for (k, mut acc) in std::mem::take(&mut self.by_tenant) {
            if !acc.is_empty() {
                let (b, _) = acc.take();
                out.push((Some(k), b));
            }
        }
        self.total_est_bytes = 0;
        out
    }
}

/// An isolated Remote Write destination worker pool with its own relabeling, batching,
/// bounded memory queue, async `ZMSPOOL1` disk spooler, and concurrent HTTP senders.
pub struct RemoteWriteTarget {
    shared: Arc<TargetShared>,
    buffers: Arc<Mutex<PendingBuffers>>,
    flush_task: Mutex<Option<JoinHandle<()>>>,
    spool_writer_task: Mutex<Option<JoinHandle<()>>>,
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
        let has_initial_spool = spool.has_ready_item();

        let spool_chan_cap = cfg.max_inmemory_blocks.clamp(256, 1024);
        let (spool_tx, mut spool_rx) = mpsc::channel::<QueuedBlock>(spool_chan_cap);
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
            mem_queue: MemQueue::new(cfg.max_inmemory_blocks),
            spool,
            spool_tx: RwLock::new(Some(spool_tx)),
            spool_queued: AtomicUsize::new(0),
            work_notify: Notify::new(),
            recovery_notify: Notify::new(),
            sleeping_workers: AtomicUsize::new(0),
            metrics: TargetMetrics::default(),
            active_proto: AtomicU8::new(init_proto as u8),
            active_comp: AtomicU8::new(init_comp as u8),
            shutdown: AtomicBool::new(false),
            shutdown_tx,
        });

        // Dedicated background blocking spooler task offloading disk I/O off caller/fanout threads.
        let spool_shared = Arc::clone(&shared);
        let spool_writer_task = tokio::task::spawn_blocking(move || {
            while let Some(block) = spool_rx.blocking_recv() {
                spool_shared.spill_to_spool(&block);
                spool_shared.spool_queued.fetch_sub(1, Ordering::AcqRel);
                spool_shared.work_notify.notify_one();
            }
        });

        let buffers = Arc::new(Mutex::new(PendingBuffers::new(&cfg)));

        // Periodic flush timer draining partial per-tenant batch buffers concurrently!
        let flush_shared = Arc::clone(&shared);
        let flush_buffers = Arc::clone(&buffers);
        let flush_interval = cfg.flush_interval;
        let mut flush_shutdown_rx = shared.shutdown_tx.subscribe();
        let flush_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(flush_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                if *flush_shutdown_rx.borrow() {
                    flush_pending_buffers_concurrent(&flush_shared, &flush_buffers).await;
                    break;
                }
                tokio::select! {
                    biased;
                    _ = wait_shutdown(&mut flush_shutdown_rx) => {
                        flush_pending_buffers_concurrent(&flush_shared, &flush_buffers).await;
                        break;
                    }
                    _ = interval.tick() => {
                        flush_pending_buffers_concurrent(&flush_shared, &flush_buffers).await;
                    }
                }
            }
        });

        let mut sender_tasks = Vec::with_capacity(cfg.queues);
        for _ in 0..cfg.queues {
            let w_shared = Arc::clone(&shared);
            let w_shutdown_rx = shared.shutdown_tx.subscribe();
            sender_tasks.push(tokio::spawn(async move {
                sender_worker_loop(w_shared, w_shutdown_rx).await;
            }));
        }
        if has_initial_spool {
            shared.work_notify.notify_waiters();
        }

        Ok(Arc::new(Self {
            shared,
            buffers,
            flush_task: Mutex::new(Some(flush_task)),
            spool_writer_task: Mutex::new(Some(spool_writer_task)),
            sender_tasks: Mutex::new(sender_tasks),
        }))
    }

    /// Push an owned batch into this target with zero `Label`/`String` cloning.
    pub fn push_owned(&self, mut batch: AgentBatch) {
        if batch.is_empty() || self.shared.shutdown.load(Ordering::Relaxed) {
            return;
        }
        let cfg = &self.shared.cfg;
        if !cfg.send_native_histograms {
            batch.histograms.clear();
        }
        if !cfg.send_exemplars {
            batch.exemplars.clear();
        }
        if !cfg.send_metadata {
            batch.metadata.clear();
        }
        if batch.is_empty() {
            return;
        }

        let relabel = &self.shared.relabel;
        let tenant_label = cfg.tenant_label.as_deref();

        // Lock-free direct encode fast path for sizable batches with no relabel or tenant routing.
        if relabel.is_empty() && tenant_label.is_none() {
            let direct_threshold = direct_encode_threshold(cfg);
            let obs = batch.observation_count();
            if obs >= direct_threshold {
                push_direct_owned(&self.shared, &self.buffers, batch, direct_threshold);
                return;
            }
        }

        // Run write_relabel_configs in-place OUTSIDE `buffers.lock()`.
        if !relabel.is_empty() {
            let _ = relabel.apply_flat(&mut batch.flat);
            batch.samples.retain_mut(|s| relabel.apply(&mut s.labels));
            batch
                .histograms
                .retain_mut(|h| relabel.apply(&mut h.labels));
            batch
                .exemplars
                .retain_mut(|e| relabel.apply(&mut e.series_labels));
            if batch.is_empty() {
                return;
            }
        }

        if let Some(tkey) = tenant_label {
            push_partitioned_owned(&self.shared, &self.buffers, batch, tkey);
            return;
        }

        let mut ready_blocks: Vec<(Option<Box<str>>, AgentBatch)> = Vec::new();
        {
            let mut bufs = self.buffers.lock();
            accumulate_unpartitioned_owned(&mut bufs, batch, cfg, &mut ready_blocks);
        }
        for (tenant, full_batch) in ready_blocks {
            enqueue_or_spill_owned(&self.shared, tenant, full_batch);
        }
    }

    /// Push a borrowed batch into this target (non-blocking).
    pub fn push(&self, batch: &AgentBatch) {
        if batch.is_empty() || self.shared.shutdown.load(Ordering::Relaxed) {
            return;
        }
        let cfg = &self.shared.cfg;
        let relabel = &self.shared.relabel;
        let tenant_label = cfg.tenant_label.as_deref();

        // Direct zero-clone borrowed fast path when no relabel/tenant routing and fits in one block.
        if relabel.is_empty() && tenant_label.is_none() {
            let obs = batch.sample_count()
                + if cfg.send_native_histograms {
                    batch.histograms.len()
                } else {
                    0
                }
                + if cfg.send_exemplars {
                    batch.exemplars.len()
                } else {
                    0
                };
            let direct_threshold = direct_encode_threshold(cfg);
            if obs >= direct_threshold
                && obs <= cfg.max_block_samples
                && (batch.estimate_bytes() as u64) <= cfg.max_block_bytes
            {
                enqueue_or_spill_borrowed(&self.shared, None, batch);
                return;
            }
        }

        // Convert/filter borrowed batch outside `buffers.lock()`.
        let mut owned = AgentBatch {
            samples: batch.samples.clone(),
            flat: batch.flat.clone(),
            histograms: if cfg.send_native_histograms {
                batch.histograms.clone()
            } else {
                Vec::new()
            },
            exemplars: if cfg.send_exemplars {
                batch.exemplars.clone()
            } else {
                Vec::new()
            },
            metadata: if cfg.send_metadata {
                batch.metadata.clone()
            } else {
                Vec::new()
            },
        };
        if !relabel.is_empty() {
            let _ = relabel.apply_flat(&mut owned.flat);
            owned.samples.retain_mut(|s| relabel.apply(&mut s.labels));
            owned
                .histograms
                .retain_mut(|h| relabel.apply(&mut h.labels));
            owned
                .exemplars
                .retain_mut(|e| relabel.apply(&mut e.series_labels));
            if owned.is_empty() {
                return;
            }
        }

        if let Some(tkey) = tenant_label {
            push_partitioned_owned(&self.shared, &self.buffers, owned, tkey);
            return;
        }

        let mut ready_blocks: Vec<(Option<Box<str>>, AgentBatch)> = Vec::new();
        {
            let mut bufs = self.buffers.lock();
            accumulate_unpartitioned_owned(&mut bufs, owned, cfg, &mut ready_blocks);
        }
        for (tenant, full_batch) in ready_blocks {
            enqueue_or_spill_owned(&self.shared, tenant, full_batch);
        }
    }

    /// Immediately flush any buffered partial blocks into the dispatch queue / spool.
    pub fn flush(&self) {
        flush_pending_buffers_sync(&self.shared, &self.buffers);
    }

    /// Return a live observability snapshot for this target.
    pub fn status(&self) -> RemoteWriteStatus {
        self.shared.status()
    }

    /// Gracefully flush buffered data, wait up to `shutdown_grace` for inflight sends,
    /// drain async spooler queue, and persist any undelivered memory blocks into `ZMSPOOL1`.
    pub async fn shutdown(&self) {
        self.shared.shutdown.store(true, Ordering::Release);
        flush_pending_buffers_sync(&self.shared, &self.buffers);
        let _ = self.shared.shutdown_tx.send(true);
        self.shared.work_notify.notify_waiters();
        self.shared.recovery_notify.notify_waiters();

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

        // Close async spool channel and wait for background spooler thread to flush all pending blocks!
        {
            let _closed = self.shared.spool_tx.write().take();
        }
        let spool_writer = self.spool_writer_task.lock().take();
        if let Some(h) = spool_writer {
            let _ = h.await;
        }

        // Spill any undelivered in-memory blocks before closing spool for zero data loss.
        for rem in self.shared.mem_queue.drain_all() {
            self.shared
                .metrics
                .pending_inmemory_blocks
                .fetch_sub(1, Ordering::Relaxed);
            self.shared.spill_to_spool(&rem);
        }
        self.shared.spool.close();
        let _ = self.shared.spool.sync();
    }
}

/// Manages a fanout of completely isolated [`RemoteWriteTarget`] workers (one per URL)
/// with shared multi-URL encoding and zero-reencode pass-through support.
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

    /// Returns `true` if ALL fanout targets match `(proto, comp)` with empty `write_relabel`
    /// and no `tenant_label`, enabling validated zero-reencode pass-through.
    #[inline]
    pub(crate) fn can_passthrough_all(&self, proto: WireProto, comp: WireComp) -> bool {
        if self.targets.is_empty() {
            return false;
        }
        self.targets.iter().all(|t| {
            !t.shared.shutdown.load(Ordering::Relaxed)
                && t.shared.relabel.is_empty()
                && t.shared.cfg.tenant_label.is_none()
                && t.shared.current_proto() == proto
                && t.shared.current_comp() == comp
        })
    }

    /// Forward a validated pre-encoded compressed Remote Write block directly to all matching
    /// targets with O(1) `Bytes::clone()` and zero re-encoding. Returns `false` if any target
    /// requires filtering/chunking/re-encoding so the caller can fall back to normal decode.
    pub(crate) fn try_push_passthrough(&self, block: &PassthroughBlock) -> bool {
        if self.targets.is_empty() {
            return false;
        }
        let obs = (block.samples as usize).saturating_add(block.histograms as usize);
        for t in &self.targets {
            let s = &t.shared;
            if s.shutdown.load(Ordering::Relaxed)
                || !s.relabel.is_empty()
                || s.cfg.tenant_label.is_some()
                || s.current_proto() != block.proto
                || s.current_comp() != block.comp
                || (block.histograms > 0 && !s.cfg.send_native_histograms)
                || (block.exemplars > 0 && !s.cfg.send_exemplars)
                || (block.has_metadata && !s.cfg.send_metadata)
                || obs < direct_encode_threshold(&s.cfg)
                || obs > s.cfg.max_block_samples
                || (block.raw_bytes as u64) > s.cfg.max_block_bytes
            {
                return false;
            }
        }
        let qb = QueuedBlock {
            proto: block.proto,
            comp: block.comp,
            samples: block.samples,
            histograms: block.histograms,
            exemplars: block.exemplars,
            tenant: None,
            payload: block.payload.clone(),
        };
        let last = self.targets.len() - 1;
        for t in &self.targets[..last] {
            enqueue_block(&t.shared, qb.clone());
        }
        enqueue_block(&self.targets[last].shared, qb);
        true
    }

    /// Fan out an owned batch to every isolated Remote Write destination without blocking.
    ///
    /// Targets sharing identical `(proto, comp, send_*, empty write_relabel, no tenant_label)`
    /// encode & compress the payload **ONCE** and share O(1) `Bytes::clone()` across all URLs!
    pub fn push_owned(&self, batch: AgentBatch) {
        if batch.is_empty() || self.targets.is_empty() {
            return;
        }
        if self.targets.len() == 1 {
            self.targets[0].push_owned(batch);
            return;
        }
        self.fanout_shared(&batch);
    }

    /// Fan out a borrowed batch to every isolated Remote Write destination without blocking,
    /// sharing encoding & compression across targets with identical wire specs.
    pub fn push(&self, batch: &AgentBatch) {
        if batch.is_empty() || self.targets.is_empty() {
            return;
        }
        if self.targets.len() == 1 {
            self.targets[0].push(batch);
            return;
        }
        self.fanout_shared(batch);
    }

    fn fanout_shared(&self, batch: &AgentBatch) {
        let est_bytes = batch.estimate_bytes() as u64;
        // Group eligible targets sharing identical live wire encoding specification.
        let mut groups: SmallVec<[(EncodeSpec, SmallVec<[usize; 4]>); 4]> = SmallVec::new();
        let mut ungrouped: SmallVec<[usize; 4]> = SmallVec::new();

        for (idx, target) in self.targets.iter().enumerate() {
            let s = &target.shared;
            if s.shutdown.load(Ordering::Relaxed) {
                continue;
            }
            let obs = batch.sample_count()
                + if s.cfg.send_native_histograms {
                    batch.histograms.len()
                } else {
                    0
                }
                + if s.cfg.send_exemplars {
                    batch.exemplars.len()
                } else {
                    0
                };
            let fits_single = obs <= s.cfg.max_block_samples && est_bytes <= s.cfg.max_block_bytes;
            let chunkable_samples_only = batch.histograms.is_empty() && batch.exemplars.is_empty();
            let eligible = s.relabel.is_empty()
                && s.cfg.tenant_label.is_none()
                && obs >= direct_encode_threshold(&s.cfg)
                && (fits_single || chunkable_samples_only);

            if !eligible {
                ungrouped.push(idx);
                continue;
            }
            let spec = s.current_encode_spec();
            if let Some((_, list)) = groups.iter_mut().find(|(k, _)| *k == spec) {
                list.push(idx);
            } else {
                let mut list = SmallVec::new();
                list.push(idx);
                groups.push((spec, list));
            }
        }

        // Encode & compress ONCE per shared EncodeSpec group (chunking large sample-only batches
        // by the group's tightest block limit) and fan out O(1) `Bytes::clone()`!
        for (spec, target_indices) in groups {
            let min_max_samples = target_indices
                .iter()
                .map(|&i| self.targets[i].shared.cfg.max_block_samples.max(1))
                .min()
                .unwrap_or(1);
            let min_max_bytes = target_indices
                .iter()
                .map(|&i| self.targets[i].shared.cfg.max_block_bytes.max(1024))
                .min()
                .unwrap_or(1024);

            let total_obs = batch.sample_count()
                + if spec.send_native_histograms {
                    batch.histograms.len()
                } else {
                    0
                }
                + if spec.send_exemplars {
                    batch.exemplars.len()
                } else {
                    0
                };

            let fanout_block = |res: Result<QueuedBlock>, err_samples: usize| match res {
                Ok(block) => {
                    let last = target_indices.len() - 1;
                    for &tidx in &target_indices[..last] {
                        enqueue_block(&self.targets[tidx].shared, block.clone());
                    }
                    enqueue_block(&self.targets[target_indices[last]].shared, block);
                }
                Err(err) => {
                    let sc = err_samples as u64;
                    let msg = format!("encode failed: {err}");
                    for &tidx in &target_indices {
                        let s = &self.targets[tidx].shared;
                        s.metrics.dropped_samples.fetch_add(sc, Ordering::Relaxed);
                        s.metrics.set_error(msg.clone());
                    }
                }
            };

            if total_obs <= min_max_samples && est_bytes <= min_max_bytes {
                fanout_block(
                    encode_spec_block(
                        spec,
                        None,
                        EncodeBatchSlice {
                            flat: &batch.flat,
                            flat_range: 0..batch.flat.len(),
                            samples: &batch.samples,
                            histograms: &batch.histograms,
                            exemplars: &batch.exemplars,
                            metadata: &batch.metadata,
                        },
                    ),
                    batch.sample_count(),
                );
            } else {
                // Chunk large sample-only batch cleanly so every target receives bounded blocks
                // while still encoding & compressing ONCE across all sibling URLs.
                let total_samples = batch.sample_count().max(1);
                let avg_bytes = (est_bytes as usize / total_samples).max(64);
                let byte_cap_samples = (min_max_bytes as usize / avg_bytes).max(1);
                let chunk_len = min_max_samples.min(byte_cap_samples).max(1);
                let mut sent_meta = false;

                let mut f_start = 0;
                while f_start < batch.flat.len() {
                    let f_end = (f_start + chunk_len).min(batch.flat.len());
                    let meta = if !sent_meta {
                        sent_meta = true;
                        batch.metadata.as_slice()
                    } else {
                        &[]
                    };
                    fanout_block(
                        encode_spec_block(
                            spec,
                            None,
                            EncodeBatchSlice {
                                flat: &batch.flat,
                                flat_range: f_start..f_end,
                                samples: &[],
                                histograms: &[],
                                exemplars: &[],
                                metadata: meta,
                            },
                        ),
                        f_end - f_start,
                    );
                    f_start = f_end;
                }

                let mut l_start = 0;
                while l_start < batch.samples.len() {
                    let l_end = (l_start + chunk_len).min(batch.samples.len());
                    let meta = if !sent_meta {
                        sent_meta = true;
                        batch.metadata.as_slice()
                    } else {
                        &[]
                    };
                    fanout_block(
                        encode_spec_block(
                            spec,
                            None,
                            EncodeBatchSlice {
                                flat: &batch.flat,
                                flat_range: 0..0,
                                samples: &batch.samples[l_start..l_end],
                                histograms: &[],
                                exemplars: &[],
                                metadata: meta,
                            },
                        ),
                        l_end - l_start,
                    );
                    l_start = l_end;
                }
            }
        }

        for tidx in ungrouped {
            self.targets[tidx].push(batch);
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

#[inline]
fn direct_encode_threshold(cfg: &RemoteWriteConfig) -> usize {
    let quarter = (cfg.max_block_samples / 4).max(1);
    let floor = cfg.max_block_samples.clamp(1, 64);
    quarter.min(1024).max(floor)
}

#[inline]
fn extract_tenant_str<'a>(labels: &'a [Label], tenant_key: &str) -> Option<&'a str> {
    let val = get_label(labels, tenant_key)?;
    if val.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(val)
}

#[inline]
fn extract_tenant_flat<'a>(
    flat: &'a FlatBatch,
    sample_idx: usize,
    tenant_key: &str,
) -> Option<&'a str> {
    let val = flat.get_label(sample_idx, tenant_key)?;
    if val.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(val)
}

/// Partition an incoming batch by `&str` tenant OUTSIDE `buffers.lock()`, then briefly acquire
/// `buffers.lock()` only to merge per-tenant accumulators and enforce the global memory cap,
/// finally encoding & compressing all ready tenant blocks concurrently OUTSIDE `buffers.lock()`!
fn push_partitioned_owned(
    shared: &Arc<TargetShared>,
    buffers: &Arc<Mutex<PendingBuffers>>,
    batch: AgentBatch,
    tenant_key: &str,
) {
    let cfg = &shared.cfg;
    let mut ready_blocks: Vec<(Option<Box<str>>, AgentBatch)> = Vec::new();
    let mut partitioned: HashMap<Option<Box<str>>, AgentBatch> = HashMap::new();

    // 1. Partition flat samples by `&str` tenant OUTSIDE `buffers.lock()` with 1 `Box<str>` per
    // unique tenant in this batch (NOT per sample!).
    if !batch.flat.is_empty() {
        let mut flat_indices: HashMap<Option<&str>, Vec<usize>> = HashMap::new();
        for i in 0..batch.flat.len() {
            let tenant = extract_tenant_flat(&batch.flat, i, tenant_key);
            flat_indices.entry(tenant).or_default().push(i);
        }
        // Fast single-tenant move when the entire incoming flat batch belongs to 1 tenant!
        let single_tenant = if flat_indices.len() == 1 {
            flat_indices.keys().next().map(|k| k.map(Box::<str>::from))
        } else {
            None
        };
        if let Some(tk) = single_tenant {
            drop(flat_indices);
            let entry = partitioned.entry(tk).or_default();
            entry.flat = batch.flat;
        } else {
            for (t_opt, indices) in flat_indices {
                let tk = t_opt.map(Box::<str>::from);
                let entry = partitioned.entry(tk).or_default();
                entry.flat.samples.reserve(indices.len());
                for idx in indices {
                    entry.flat.copy_sample_from(&batch.flat, idx);
                }
            }
        }
    }

    // 2. Partition legacy samples OUTSIDE `buffers.lock()`.
    if !batch.samples.is_empty() {
        for s in batch.samples {
            let tk = extract_tenant_str(&s.labels, tenant_key).map(Box::<str>::from);
            partitioned.entry(tk).or_default().samples.push(s);
        }
    }
    for h in batch.histograms {
        let tk = extract_tenant_str(&h.labels, tenant_key).map(Box::<str>::from);
        partitioned.entry(tk).or_default().histograms.push(h);
    }
    for e in batch.exemplars {
        let tk = extract_tenant_str(&e.series_labels, tenant_key).map(Box::<str>::from);
        partitioned.entry(tk).or_default().exemplars.push(e);
    }

    // Attach metadata to partitioned tenants if any.
    if !batch.metadata.is_empty() {
        if partitioned.is_empty() {
            partitioned.entry(None).or_default().metadata = batch.metadata;
        } else {
            let it = partitioned.values_mut();
            let count = it.len();
            for (i, b) in it.enumerate() {
                if i + 1 == count {
                    b.metadata = batch.metadata;
                    break;
                } else {
                    b.metadata.clone_from(&batch.metadata);
                }
            }
        }
    }

    // Any tenant partition that already meets `max_block_samples` or `max_block_bytes`
    // bypasses `buffers.lock()` completely!
    let mut to_buffer: Vec<(Option<Box<str>>, AgentBatch)> = Vec::with_capacity(partitioned.len());
    for (tk, b) in partitioned {
        let obs = b.observation_count();
        let bytes = b.estimate_bytes() as u64;
        if obs >= cfg.max_block_samples || bytes >= cfg.max_block_bytes {
            ready_blocks.push((tk, b));
        } else if !b.is_empty() {
            to_buffer.push((tk, b));
        }
    }

    if !to_buffer.is_empty() {
        let mut bufs = buffers.lock();
        for (tk, b) in to_buffer {
            bufs.merge_tenant_batch(tk, b, cfg, &mut ready_blocks);
        }
    }

    // Encode & compress all ready tenant blocks concurrently OUTSIDE `buffers.lock()`!
    for (tenant, full_batch) in ready_blocks {
        enqueue_or_spill_split_owned(shared, tenant, full_batch);
    }
}

fn accumulate_unpartitioned_owned(
    bufs: &mut PendingBuffers,
    batch: AgentBatch,
    cfg: &RemoteWriteConfig,
    ready_blocks: &mut Vec<(Option<Box<str>>, AgentBatch)>,
) {
    if !batch.flat.is_empty()
        && batch.samples.is_empty()
        && batch.histograms.is_empty()
        && batch.exemplars.is_empty()
    {
        bufs.merge_tenant_batch(None, batch, cfg, ready_blocks);
        return;
    }

    if !batch.flat.is_empty() {
        let mut fb = AgentBatch::new();
        fb.flat = batch.flat;
        bufs.merge_tenant_batch(None, fb, cfg, ready_blocks);
    }
    for s in batch.samples {
        let added = bufs.default_tenant.push_sample(s);
        bufs.total_est_bytes = bufs.total_est_bytes.saturating_add(added);
        if bufs.default_tenant.should_flush(cfg) {
            let (full, freed) = bufs.default_tenant.take();
            bufs.total_est_bytes = bufs.total_est_bytes.saturating_sub(freed);
            ready_blocks.push((None, full));
        }
    }
    for h in batch.histograms {
        let added = bufs.default_tenant.push_histogram(h);
        bufs.total_est_bytes = bufs.total_est_bytes.saturating_add(added);
        if bufs.default_tenant.should_flush(cfg) {
            let (full, freed) = bufs.default_tenant.take();
            bufs.total_est_bytes = bufs.total_est_bytes.saturating_sub(freed);
            ready_blocks.push((None, full));
        }
    }
    for e in batch.exemplars {
        let added = bufs.default_tenant.push_exemplar(e);
        bufs.total_est_bytes = bufs.total_est_bytes.saturating_add(added);
        if bufs.default_tenant.should_flush(cfg) {
            let (full, freed) = bufs.default_tenant.take();
            bufs.total_est_bytes = bufs.total_est_bytes.saturating_sub(freed);
            ready_blocks.push((None, full));
        }
    }
    for m in batch.metadata {
        let added = bufs.default_tenant.push_metadata(m);
        bufs.total_est_bytes = bufs.total_est_bytes.saturating_add(added);
    }
    bufs.enforce_global_cap(ready_blocks);
}

/// Encode & enqueue a sizable owned batch directly outside `buffers.lock()`, chunking oversized
/// batches into block-sized zero-copy slices while coalescing tiny remainders into `buffers`.
fn push_direct_owned(
    shared: &Arc<TargetShared>,
    buffers: &Arc<Mutex<PendingBuffers>>,
    mut batch: AgentBatch,
    direct_threshold: usize,
) {
    let cfg = &shared.cfg;
    let obs = batch.observation_count();
    if obs <= cfg.max_block_samples && (batch.estimate_bytes() as u64) <= cfg.max_block_bytes {
        enqueue_or_spill_owned(shared, None, batch);
        return;
    }

    // Zero-copy range chunking for scalar-only flat batches (e.g. 50k-series scrapes split into 5 x 10k).
    if batch.samples.is_empty() && batch.histograms.is_empty() && batch.exemplars.is_empty() {
        let max_samples = cfg.max_block_samples.max(1);
        let max_bytes = cfg.max_block_bytes;
        let total = batch.flat.len();
        let avg_bytes_per_sample = (batch.flat.estimate_bytes() / total.max(1)).max(48) as u64;
        let by_bytes = (max_bytes / avg_bytes_per_sample).max(1) as usize;
        let chunk_cap = max_samples.min(by_bytes).max(1);
        let mut start = 0usize;

        while start < total {
            let end = (start + chunk_cap).min(total);
            let chunk_len = end - start;
            if end < total || chunk_len >= direct_threshold {
                match shared.encode_samples_slice(
                    None,
                    &batch.flat,
                    start..end,
                    &[],
                    &batch.metadata,
                ) {
                    Ok(block) => enqueue_block(shared, block),
                    Err(err) => {
                        shared
                            .metrics
                            .dropped_samples
                            .fetch_add(chunk_len as u64, Ordering::Relaxed);
                        shared.metrics.set_error(format!("encode failed: {err}"));
                    }
                }
                start = end;
            } else {
                break;
            }
        }

        if start < total {
            let mut rem = AgentBatch {
                samples: Vec::new(),
                flat: FlatBatch::with_capacity(
                    (total - start) * 64,
                    (total - start) * 6,
                    total - start,
                ),
                histograms: Vec::new(),
                exemplars: Vec::new(),
                metadata: batch.metadata,
            };
            for i in start..total {
                rem.flat.copy_sample_from(&batch.flat, i);
            }
            let mut ready_blocks = Vec::new();
            {
                let mut bufs = buffers.lock();
                accumulate_unpartitioned_owned(&mut bufs, rem, cfg, &mut ready_blocks);
            }
            for (tenant, full_batch) in ready_blocks {
                enqueue_or_spill_owned(shared, tenant, full_batch);
            }
        }
        return;
    }

    // Legacy slice chunking when batch only has legacy scalar samples.
    if batch.flat.is_empty() && batch.histograms.is_empty() && batch.exemplars.is_empty() {
        let max_samples = cfg.max_block_samples.max(1);
        let max_bytes = cfg.max_block_bytes;
        let base_overhead = std::mem::size_of::<AgentBatch>() as u64;
        let total = batch.samples.len();
        let mut start = 0usize;

        while start < total {
            let mut end = start;
            let mut est_bytes = base_overhead;
            while end < total && (end - start) < max_samples {
                let s_bytes = batch.samples[end].estimate_bytes() as u64;
                if end > start && est_bytes.saturating_add(s_bytes) > max_bytes {
                    break;
                }
                est_bytes = est_bytes.saturating_add(s_bytes);
                end += 1;
                if est_bytes >= max_bytes {
                    break;
                }
            }
            let chunk_len = end - start;
            let is_full_chunk = chunk_len >= max_samples || est_bytes >= max_bytes;
            if is_full_chunk || chunk_len >= direct_threshold {
                match shared.encode_samples_slice(
                    None,
                    &batch.flat,
                    0..0,
                    &batch.samples[start..end],
                    &batch.metadata,
                ) {
                    Ok(block) => enqueue_block(shared, block),
                    Err(err) => {
                        shared
                            .metrics
                            .dropped_samples
                            .fetch_add(chunk_len as u64, Ordering::Relaxed);
                        shared.metrics.set_error(format!("encode failed: {err}"));
                    }
                }
                start = end;
            } else {
                break;
            }
        }

        if start < total {
            let rem = AgentBatch {
                samples: batch.samples.split_off(start),
                flat: FlatBatch::new(),
                histograms: Vec::new(),
                exemplars: Vec::new(),
                metadata: batch.metadata,
            };
            let mut ready_blocks = Vec::new();
            {
                let mut bufs = buffers.lock();
                accumulate_unpartitioned_owned(&mut bufs, rem, cfg, &mut ready_blocks);
            }
            for (tenant, full_batch) in ready_blocks {
                enqueue_or_spill_owned(shared, tenant, full_batch);
            }
        }
        return;
    }

    // General mixed batch (samples + histograms + exemplars).
    enqueue_or_spill_split_owned(shared, None, batch);
}

fn enqueue_or_spill_split_owned(
    shared: &Arc<TargetShared>,
    tenant: Option<Box<str>>,
    batch: AgentBatch,
) {
    let cfg = &shared.cfg;
    let obs = batch.observation_count();
    if obs <= cfg.max_block_samples && (batch.estimate_bytes() as u64) <= cfg.max_block_bytes {
        enqueue_or_spill_owned(shared, tenant, batch);
        return;
    }

    if batch.samples.is_empty() && batch.histograms.is_empty() && batch.exemplars.is_empty() {
        let max_samples = cfg.max_block_samples.max(1);
        let total = batch.flat.len();
        let avg_b = (batch.flat.estimate_bytes() / total.max(1)).max(48) as u64;
        let chunk_cap = max_samples
            .min((cfg.max_block_bytes / avg_b).max(1) as usize)
            .max(1);
        let mut start = 0usize;
        while start < total {
            let end = (start + chunk_cap).min(total);
            match shared.encode_samples_slice(
                tenant.clone(),
                &batch.flat,
                start..end,
                &[],
                &batch.metadata,
            ) {
                Ok(block) => enqueue_block(shared, block),
                Err(err) => {
                    shared
                        .metrics
                        .dropped_samples
                        .fetch_add((end - start) as u64, Ordering::Relaxed);
                    shared.metrics.set_error(format!("encode failed: {err}"));
                }
            }
            start = end;
        }
        return;
    }

    let metadata = batch.metadata;
    let mut acc = BatchAccumulator::default();
    if !batch.flat.is_empty() {
        let max_samples = cfg.max_block_samples.max(1);
        let total = batch.flat.len();
        let mut start = 0usize;
        while start < total {
            let end = (start + max_samples).min(total);
            match shared.encode_samples_slice(
                tenant.clone(),
                &batch.flat,
                start..end,
                &[],
                &metadata,
            ) {
                Ok(block) => enqueue_block(shared, block),
                Err(err) => {
                    shared
                        .metrics
                        .dropped_samples
                        .fetch_add((end - start) as u64, Ordering::Relaxed);
                    shared.metrics.set_error(format!("encode failed: {err}"));
                }
            }
            start = end;
        }
    }
    for s in batch.samples {
        acc.push_sample(s);
        if acc.should_flush(cfg) {
            let (mut chunk, _) = acc.take();
            if !metadata.is_empty() {
                chunk.metadata.clone_from(&metadata);
            }
            enqueue_or_spill_owned(shared, tenant.clone(), chunk);
        }
    }
    for h in batch.histograms {
        acc.push_histogram(h);
        if acc.should_flush(cfg) {
            let (mut chunk, _) = acc.take();
            if !metadata.is_empty() {
                chunk.metadata.clone_from(&metadata);
            }
            enqueue_or_spill_owned(shared, tenant.clone(), chunk);
        }
    }
    for e in batch.exemplars {
        acc.push_exemplar(e);
        if acc.should_flush(cfg) {
            let (mut chunk, _) = acc.take();
            if !metadata.is_empty() {
                chunk.metadata.clone_from(&metadata);
            }
            enqueue_or_spill_owned(shared, tenant.clone(), chunk);
        }
    }
    let (mut rem, _) = acc.take();
    if !metadata.is_empty() && !rem.is_empty() {
        rem.metadata = metadata;
    }
    if !rem.is_empty() {
        enqueue_or_spill_owned(shared, tenant, rem);
    }
}

fn flush_pending_buffers_sync(shared: &Arc<TargetShared>, buffers: &Arc<Mutex<PendingBuffers>>) {
    let drained = buffers.lock().drain_all();
    for (tenant, batch) in drained {
        enqueue_or_spill_split_owned(shared, tenant, batch);
    }
}

/// Concurrently encode & compress drained per-tenant blocks OUTSIDE `buffers.lock()` so 100+
/// tenants scale across worker cores instead of serializing on a single `flush_task`.
async fn flush_pending_buffers_concurrent(
    shared: &Arc<TargetShared>,
    buffers: &Arc<Mutex<PendingBuffers>>,
) {
    let drained = buffers.lock().drain_all();
    let count = drained.len();
    if count == 0 {
        return;
    }
    if count < 4 {
        for (tenant, batch) in drained {
            enqueue_or_spill_split_owned(shared, tenant, batch);
        }
        return;
    }

    let workers = count.min(4);
    let chunk_size = count.div_ceil(workers);
    let mut iter = drained.into_iter();
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let sub: Vec<(Option<Box<str>>, AgentBatch)> = iter.by_ref().take(chunk_size).collect();
        if sub.is_empty() {
            break;
        }
        let s = Arc::clone(shared);
        handles.push(tokio::spawn(async move {
            for (tenant, batch) in sub {
                enqueue_or_spill_split_owned(&s, tenant, batch);
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

fn enqueue_block(shared: &Arc<TargetShared>, block: QueuedBlock) {
    // If spool already has backlog or queued async writes, preserve FIFO order via async spooler!
    if shared.spool.has_pending() || shared.spool_queued.load(Ordering::Acquire) > 0 {
        shared.enqueue_spool_async(block);
        return;
    }

    match shared.mem_queue.try_push(block) {
        Ok(()) => {
            shared
                .metrics
                .pending_inmemory_blocks
                .fetch_add(1, Ordering::Relaxed);
            shared.work_notify.notify_one();
        }
        Err(blk) => {
            shared.enqueue_spool_async(blk);
        }
    }
}

fn enqueue_or_spill_owned(shared: &Arc<TargetShared>, tenant: Option<Box<str>>, batch: AgentBatch) {
    if batch.is_empty() {
        return;
    }
    let sample_count = batch.sample_count() as u64;
    let block = match shared.encode_batch_borrowed(tenant, &batch) {
        Ok(b) => b,
        Err(err) => {
            shared
                .metrics
                .dropped_samples
                .fetch_add(sample_count, Ordering::Relaxed);
            shared.metrics.set_error(format!("encode failed: {err}"));
            return;
        }
    };
    enqueue_block(shared, block);
}

fn enqueue_or_spill_borrowed(
    shared: &Arc<TargetShared>,
    tenant: Option<Box<str>>,
    batch: &AgentBatch,
) {
    if batch.is_empty() {
        return;
    }
    let block = match shared.encode_batch_borrowed(tenant, batch) {
        Ok(b) => b,
        Err(err) => {
            shared
                .metrics
                .dropped_samples
                .fetch_add(batch.sample_count() as u64, Ordering::Relaxed);
            shared.metrics.set_error(format!("encode failed: {err}"));
            return;
        }
    };
    enqueue_block(shared, block);
}

async fn sender_worker_loop(shared: Arc<TargetShared>, mut shutdown_rx: watch::Receiver<bool>) {
    let mut backoff = Duration::ZERO;
    loop {
        if *shutdown_rx.borrow() {
            for rem in shared.mem_queue.drain_all() {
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
                        notify_recovery_and_spool(&shared);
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
                        if sleep_or_recover_or_shutdown(&mut shutdown_rx, &shared, backoff).await {
                            backoff = Duration::ZERO;
                        }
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

        // Next pop from the non-contending bounded in-memory queue.
        if let Some(block) = shared.mem_queue.try_pop() {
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
                    notify_recovery_and_spool(&shared);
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
                    // Persist failed in-memory block into ZMSPOOL1 via async spooler!
                    shared.enqueue_spool_async(latest_block);
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    backoff = next_backoff(backoff, retry_after, &shared.opts);
                    if sleep_or_recover_or_shutdown(&mut shutdown_rx, &shared, backoff).await {
                        backoff = Duration::ZERO;
                    }
                }
                (SendOutcome::DowngradeAndRetry(_), latest_block) => {
                    shared.enqueue_spool_async(latest_block);
                }
            }
            continue;
        }

        // Both spool and memory queue are empty: park cleanly without holding any lock!
        let notified = shared.work_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if shared.spool.has_ready_item() || !shared.mem_queue.is_empty() {
            continue;
        }
        tokio::select! {
            biased;
            _ = wait_shutdown(&mut shutdown_rx) => {
                for rem in shared.mem_queue.drain_all() {
                    shared
                        .metrics
                        .pending_inmemory_blocks
                        .fetch_sub(1, Ordering::Relaxed);
                    shared.spill_to_spool(&rem);
                }
                break;
            }
            _ = &mut notified => {}
        }
    }
}

#[inline]
fn notify_recovery_and_spool(shared: &TargetShared) {
    if shared.sleeping_workers.load(Ordering::Acquire) > 0 {
        shared.recovery_notify.notify_waiters();
    }
    if shared.spool.has_ready_item() {
        shared.work_notify.notify_waiters();
    }
}

async fn deliver_with_downgrade(
    shared: &TargetShared,
    mut block: QueuedBlock,
) -> (SendOutcome, QueuedBlock) {
    for _ in 0..3 {
        match deliver_block(shared, &block).await {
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

async fn deliver_block(shared: &TargetShared, block: &QueuedBlock) -> SendOutcome {
    if let Some(ref rl) = shared.rate_limiter {
        rl.acquire(block.payload.len()).await;
    }

    let (ct_val, rw_ver_val) = match block.proto {
        WireProto::V1 => (
            HeaderValue::from_static(CONTENT_TYPE_RW_V1),
            HeaderValue::from_static("0.1.0"),
        ),
        WireProto::V2 => (
            HeaderValue::from_static(CONTENT_TYPE_RW_V2),
            HeaderValue::from_static("2.0.0"),
        ),
    };
    let auth_hv = match shared.auth.authorization_header() {
        Ok(v) => v,
        Err(err) => {
            return SendOutcome::Retryable {
                retry_after: None,
                reason: format!("auth header resolution failed: {err}"),
            };
        }
    };

    let mut req = shared
        .client
        .post(&shared.url)
        .header(CONTENT_TYPE, ct_val)
        .header(
            HeaderName::from_static("x-prometheus-remote-write-version"),
            rw_ver_val,
        )
        .header(
            CONTENT_ENCODING,
            HeaderValue::from_static(block.comp.as_header()),
        );

    if !shared.static_headers.is_empty() {
        req = req.headers(shared.static_headers.clone());
    }
    if let Some(ref tenant) = block.tenant
        && let Ok(hv) = HeaderValue::from_str(tenant)
    {
        req = req.header(HeaderName::from_static("x-scope-orgid"), hv);
    }
    if let Some(auth) = auth_hv {
        req = req.header(AUTHORIZATION, auth);
    }

    let payload_len = block.payload.len() as u64;
    let resp = match req.body(block.payload.clone()).send().await {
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

async fn sleep_or_recover_or_shutdown(
    shutdown_rx: &mut watch::Receiver<bool>,
    shared: &TargetShared,
    d: Duration,
) -> bool {
    if *shutdown_rx.borrow() {
        return false;
    }
    struct SleepGuard<'a>(&'a AtomicUsize);
    impl Drop for SleepGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }
    let recovered = shared.recovery_notify.notified();
    tokio::pin!(recovered);
    recovered.as_mut().enable();
    shared.sleeping_workers.fetch_add(1, Ordering::AcqRel);
    let _guard = SleepGuard(&shared.sleeping_workers);
    tokio::select! {
        biased;
        _ = wait_shutdown(shutdown_rx) => false,
        _ = &mut recovered => true,
        _ = tokio::time::sleep(d) => false,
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
        .pool_max_idle_per_host(cfg.queues.max(16))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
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

        let raw_v2 = encode_rw_v2(&batch, true, true, true);
        let compressed_v2 = compress_payload(&raw_v2, Compression::Zstd).unwrap();
        let decompressed_v2 =
            decompress_payload(&compressed_v2, Compression::Zstd, 1024 * 1024).unwrap();
        let decoded_v2 = zm_core::wire::WriteRequestV2::decode(decompressed_v2.as_slice()).unwrap();
        assert_eq!(decoded_v2.symbols[0], "");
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

    #[test]
    fn fast_openmetrics_exemplars_and_histograms_match_prost_wire_bit_identically() {
        let mut batch = AgentBatch::new();
        let s1 = SeriesSample {
            labels: vec![
                Label::new("__name__", "http_request_duration_seconds_bucket"),
                Label::new("le", "0.5"),
                Label::new("method", "GET"),
            ],
            value: -0.0,
            ts_ms: 1_700_000_000_500,
            start_ts_ms: 1_699_000_000_000,
        };
        let s2 = SeriesSample {
            labels: vec![
                Label::new("__name__", "http_request_duration_seconds_bucket"),
                Label::new("le", "+Inf"),
                Label::new("method", "GET"),
            ],
            value: STALE_NAN,
            ts_ms: 1_700_000_000_500,
            start_ts_ms: 1_699_000_000_000,
        };
        batch.flat.push_legacy_sample(&s1);
        batch.flat.push_legacy_sample(&s2);
        batch.exemplars.push(SeriesExemplar {
            series_labels: s1.labels.clone(),
            exemplar_labels: vec![
                Label::new("span_id", "00f067aa0ba902b7"),
                Label::new("trace_id", "4bf92f3577b34da6a3ce929d0e0e4736"),
            ],
            value: 0.42,
            ts_ms: 1_700_000_000_250,
        });
        batch.histograms.push(SeriesHistogram {
            labels: vec![
                Label::new("__name__", "native_dur"),
                Label::new("method", "GET"),
            ],
            histogram: zm_core::wire::Histogram {
                count: Some(zm_core::wire::Count::Int(12)),
                sum: 3.75,
                schema: 2,
                timestamp: 1_700_000_000_500,
                start_timestamp: 1_699_000_000_000,
                ..Default::default()
            },
        });
        batch.metadata.push(SeriesMetadata {
            metric_family: "http_request_duration_seconds_bucket".into(),
            kind: 3,
            help: "Latency histogram".into(),
            unit: "seconds".into(),
        });

        // Build reference prost WireWriteRequest (v1) and prove exact byte-for-byte equality!
        let ref_v1 = WireWriteRequest {
            timeseries: vec![
                WireTimeSeries {
                    labels: s1
                        .labels
                        .iter()
                        .map(|l| zm_core::wire::Label {
                            name: l.name.clone(),
                            value: l.value.clone(),
                        })
                        .collect(),
                    samples: vec![WireSample {
                        value: Some(-0.0),
                        timestamp: s1.ts_ms,
                        start_timestamp: 0,
                    }],
                    exemplars: vec![zm_core::wire::Exemplar {
                        labels: vec![
                            zm_core::wire::Label {
                                name: "span_id".into(),
                                value: "00f067aa0ba902b7".into(),
                            },
                            zm_core::wire::Label {
                                name: "trace_id".into(),
                                value: "4bf92f3577b34da6a3ce929d0e0e4736".into(),
                            },
                        ],
                        value: 0.42,
                        timestamp: 1_700_000_000_250,
                    }],
                    histograms: vec![],
                },
                WireTimeSeries {
                    labels: s2
                        .labels
                        .iter()
                        .map(|l| zm_core::wire::Label {
                            name: l.name.clone(),
                            value: l.value.clone(),
                        })
                        .collect(),
                    samples: vec![WireSample {
                        value: Some(STALE_NAN),
                        timestamp: s2.ts_ms,
                        start_timestamp: 0,
                    }],
                    exemplars: vec![],
                    histograms: vec![],
                },
                WireTimeSeries {
                    labels: batch.histograms[0]
                        .labels
                        .iter()
                        .map(|l| zm_core::wire::Label {
                            name: l.name.clone(),
                            value: l.value.clone(),
                        })
                        .collect(),
                    samples: vec![],
                    exemplars: vec![],
                    histograms: vec![batch.histograms[0].histogram.clone()],
                },
            ],
            metadata: vec![zm_core::wire::MetricMetadata {
                kind: 3,
                metric_family_name: "http_request_duration_seconds_bucket".into(),
                help: "Latency histogram".into(),
                unit: "seconds".into(),
            }],
        }
        .encode_to_vec();

        let fast_v1 = encode_rw_v1(&batch, true, true, true);
        assert_eq!(
            fast_v1, ref_v1,
            "RW v1 fast encoder diverged from prost wire format"
        );

        // Verify RW v2 decodes via prost identically with bit-exact values, exemplars, histograms & metadata.
        let fast_v2 = encode_rw_v2(&batch, true, true, true);
        let dec_v2 = WireWriteRequestV2::decode(fast_v2.as_slice()).unwrap();
        let reencoded_v2 = dec_v2.encode_to_vec();
        assert_eq!(
            fast_v2, reencoded_v2,
            "RW v2 fast encoder diverged from prost wire format"
        );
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
    async fn fanout_100_tenant_split_bounded_memory_and_exact_org_headers() {
        let (url, srv, server_handle) = spawn_mock_server(204).await;
        let spool_dir = tempdir().unwrap();

        let cfg = RemoteWriteConfig {
            url,
            protocol: RemoteWriteProtocol::V1,
            compression: Some(Compression::Snappy),
            flush_interval: Duration::from_secs(30), // long interval so global cap forces early flushes!
            max_block_samples: 10_000,
            max_block_bytes: 4 * 1024 * 1024,
            queues: 4,
            tenant_label: Some("tenant".into()),
            ..Default::default()
        };
        let target = RemoteWriteTarget::start(
            0,
            cfg.clone(),
            spool_dir.path(),
            RemoteWriteOptions::default(),
        )
        .unwrap();

        // Push > 9 MiB of flat samples spread across 100 tenants without ever calling flush():
        // global buffer cap (8 MiB) must stay strictly bounded and flush largest tenants automatically!
        let tenants_count = 100usize;
        let rounds = 400usize; // 40,000 samples * ~260B = ~10.4 MiB > 8 MiB global cap
        let mut total_pushed = 0usize;
        for r in 0..rounds {
            let mut b = AgentBatch::new();
            for t in 0..tenants_count {
                let s = SeriesSample {
                    labels: vec![
                        Label::new("__name__", "tenant_metric_total"),
                        Label::new("tenant", format!("org-{t:03}")),
                        Label::new(
                            "payload_padding",
                            format!(
                                "padding_bytes_to_exercise_global_cap_{r:04}_{t:03}_xxxxxxxxxxxxxxxxxxxx"
                            ),
                        ),
                    ],
                    value: (r * tenants_count + t) as f64,
                    ts_ms: 1_700_000_000_000 + r as i64,
                    start_ts_ms: 0,
                };
                b.flat.push_legacy_sample(&s);
                total_pushed += 1;
            }
            target.push_owned(b);
            let buffered = target.buffers.lock().total_est_bytes;
            assert!(
                buffered <= (cfg.max_block_bytes as usize * 2).max(8 << 20),
                "total buffered bytes {buffered} exceeded global memory cap!"
            );
        }

        // Flush remaining partial tenant accumulators and verify 100% delivery with exact X-Scope-OrgID!
        target.flush();
        tokio::time::timeout(Duration::from_secs(10), async {
            while target.status().sent_samples < total_pushed as u64 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("timed out waiting for 100-tenant samples to deliver");

        let mut seen_by_tenant: HashMap<String, usize> = HashMap::new();
        {
            let rx = srv.received.lock();
            for (org, _, _, body) in rx.iter() {
                let org_name = org.clone().expect("missing X-Scope-OrgID header");
                let raw = decompress_payload(body, Compression::Snappy, 16 << 20).unwrap();
                let req = zm_core::wire::WriteRequest::decode(raw.as_slice()).unwrap();
                for ts in req.timeseries {
                    let lbl_tenant = ts
                        .labels
                        .iter()
                        .find(|l| l.name == "tenant")
                        .map(|l| l.value.as_str())
                        .unwrap_or("");
                    assert_eq!(
                        lbl_tenant, org_name,
                        "X-Scope-OrgID header mismatched sample tenant label"
                    );
                    *seen_by_tenant.entry(org_name.clone()).or_default() += ts.samples.len();
                }
            }
        }
        assert_eq!(seen_by_tenant.len(), tenants_count);
        for t in 0..tenants_count {
            let key = format!("org-{t:03}");
            assert_eq!(
                seen_by_tenant.get(&key).copied().unwrap_or(0),
                rounds,
                "tenant {key} lost samples"
            );
        }

        target.shutdown().await;
        server_handle.abort();
    }

    #[tokio::test]
    async fn shared_multi_url_fanout_4_urls_identical_even_when_1_url_is_503_spooled() {
        let (u0, s0, h0) = spawn_mock_server(204).await;
        let (u1, s1, h1) = spawn_mock_server(204).await;
        let (u2, s2, h2) = spawn_mock_server(204).await;
        let (u3, s3, h3) = spawn_mock_server(503).await; // URL #3 starts down!

        let spool_dir = tempdir().unwrap();
        let mk_cfg = |name: &str, url: String| RemoteWriteConfig {
            name: Some(name.into()),
            url,
            protocol: RemoteWriteProtocol::V1,
            compression: Some(Compression::Snappy),
            flush_interval: Duration::from_millis(25),
            max_block_samples: 100,
            queues: 2,
            max_inmemory_blocks: 2,
            ..Default::default()
        };
        let cfgs = vec![
            mk_cfg("ok-0", u0),
            mk_cfg("ok-1", u1),
            mk_cfg("ok-2", u2),
            mk_cfg("down-3", u3),
        ];
        let opts = RemoteWriteOptions {
            retry_min_backoff: Duration::from_millis(20),
            retry_max_backoff: Duration::from_millis(60),
            shutdown_grace: Duration::from_secs(2),
        };
        let fanout = RemoteWriteFanout::with_options(&cfgs, spool_dir.path(), opts).unwrap();

        // Push 10 batches of 100 samples each (1,000 total) via shared multi-URL encoding path!
        let total = 1_000usize;
        for b_idx in 0..10usize {
            let mut batch = AgentBatch::new();
            for j in 0..100usize {
                let id = b_idx * 100 + j;
                batch.flat.push_legacy_sample(&SeriesSample {
                    labels: vec![
                        Label::new("__name__", "fanout_shared_metric"),
                        Label::new("id", id.to_string()),
                    ],
                    value: id as f64,
                    ts_ms: 1_700_000_000_000 + id as i64,
                    start_ts_ms: 0,
                });
            }
            fanout.push_owned(batch);
        }
        fanout.flush();

        // All 3 healthy URLs must receive 100% of samples immediately while URL #3 spools to disk!
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let st = fanout.statuses();
                if st[0].sent_samples >= total as u64
                    && st[1].sent_samples >= total as u64
                    && st[2].sent_samples >= total as u64
                    && st[3].spool_pending_frames > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected 3 healthy URLs to deliver while 4th spooled");

        // Recover URL #3 -> all 4 URLs must end with 100% identical decoded sample sets!
        s3.status_code.store(204, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let st = fanout.statuses();
                if st[3].sent_samples >= total as u64 && st[3].spool_pending_frames == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected 4th URL to replay 100% of spooled samples after recovery");

        let collect_ids = |srv: &MockServerState| -> Vec<i64> {
            let mut ids = Vec::new();
            for (_, _, _, body) in srv.received.lock().iter() {
                let raw = decompress_payload(body, Compression::Snappy, 16 << 20).unwrap();
                let req = zm_core::wire::WriteRequest::decode(raw.as_slice()).unwrap();
                for ts in req.timeseries {
                    for s in ts.samples {
                        ids.push(s.value as i64);
                    }
                }
            }
            ids.sort();
            ids
        };
        let expected: Vec<i64> = (0..total as i64).collect();
        assert_eq!(collect_ids(&s0), expected);
        assert_eq!(collect_ids(&s1), expected);
        assert_eq!(collect_ids(&s2), expected);
        assert_eq!(collect_ids(&s3), expected);

        fanout.shutdown().await;
        h0.abort();
        h1.abort();
        h2.abort();
        h3.abort();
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
                    if !ct.contains("io.prometheus.write.v2.Request") {
                        return (StatusCode::BAD_REQUEST, "expected RW v2");
                    }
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

    #[test]
    fn encode_rw_v1_and_v2_owned_bit_exact_parity_with_borrowed() {
        let mut samples_batch = AgentBatch::new();
        samples_batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("z", "1"),
                Label::new("__name__", "edge_metric"),
                Label::new("a", "2"),
            ],
            value: 0.0,
            ts_ms: 0,
            start_ts_ms: 0,
        });
        samples_batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "edge_metric"),
                Label::new("a", "2"),
                Label::new("z", "1"),
            ],
            value: -0.0,
            ts_ms: 1_000,
            start_ts_ms: 500,
        });
        samples_batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "edge_metric"),
                Label::new("a", "2"),
                Label::new("z", "1"),
            ],
            value: STALE_NAN,
            ts_ms: 2_000,
            start_ts_ms: 500,
        });
        samples_batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "other_metric"), Label::new("a", "2")],
            value: 42.25,
            ts_ms: 3_000,
            start_ts_ms: 0,
        });
        samples_batch.metadata.push(SeriesMetadata {
            metric_family: "edge_metric".into(),
            kind: 1,
            help: "Edge test".into(),
            unit: "items".into(),
        });

        let v1_borrowed = encode_rw_v1(&samples_batch, true, true, true);
        let v1_owned = encode_rw_v1_owned(samples_batch.clone(), true, true, true);
        assert_eq!(v1_owned, v1_borrowed);

        let v2_borrowed = encode_rw_v2(&samples_batch, true, true, true);
        let v2_owned = encode_rw_v2_owned(samples_batch.clone(), true, true, true);
        assert_eq!(v2_owned, v2_borrowed);

        let mut full_batch = samples_batch;
        full_batch.histograms.push(SeriesHistogram {
            labels: vec![
                Label::new("__name__", "hist_metric"),
                Label::new("job", "api"),
            ],
            histogram: zm_core::wire::Histogram {
                count: Some(zm_core::wire::Count::Int(5)),
                sum: 12.5,
                schema: 2,
                timestamp: 3_000,
                ..Default::default()
            },
        });
        full_batch.exemplars.push(SeriesExemplar {
            series_labels: vec![Label::new("__name__", "other_metric"), Label::new("a", "2")],
            exemplar_labels: vec![Label::new("trace_id", "t1")],
            value: 1.5,
            ts_ms: 3_000,
        });

        let v1_full_b = encode_rw_v1(&full_batch, true, true, true);
        let v1_full_o = encode_rw_v1_owned(full_batch.clone(), true, true, true);
        assert_eq!(v1_full_o, v1_full_b);

        let v2_full_b = encode_rw_v2(&full_batch, true, true, true);
        let v2_full_o = encode_rw_v2_owned(full_batch, true, true, true);
        assert_eq!(v2_full_o, v2_full_b);
    }

    #[test]
    fn perf_10k_block_accumulation_and_encoding_is_linear() {
        let cfg = RemoteWriteConfig {
            max_block_samples: 10_000,
            max_block_bytes: 16 * 1024 * 1024,
            ..Default::default()
        };
        let mut samples = Vec::with_capacity(10_000);
        for i in 0..10_000usize {
            samples.push(SeriesSample {
                labels: vec![
                    Label::new("__name__", "http_requests_total"),
                    Label::new("cluster", "prod-us-east-1"),
                    Label::new("instance", "10.0.0.1:9100"),
                    Label::new("job", "api-gateway"),
                    Label::new("pod", format!("api-{:05}", i)),
                    Label::new("status", "200"),
                ],
                value: i as f64,
                ts_ms: 1_700_000_000_000 + i as i64,
                start_ts_ms: 1_699_000_000_000,
            });
        }

        let t0 = Instant::now();
        let mut acc = BatchAccumulator::default();
        let mut flushed = None;
        for s in samples {
            acc.push_sample(s);
            if acc.should_flush(&cfg) {
                flushed = Some(acc.take().0);
            }
        }
        let batch = flushed.expect("10k samples must trigger flush");
        assert_eq!(batch.samples.len(), 10_000);
        let acc_elapsed = t0.elapsed();

        let t1 = Instant::now();
        let raw_v1 = encode_rw_v1_owned(batch.clone(), false, false, false);
        let comp_v1 = compress_payload(&raw_v1, Compression::Snappy).unwrap();
        let enc_v1_elapsed = t1.elapsed();

        let t2 = Instant::now();
        let raw_v2 = encode_rw_v2_owned(batch, false, false, false);
        let comp_v2 = compress_payload(&raw_v2, Compression::Zstd).unwrap();
        let enc_v2_elapsed = t2.elapsed();

        assert!(!comp_v1.is_empty());
        assert!(!comp_v2.is_empty());
        assert!(comp_v2.len() < comp_v1.len());

        let budget = if cfg!(debug_assertions) {
            Duration::from_millis(500)
        } else {
            Duration::from_millis(50)
        };
        assert!(
            acc_elapsed + enc_v1_elapsed < budget,
            "10k accumulate ({acc_elapsed:?}) + RW v1 Snappy encode ({enc_v1_elapsed:?}) exceeded budget {budget:?}"
        );
        assert!(
            acc_elapsed + enc_v2_elapsed < budget.saturating_mul(2),
            "10k accumulate ({acc_elapsed:?}) + RW v2 Zstd encode ({enc_v2_elapsed:?}) exceeded budget"
        );
    }

    #[tokio::test]
    async fn outage_recovery_drains_spooled_blocks_rapidly_with_parallel_workers() {
        let (url, srv, server_handle) = spawn_mock_server(503).await;
        let spool_dir = tempdir().unwrap();

        let cfg = RemoteWriteConfig {
            url,
            protocol: RemoteWriteProtocol::V1,
            compression: Some(Compression::Snappy),
            flush_interval: Duration::from_millis(25),
            max_block_samples: 50,
            queues: 4,
            max_inmemory_blocks: 4,
            max_disk_usage: 32 * 1024 * 1024,
            ..Default::default()
        };
        let fanout = RemoteWriteFanout::new(&[cfg], spool_dir.path()).unwrap();

        let total_samples = 5_000u64;
        for blk in 0..100usize {
            let mut b = AgentBatch::new();
            b.samples.reserve(50);
            for j in 0..50usize {
                let id = blk * 50 + j;
                b.samples.push(SeriesSample {
                    labels: vec![
                        Label::new("__name__", "recovery_test_metric"),
                        Label::new("series", format!("s{id}")),
                    ],
                    value: id as f64,
                    ts_ms: 1_700_000_000_000 + id as i64,
                    start_ts_ms: 0,
                });
            }
            fanout.push_owned(b);
        }
        fanout.flush();

        tokio::time::sleep(Duration::from_millis(1200)).await;
        let mid = fanout.statuses()[0].clone();
        assert!(mid.spool_pending_frames > 0, "expected blocks in ZMSPOOL1");
        assert!(mid.retries > 0, "expected retries during outage");

        let recover_start = Instant::now();
        srv.status_code.store(204, Ordering::Release);

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let st = fanout.statuses()[0].clone();
                if st.sent_samples >= total_samples && st.spool_pending_frames == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("outage recovery drain exceeded 2s budget");

        let drain_elapsed = recover_start.elapsed();
        let final_st = fanout.statuses()[0].clone();
        assert_eq!(final_st.sent_samples, total_samples);
        assert_eq!(final_st.dropped_samples, 0);
        assert_eq!(final_st.spool_pending_frames, 0);
        assert!(
            drain_elapsed < Duration::from_secs(2),
            "parallel outage drain took {drain_elapsed:?}, expected < 2s"
        );

        fanout.shutdown().await;
        server_handle.abort();
    }
}

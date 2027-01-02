//! Prometheus Remote Write v1 & v2 push ingestion (`POST /api/v1/write`).
//!
//! Supports Snappy, Zstd, gzip, and raw payloads; features validated zero-reencode pass-through
//! when edge transforms are disabled and downstream targets match `(protocol, compression)`;
//! streaming zero-`prost` RW v1 & v2 decoders writing directly into [`FlatBatch`]; bit-exact
//! IEEE-754 preservation; and accurate `X-Prometheus-Remote-Write-*-Written` headers.

use crate::http_util::decompress_bounded_into;
use crate::ingest::{
    IngestCounts, MAX_PUSH_BODY_BYTES, MAX_PUSH_EXEMPLARS, MAX_PUSH_SAMPLES, PushIngestHandle,
};
use crate::model::{
    AgentBatch, FlatBatch, FlatLabel, Label, SeriesExemplar, SeriesHistogram, SeriesMetadata,
    canonicalize_flat_slice, normalize_labels,
};
use crate::remotewrite::{PassthroughBlock, WireComp, WireProto};
use anyhow::{Context, Result, bail, ensure};
use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use prost::Message as _;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use smallvec::SmallVec;
use std::cell::RefCell;

const RW_SAMPLES_HDR: &str = "x-prometheus-remote-write-samples-written";
const RW_HISTOGRAMS_HDR: &str = "x-prometheus-remote-write-histograms-written";
const RW_EXEMPLARS_HDR: &str = "x-prometheus-remote-write-exemplars-written";
const MAX_RETAINED_DECODE_BUF: usize = 4 * 1024 * 1024;

struct DecodeScratch {
    buf: Vec<u8>,
    zstd: Option<zstd::bulk::Decompressor<'static>>,
}

impl DecodeScratch {
    const fn new() -> Self {
        Self {
            buf: Vec::new(),
            zstd: None,
        }
    }

    fn trim(&mut self) {
        if self.buf.capacity() > MAX_RETAINED_DECODE_BUF {
            self.buf.clear();
            self.buf.shrink_to(MAX_RETAINED_DECODE_BUF);
        }
    }

    fn decompress_snappy(&mut self, body: &[u8]) -> Result<&[u8]> {
        let decoded_len = snap::raw::decompress_len(body).context("invalid snappy frame header")?;
        ensure!(
            decoded_len <= MAX_PUSH_BODY_BYTES,
            "snappy decompressed size {decoded_len} exceeds limit {MAX_PUSH_BODY_BYTES}"
        );
        if self.buf.len() < decoded_len {
            self.buf.resize(decoded_len, 0);
        }
        let written = snap::raw::Decoder::new()
            .decompress(body, &mut self.buf[..decoded_len])
            .context("snappy decompression failed")?;
        Ok(&self.buf[..written])
    }

    fn decompress_zstd(&mut self, body: &[u8]) -> Result<&[u8]> {
        // Fast path via reusable `zstd::bulk::Decompressor` when content size is known and valid;
        // falls back cleanly to streaming bounded decoder for frames without content size header.
        if self.zstd.is_none() {
            self.zstd = zstd::bulk::Decompressor::new().ok();
        }
        if let Some(ref mut decomp) = self.zstd {
            // Try bounded buffer growth up to MAX_PUSH_BODY_BYTES, starting from reasonable guess.
            let initial = body
                .len()
                .saturating_mul(6)
                .clamp(4096, MAX_PUSH_BODY_BYTES);
            if self.buf.len() < initial {
                self.buf.resize(initial, 0);
            }
            let cap = self.buf.len().min(MAX_PUSH_BODY_BYTES);
            if let Ok(written) = decomp.decompress_to_buffer(body, &mut self.buf[..cap]) {
                return Ok(&self.buf[..written]);
            }
        }
        decompress_bounded_into(body, Some("zstd"), MAX_PUSH_BODY_BYTES, &mut self.buf)?;
        Ok(self.buf.as_slice())
    }
}

thread_local! {
    static DECODE_SCRATCH: RefCell<DecodeScratch> = const { RefCell::new(DecodeScratch::new()) };
}

#[inline]
fn contains_ascii_ignore_case(haystack: &str, needle_lower: &[u8]) -> bool {
    let h = haystack.as_bytes();
    let n = needle_lower.len();
    if n == 0 {
        return true;
    }
    if h.len() < n {
        return false;
    }
    h.windows(n).any(|w| {
        w.iter()
            .zip(needle_lower)
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    })
}

#[inline]
fn detect_is_v2(content_type: Option<&str>, rw_version: Option<&str>) -> bool {
    let ver = rw_version.unwrap_or("").trim();
    ver.starts_with("2.")
        || content_type
            .is_some_and(|ct| contains_ascii_ignore_case(ct, b"io.prometheus.write.v2.request"))
}

#[inline]
fn primary_encoding(content_encoding: Option<&str>) -> Option<&str> {
    content_encoding
        .map(|s| s.split(',').next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty())
}

#[inline]
fn decode_proto_by_version(raw: &[u8], is_v2: bool) -> Result<AgentBatch> {
    if is_v2 {
        decode_rw_v2_proto(raw)
    } else {
        decode_rw_v1_proto(raw)
    }
}

/// Decode a Prometheus Remote Write v1 or v2 HTTP body into an [`AgentBatch`] (`flat` storage).
pub fn decode_remote_write(
    body: &[u8],
    content_type: Option<&str>,
    content_encoding: Option<&str>,
    rw_version: Option<&str>,
) -> Result<AgentBatch> {
    let is_v2 = detect_is_v2(content_type, rw_version);
    let enc_raw = primary_encoding(content_encoding);

    match enc_raw {
        Some(enc) if enc.eq_ignore_ascii_case("snappy") => DECODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let res = scratch
                .decompress_snappy(body)
                .and_then(|raw| decode_proto_by_version(raw, is_v2));
            scratch.trim();
            res
        }),
        Some(enc) if enc.eq_ignore_ascii_case("zstd") => DECODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let res = scratch
                .decompress_zstd(body)
                .and_then(|raw| decode_proto_by_version(raw, is_v2));
            scratch.trim();
            res
        }),
        Some(enc) if enc.eq_ignore_ascii_case("identity") || enc.eq_ignore_ascii_case("none") => {
            ensure!(
                body.len() <= MAX_PUSH_BODY_BYTES,
                "remote write body exceeds {} bytes",
                MAX_PUSH_BODY_BYTES
            );
            decode_proto_by_version(body, is_v2)
        }
        Some(enc) => DECODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let res =
                decompress_bounded_into(body, Some(enc), MAX_PUSH_BODY_BYTES, &mut scratch.buf)
                    .and_then(|()| decode_proto_by_version(&scratch.buf, is_v2));
            scratch.trim();
            res
        }),
        None => {
            ensure!(
                body.len() <= MAX_PUSH_BODY_BYTES,
                "remote write body exceeds {} bytes",
                MAX_PUSH_BODY_BYTES
            );
            let snappy_attempt = DECODE_SCRATCH.with(|cell| {
                let mut scratch = cell.borrow_mut();
                let res = scratch
                    .decompress_snappy(body)
                    .and_then(|raw| decode_proto_by_version(raw, is_v2));
                scratch.trim();
                res
            });
            match snappy_attempt {
                Ok(batch) => Ok(batch),
                Err(_) => decode_proto_by_version(body, is_v2),
            }
        }
    }
}

#[inline]
fn read_len_delimited<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = decode_varint(cursor).context("truncated length-delimited field")? as usize;
    ensure!(cursor.len() >= len, "truncated protobuf submessage");
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

#[inline]
fn decode_wire_label_borrowed(mut data: &[u8]) -> Result<(&[u8], &[u8])> {
    // Fast path for standard RW v1 Label layout: [0x0a, name_len < 128, name..., 0x12, val_len < 128, val...].
    if data.len() >= 4 && data[0] == 0x0a && data[1] < 0x80 {
        let nlen = data[1] as usize;
        let val_tag_pos = 2 + nlen;
        if val_tag_pos + 2 <= data.len()
            && data[val_tag_pos] == 0x12
            && data[val_tag_pos + 1] < 0x80
        {
            let vlen = data[val_tag_pos + 1] as usize;
            let val_start = val_tag_pos + 2;
            if val_start + vlen == data.len() {
                let name = &data[2..val_tag_pos];
                let value = &data[val_start..];
                let _ = std::str::from_utf8(name).context("non-UTF-8 label name in RW v1")?;
                let _ = std::str::from_utf8(value).context("non-UTF-8 label value in RW v1")?;
                return Ok((name, value));
            }
        }
    }

    let mut name: &[u8] = &[];
    let mut value: &[u8] = &[];
    let ctx = DecodeContext::default();
    while !data.is_empty() {
        let (tag, wire_type) = decode_key(&mut data).context("invalid label field key")?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                name = read_len_delimited(&mut data)?;
            }
            (2, WireType::LengthDelimited) => {
                value = read_len_delimited(&mut data)?;
            }
            (1 | 2, _) => bail!("unexpected wire type for label string field"),
            _ => {
                skip_field(wire_type, tag, &mut data, ctx.clone())
                    .context("failed skipping unknown label field")?;
            }
        }
    }
    let _ = std::str::from_utf8(name).context("non-UTF-8 label name in RW v1")?;
    let _ = std::str::from_utf8(value).context("non-UTF-8 label value in RW v1")?;
    Ok((name, value))
}

#[inline]
fn decode_wire_sample(mut data: &[u8]) -> Result<(f64, i64, i64)> {
    if data.len() >= 11 && data[0] == 0x09 && data[9] == 0x10 {
        let value = f64::from_le_bytes([
            data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8],
        ]);
        let mut tail = &data[10..];
        let ts_ms = decode_varint(&mut tail).context("invalid sample timestamp")? as i64;
        if tail.is_empty() {
            return Ok((value, ts_ms, 0));
        }
        if tail[0] == 0x18 {
            tail = &tail[1..];
            let start_ts_ms =
                decode_varint(&mut tail).context("invalid sample start_timestamp")? as i64;
            if tail.is_empty() {
                return Ok((value, ts_ms, start_ts_ms));
            }
        }
    }

    let mut value = 0.0f64;
    let mut ts_ms = 0i64;
    let mut start_ts_ms = 0i64;
    let ctx = DecodeContext::default();
    while !data.is_empty() {
        let (tag, wire_type) = decode_key(&mut data).context("invalid sample field key")?;
        match (tag, wire_type) {
            (1, WireType::SixtyFourBit) => {
                ensure!(data.len() >= 8, "truncated sample double value");
                let bytes = [
                    data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
                ];
                value = f64::from_le_bytes(bytes);
                data = &data[8..];
            }
            (2, WireType::Varint) => {
                ts_ms = decode_varint(&mut data).context("invalid sample timestamp")? as i64;
            }
            (3, WireType::Varint) => {
                start_ts_ms =
                    decode_varint(&mut data).context("invalid sample start_timestamp")? as i64;
            }
            (1..=3, _) => bail!("unexpected wire type for sample field"),
            _ => {
                skip_field(wire_type, tag, &mut data, ctx.clone())
                    .context("failed skipping unknown sample field")?;
            }
        }
    }
    Ok((value, ts_ms, start_ts_ms))
}

#[derive(Debug, Clone, Copy, Default)]
struct ValidatedRwCounts {
    samples: usize,
    histograms: usize,
    exemplars: usize,
    has_metadata: bool,
}

/// Zero-allocation RW v1 protobuf wire validator and sample counter for pass-through forwarding.
/// Strictly validates every wire tag, submessage length, label UTF-8, sample encoding,
/// exemplar/histogram framing, and `MAX_PUSH_SAMPLES` bounds.
fn validate_rw_v1_proto(raw: &[u8]) -> Result<ValidatedRwCounts> {
    let mut counts = ValidatedRwCounts::default();
    let mut cursor = raw;
    let ctx = DecodeContext::default();

    while !cursor.is_empty() {
        let (tag, wire_type) = decode_key(&mut cursor)
            .context("failed validating Prometheus Remote Write v1 protobuf")?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                let mut ts_data = read_len_delimited(&mut cursor)?;
                let mut has_non_empty_label = false;
                let mut ts_samples = 0usize;
                let mut ts_hists = 0usize;
                let mut ts_exs = 0usize;

                while !ts_data.is_empty() {
                    let (ts_tag, ts_wt) =
                        decode_key(&mut ts_data).context("invalid RW v1 TimeSeries key")?;
                    match (ts_tag, ts_wt) {
                        (1, WireType::LengthDelimited) => {
                            let l_slice = read_len_delimited(&mut ts_data)?;
                            let (n, v) = decode_wire_label_borrowed(l_slice)?;
                            if !n.is_empty() && !v.is_empty() {
                                has_non_empty_label = true;
                            }
                        }
                        (2, WireType::LengthDelimited) => {
                            let s_slice = read_len_delimited(&mut ts_data)?;
                            let _ = decode_wire_sample(s_slice)?;
                            ts_samples += 1;
                        }
                        (3, WireType::LengthDelimited) => {
                            let ex_slice = read_len_delimited(&mut ts_data)?;
                            let ex = zm_core::wire::Exemplar::decode(ex_slice)
                                .context("invalid RW v1 Exemplar")?;
                            if ex
                                .labels
                                .iter()
                                .any(|l| !l.name.is_empty() && !l.value.is_empty())
                            {
                                ts_exs += 1;
                            }
                        }
                        (4, WireType::LengthDelimited) => {
                            let h_slice = read_len_delimited(&mut ts_data)?;
                            let _ = zm_core::wire::Histogram::decode(h_slice)
                                .context("invalid RW v1 Histogram")?;
                            ts_hists += 1;
                        }
                        (1..=4, _) => bail!("unexpected wire type in RW v1 TimeSeries"),
                        _ => {
                            skip_field(ts_wt, ts_tag, &mut ts_data, ctx.clone())
                                .context("failed skipping unknown RW v1 TimeSeries field")?;
                        }
                    }
                }
                if has_non_empty_label {
                    counts.samples += ts_samples;
                    counts.histograms += ts_hists;
                    counts.exemplars = (counts.exemplars + ts_exs).min(MAX_PUSH_EXEMPLARS);
                    ensure!(
                        counts.samples + counts.histograms <= MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    );
                }
            }
            (3, WireType::LengthDelimited) => {
                let md_slice = read_len_delimited(&mut cursor)?;
                let md = zm_core::wire::MetricMetadata::decode(md_slice)
                    .context("invalid RW v1 MetricMetadata")?;
                if !md.metric_family_name.is_empty() {
                    counts.has_metadata = true;
                }
            }
            (1 | 3, _) => bail!("unexpected wire type in RW v1 WriteRequest"),
            _ => {
                skip_field(wire_type, tag, &mut cursor, ctx.clone())
                    .context("failed skipping unknown RW v1 WriteRequest field")?;
            }
        }
    }

    Ok(counts)
}

/// Zero-per-sample-allocation RW v2 protobuf wire validator and sample counter for pass-through.
/// Validates UTF-8 symbols, `symbols[0] == ""`, even `labels_refs`, all symbol ref bounds,
/// sample/histogram/exemplar/metadata framing, and `MAX_PUSH_SAMPLES`.
fn validate_rw_v2_proto(raw: &[u8]) -> Result<ValidatedRwCounts> {
    let mut counts = ValidatedRwCounts::default();
    let mut symbols: Vec<&str> = Vec::new();
    let mut ts_slices: Vec<&[u8]> = Vec::new();
    let mut cursor = raw;
    let ctx = DecodeContext::default();

    while !cursor.is_empty() {
        let (tag, wire_type) = decode_key(&mut cursor)
            .context("failed validating Prometheus Remote Write v2 protobuf")?;
        match (tag, wire_type) {
            (4, WireType::LengthDelimited) => {
                let s_bytes = read_len_delimited(&mut cursor)?;
                let s = std::str::from_utf8(s_bytes).context("non-UTF-8 symbol in RW v2")?;
                symbols.push(s);
            }
            (5, WireType::LengthDelimited) => {
                let ts_slice = read_len_delimited(&mut cursor)?;
                ts_slices.push(ts_slice);
            }
            (4 | 5, _) => bail!("unexpected wire type in RW v2 WriteRequestV2"),
            _ => {
                skip_field(wire_type, tag, &mut cursor, ctx.clone())
                    .context("failed skipping unknown RW v2 WriteRequestV2 field")?;
            }
        }
    }

    if !symbols.is_empty() {
        ensure!(
            symbols[0].is_empty(),
            "RW v2 invariant violation: symbols[0] must be empty string"
        );
    }

    let sym_len = symbols.len();
    for mut ts_data in ts_slices {
        let mut refs_count = 0usize;
        let mut has_non_empty_label = false;
        let mut pending_key_non_empty = false;
        let mut ts_samples = 0usize;
        let mut ts_hists = 0usize;
        let mut ts_exs = 0usize;
        let mut has_md = false;

        while !ts_data.is_empty() {
            let (ts_tag, ts_wt) =
                decode_key(&mut ts_data).context("invalid RW v2 TimeSeriesV2 key")?;
            match (ts_tag, ts_wt) {
                (1, WireType::LengthDelimited) => {
                    let mut packed = read_len_delimited(&mut ts_data)?;
                    while !packed.is_empty() {
                        let r = decode_varint(&mut packed).context("invalid RW v2 label ref")?;
                        let idx = usize::try_from(r).context("RW v2 symbol ref overflow")?;
                        let s = symbols.get(idx).with_context(|| {
                            format!("RW v2 symbol ref {idx} out of bounds (len {sym_len})")
                        })?;
                        if refs_count.is_multiple_of(2) {
                            pending_key_non_empty = !s.is_empty();
                        } else if pending_key_non_empty && !s.is_empty() {
                            has_non_empty_label = true;
                        }
                        refs_count += 1;
                    }
                }
                (1, WireType::Varint) => {
                    let r = decode_varint(&mut ts_data).context("invalid RW v2 label ref")?;
                    let idx = usize::try_from(r).context("RW v2 symbol ref overflow")?;
                    let s = symbols.get(idx).with_context(|| {
                        format!("RW v2 symbol ref {idx} out of bounds (len {sym_len})")
                    })?;
                    if refs_count.is_multiple_of(2) {
                        pending_key_non_empty = !s.is_empty();
                    } else if pending_key_non_empty && !s.is_empty() {
                        has_non_empty_label = true;
                    }
                    refs_count += 1;
                }
                (2, WireType::LengthDelimited) => {
                    let s_slice = read_len_delimited(&mut ts_data)?;
                    let _ = decode_wire_sample(s_slice)?;
                    ts_samples += 1;
                }
                (3, WireType::LengthDelimited) => {
                    let h_slice = read_len_delimited(&mut ts_data)?;
                    let _ = zm_core::wire::Histogram::decode(h_slice)
                        .context("invalid RW v2 Histogram")?;
                    ts_hists += 1;
                }
                (4, WireType::LengthDelimited) => {
                    let ex_slice = read_len_delimited(&mut ts_data)?;
                    let ex = zm_core::wire::ExemplarV2::decode(ex_slice)
                        .context("invalid RW v2 ExemplarV2")?;
                    ensure!(
                        ex.labels_refs.len().is_multiple_of(2),
                        "RW v2 exemplar labels_refs length must be even"
                    );
                    let mut ex_non_empty = false;
                    for pair in ex.labels_refs.as_chunks::<2>().0 {
                        let k = symbols.get(pair[0] as usize).with_context(|| {
                            format!("RW v2 symbol ref {} out of bounds", pair[0])
                        })?;
                        let v = symbols.get(pair[1] as usize).with_context(|| {
                            format!("RW v2 symbol ref {} out of bounds", pair[1])
                        })?;
                        if !k.is_empty() && !v.is_empty() {
                            ex_non_empty = true;
                        }
                    }
                    if ex_non_empty {
                        ts_exs += 1;
                    }
                }
                (5, WireType::LengthDelimited) => {
                    let md_slice = read_len_delimited(&mut ts_data)?;
                    let md = zm_core::wire::MetadataV2::decode(md_slice)
                        .context("invalid RW v2 MetadataV2")?;
                    ensure!(
                        (md.help_ref as usize) < sym_len && (md.unit_ref as usize) < sym_len,
                        "RW v2 metadata symbol ref out of bounds"
                    );
                    has_md = true;
                }
                (1..=5, _) => bail!("unexpected wire type in RW v2 TimeSeriesV2"),
                _ => {
                    skip_field(ts_wt, ts_tag, &mut ts_data, ctx.clone())
                        .context("failed skipping unknown RW v2 TimeSeriesV2 field")?;
                }
            }
        }
        ensure!(
            refs_count.is_multiple_of(2),
            "RW v2 labels_refs length must be even"
        );
        if has_non_empty_label {
            counts.samples += ts_samples;
            counts.histograms += ts_hists;
            counts.exemplars = (counts.exemplars + ts_exs).min(MAX_PUSH_EXEMPLARS);
            if has_md {
                counts.has_metadata = true;
            }
            ensure!(
                counts.samples + counts.histograms <= MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} samples"
            );
        }
    }

    Ok(counts)
}

/// Decode uncompressed RW v1 protobuf (`WriteRequest`) directly into [`AgentBatch::flat`]
/// with ~0 heap allocations per sample (sharing label spans across multi-sample series!).
pub fn decode_rw_v1_proto(raw: &[u8]) -> Result<AgentBatch> {
    if raw.is_empty() {
        return Ok(AgentBatch::new());
    }
    let est_samples = (raw.len() / 64).clamp(16, MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(
            raw.len().min(16 * 1024 * 1024),
            est_samples.saturating_mul(6),
            est_samples,
        ),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };

    let mut cursor = raw;
    let ctx = DecodeContext::default();
    let mut samples_buf: SmallVec<[(f64, i64, i64); 2]> = SmallVec::new();
    let mut histograms_buf: SmallVec<[zm_core::wire::Histogram; 1]> = SmallVec::new();
    let mut exemplars_buf: SmallVec<[zm_core::wire::Exemplar; 1]> = SmallVec::new();

    while !cursor.is_empty() {
        let (tag, wire_type) = decode_key(&mut cursor)
            .context("failed decoding Prometheus Remote Write v1 protobuf")?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                let mut ts_data = read_len_delimited(&mut cursor)?;
                let label_start = batch.flat.labels.len();
                samples_buf.clear();
                histograms_buf.clear();
                exemplars_buf.clear();

                while !ts_data.is_empty() {
                    let (ts_tag, ts_wt) =
                        decode_key(&mut ts_data).context("failed decoding RW v1 TimeSeries key")?;
                    match (ts_tag, ts_wt) {
                        (1, WireType::LengthDelimited) => {
                            let l_slice = read_len_delimited(&mut ts_data)?;
                            let (name, value) = decode_wire_label_borrowed(l_slice)?;
                            if !name.is_empty() && !value.is_empty() {
                                let (no, nl) = batch
                                    .flat
                                    .push_bytes(name)
                                    .context("flat batch arena overflow")?;
                                let (vo, vl) = batch
                                    .flat
                                    .push_bytes(value)
                                    .context("flat batch arena overflow")?;
                                batch.flat.labels.push(FlatLabel {
                                    name_off: no,
                                    name_len: nl,
                                    val_off: vo,
                                    val_len: vl,
                                });
                            }
                        }
                        (2, WireType::LengthDelimited) => {
                            let s_slice = read_len_delimited(&mut ts_data)?;
                            samples_buf.push(decode_wire_sample(s_slice)?);
                        }
                        (3, WireType::LengthDelimited) => {
                            let ex_slice = read_len_delimited(&mut ts_data)?;
                            if batch.exemplars.len() + exemplars_buf.len() < MAX_PUSH_EXEMPLARS {
                                let ex = zm_core::wire::Exemplar::decode(ex_slice)
                                    .context("failed decoding RW v1 Exemplar")?;
                                exemplars_buf.push(ex);
                            }
                        }
                        (4, WireType::LengthDelimited) => {
                            let h_slice = read_len_delimited(&mut ts_data)?;
                            let h = zm_core::wire::Histogram::decode(h_slice)
                                .context("failed decoding RW v1 Histogram")?;
                            histograms_buf.push(h);
                        }
                        (1..=4, _) => bail!("unexpected wire type in RW v1 TimeSeries"),
                        _ => {
                            skip_field(ts_wt, ts_tag, &mut ts_data, ctx.clone())
                                .context("failed skipping unknown RW v1 TimeSeries field")?;
                        }
                    }
                }

                let kept = canonicalize_flat_slice(
                    &batch.flat.bytes,
                    &mut batch.flat.labels[label_start..],
                );
                batch.flat.labels.truncate(label_start + kept);
                if kept == 0 {
                    continue;
                }

                let ls_u32 = u32::try_from(label_start).context("flat label index overflow")?;
                let ll_u32 = u32::try_from(kept).context("flat label len overflow")?;

                // Emit all scalar samples sharing the exact same `(ls_u32, ll_u32)` label slice!
                if !samples_buf.is_empty() {
                    ensure!(
                        batch.flat.len() + batch.histograms.len() + samples_buf.len()
                            <= MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    );
                    for &(value, ts_ms, start_ts_ms) in &samples_buf {
                        batch.flat.push_canonical_sample(
                            ls_u32,
                            ll_u32,
                            0,
                            value,
                            ts_ms,
                            start_ts_ms,
                        );
                    }
                }

                // Only materialize owned `Vec<Label>` on rare histograms / exemplars.
                if !histograms_buf.is_empty() || !exemplars_buf.is_empty() {
                    let mut series_labels = Vec::with_capacity(kept);
                    for l in &batch.flat.labels[label_start..label_start + kept] {
                        series_labels.push(Label {
                            name: batch.flat.str_at(l.name_off, l.name_len).to_owned(),
                            value: batch.flat.str_at(l.val_off, l.val_len).to_owned(),
                        });
                    }
                    // If this series had no scalar samples, reclaim unused flat labels slot.
                    if samples_buf.is_empty() {
                        batch.flat.labels.truncate(label_start);
                    }
                    for h in histograms_buf.drain(..) {
                        ensure!(
                            batch.flat.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                            "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} observations"
                        );
                        batch.histograms.push(SeriesHistogram {
                            labels: series_labels.clone(),
                            histogram: h,
                        });
                    }
                    for ex in exemplars_buf.drain(..) {
                        if batch.exemplars.len() >= MAX_PUSH_EXEMPLARS {
                            break;
                        }
                        let mut ex_labels: Vec<Label> = ex
                            .labels
                            .into_iter()
                            .filter(|l| !l.name.is_empty() && !l.value.is_empty())
                            .map(|l| Label::new(l.name, l.value))
                            .collect();
                        normalize_labels(&mut ex_labels);
                        if !ex_labels.is_empty() {
                            batch.exemplars.push(SeriesExemplar {
                                series_labels: series_labels.clone(),
                                exemplar_labels: ex_labels,
                                value: ex.value,
                                ts_ms: ex.timestamp,
                            });
                        }
                    }
                }
            }
            (3, WireType::LengthDelimited) => {
                let md_slice = read_len_delimited(&mut cursor)?;
                let md = zm_core::wire::MetricMetadata::decode(md_slice)
                    .context("failed decoding RW v1 MetricMetadata")?;
                if !md.metric_family_name.is_empty() {
                    batch.metadata.push(SeriesMetadata {
                        metric_family: md.metric_family_name,
                        kind: md.kind,
                        help: md.help,
                        unit: md.unit,
                    });
                }
            }
            (1 | 3, _) => bail!("unexpected wire type in RW v1 WriteRequest"),
            _ => {
                skip_field(wire_type, tag, &mut cursor, ctx.clone())
                    .context("failed skipping unknown RW v1 WriteRequest field")?;
            }
        }
    }

    Ok(batch)
}

/// Streaming zero-`prost` RW v2 protobuf decoder writing directly into [`AgentBatch::flat`].
/// Copies the `symbols` table ONCE into `batch.flat.bytes` and resolves all `labels_refs`
/// to 16-byte [`FlatLabel`] spans with zero per-sample string copies or struct allocations!
pub fn decode_rw_v2_proto(raw: &[u8]) -> Result<AgentBatch> {
    if raw.is_empty() {
        return Ok(AgentBatch::new());
    }

    // Pass 1 (zero-copy scan): collect borrowed symbol slices & TimeSeriesV2 submessage slices.
    let mut symbols: Vec<&str> = Vec::with_capacity(64);
    let mut ts_slices: Vec<&[u8]> =
        Vec::with_capacity((raw.len() / 48).clamp(16, MAX_PUSH_SAMPLES));
    let mut sym_bytes_total = 0usize;
    let mut cursor = raw;
    let ctx = DecodeContext::default();

    while !cursor.is_empty() {
        let (tag, wire_type) = decode_key(&mut cursor)
            .context("failed decoding Prometheus Remote Write v2 protobuf")?;
        match (tag, wire_type) {
            (4, WireType::LengthDelimited) => {
                let s_bytes = read_len_delimited(&mut cursor)?;
                let s = std::str::from_utf8(s_bytes).context("non-UTF-8 symbol in RW v2")?;
                sym_bytes_total = sym_bytes_total.saturating_add(s.len());
                symbols.push(s);
            }
            (5, WireType::LengthDelimited) => {
                let ts_slice = read_len_delimited(&mut cursor)?;
                ts_slices.push(ts_slice);
            }
            (4 | 5, _) => bail!("unexpected wire type in RW v2 WriteRequestV2"),
            _ => {
                skip_field(wire_type, tag, &mut cursor, ctx.clone())
                    .context("failed skipping unknown RW v2 WriteRequestV2 field")?;
            }
        }
    }

    if !symbols.is_empty() {
        ensure!(
            symbols[0].is_empty(),
            "RW v2 invariant violation: symbols[0] must be empty string"
        );
    }

    let est_samples = ts_slices.len().min(MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(
            sym_bytes_total.max(64),
            est_samples.saturating_mul(6),
            est_samples,
        ),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };

    // Intern ALL symbols ONCE into `batch.flat.bytes` — 0 per-sample string copies!
    let mut sym_spans: Vec<(u32, u32)> = Vec::with_capacity(symbols.len());
    for s in &symbols {
        let span = batch
            .flat
            .push_bytes(s.as_bytes())
            .context("flat batch arena overflow")?;
        sym_spans.push(span);
    }

    let sym_len = sym_spans.len();
    let mut refs_buf: SmallVec<[u32; 16]> = SmallVec::new();
    let mut samples_buf: SmallVec<[(f64, i64, i64); 2]> = SmallVec::new();
    let mut histograms_buf: SmallVec<[zm_core::wire::Histogram; 1]> = SmallVec::new();
    let mut exemplars_buf: SmallVec<[zm_core::wire::ExemplarV2; 1]> = SmallVec::new();

    for mut ts_data in ts_slices {
        refs_buf.clear();
        samples_buf.clear();
        histograms_buf.clear();
        exemplars_buf.clear();
        let mut md_opt: Option<zm_core::wire::MetadataV2> = None;

        while !ts_data.is_empty() {
            let (ts_tag, ts_wt) =
                decode_key(&mut ts_data).context("failed decoding RW v2 TimeSeriesV2 key")?;
            match (ts_tag, ts_wt) {
                (1, WireType::LengthDelimited) => {
                    let mut packed = read_len_delimited(&mut ts_data)?;
                    while !packed.is_empty() {
                        let r = decode_varint(&mut packed).context("invalid RW v2 label ref")?;
                        let r_u32 = u32::try_from(r).context("RW v2 symbol ref overflow")?;
                        refs_buf.push(r_u32);
                    }
                }
                (1, WireType::Varint) => {
                    let r = decode_varint(&mut ts_data).context("invalid RW v2 label ref")?;
                    let r_u32 = u32::try_from(r).context("RW v2 symbol ref overflow")?;
                    refs_buf.push(r_u32);
                }
                (2, WireType::LengthDelimited) => {
                    let s_slice = read_len_delimited(&mut ts_data)?;
                    samples_buf.push(decode_wire_sample(s_slice)?);
                }
                (3, WireType::LengthDelimited) => {
                    let h_slice = read_len_delimited(&mut ts_data)?;
                    let h = zm_core::wire::Histogram::decode(h_slice)
                        .context("failed decoding RW v2 Histogram")?;
                    histograms_buf.push(h);
                }
                (4, WireType::LengthDelimited) => {
                    let ex_slice = read_len_delimited(&mut ts_data)?;
                    if batch.exemplars.len() + exemplars_buf.len() < MAX_PUSH_EXEMPLARS {
                        let ex = zm_core::wire::ExemplarV2::decode(ex_slice)
                            .context("failed decoding RW v2 ExemplarV2")?;
                        exemplars_buf.push(ex);
                    }
                }
                (5, WireType::LengthDelimited) => {
                    let md_slice = read_len_delimited(&mut ts_data)?;
                    let md = zm_core::wire::MetadataV2::decode(md_slice)
                        .context("failed decoding RW v2 MetadataV2")?;
                    md_opt = Some(md);
                }
                (1..=5, _) => bail!("unexpected wire type in RW v2 TimeSeriesV2"),
                _ => {
                    skip_field(ts_wt, ts_tag, &mut ts_data, ctx.clone())
                        .context("failed skipping unknown RW v2 TimeSeriesV2 field")?;
                }
            }
        }

        ensure!(
            refs_buf.len().is_multiple_of(2),
            "RW v2 labels_refs length must be even"
        );
        let label_start = batch.flat.labels.len();
        batch.flat.labels.reserve(refs_buf.len() / 2);
        for pair in refs_buf.as_chunks::<2>().0 {
            let k_idx = pair[0] as usize;
            let v_idx = pair[1] as usize;
            let &(no, nl) = sym_spans.get(k_idx).with_context(|| {
                format!("RW v2 symbol ref {k_idx} out of bounds (len {sym_len})")
            })?;
            let &(vo, vl) = sym_spans.get(v_idx).with_context(|| {
                format!("RW v2 symbol ref {v_idx} out of bounds (len {sym_len})")
            })?;
            if nl > 0 && vl > 0 {
                batch.flat.labels.push(FlatLabel {
                    name_off: no,
                    name_len: nl,
                    val_off: vo,
                    val_len: vl,
                });
            }
        }

        let kept =
            canonicalize_flat_slice(&batch.flat.bytes, &mut batch.flat.labels[label_start..]);
        batch.flat.labels.truncate(label_start + kept);
        if kept == 0 {
            continue;
        }

        let ls_u32 = u32::try_from(label_start).context("flat label index overflow")?;
        let ll_u32 = u32::try_from(kept).context("flat label len overflow")?;

        if let Some(md) = md_opt {
            let help = symbols.get(md.help_ref as usize).with_context(|| {
                format!("RW v2 metadata help_ref {} out of bounds", md.help_ref)
            })?;
            let unit = symbols.get(md.unit_ref as usize).with_context(|| {
                format!("RW v2 metadata unit_ref {} out of bounds", md.unit_ref)
            })?;
            let family = batch.flat.labels[label_start..label_start + kept]
                .iter()
                .find(|l| batch.flat.slice_at(l.name_off, l.name_len) == b"__name__")
                .map(|l| batch.flat.str_at(l.val_off, l.val_len));
            if let Some(fam) = family {
                batch.metadata.push(SeriesMetadata {
                    metric_family: fam.to_owned(),
                    kind: md.kind,
                    help: (*help).to_owned(),
                    unit: (*unit).to_owned(),
                });
            }
        }

        if !samples_buf.is_empty() {
            ensure!(
                batch.flat.len() + batch.histograms.len() + samples_buf.len() <= MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} samples"
            );
            for &(value, ts_ms, start_ts_ms) in &samples_buf {
                batch
                    .flat
                    .push_canonical_sample(ls_u32, ll_u32, 0, value, ts_ms, start_ts_ms);
            }
        }

        if !histograms_buf.is_empty() || !exemplars_buf.is_empty() {
            let mut series_labels = Vec::with_capacity(kept);
            for l in &batch.flat.labels[label_start..label_start + kept] {
                series_labels.push(Label {
                    name: batch.flat.str_at(l.name_off, l.name_len).to_owned(),
                    value: batch.flat.str_at(l.val_off, l.val_len).to_owned(),
                });
            }
            if samples_buf.is_empty() {
                batch.flat.labels.truncate(label_start);
            }
            for h in histograms_buf.drain(..) {
                ensure!(
                    batch.flat.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                    "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} observations"
                );
                batch.histograms.push(SeriesHistogram {
                    labels: series_labels.clone(),
                    histogram: h,
                });
            }
            for ex in exemplars_buf.drain(..) {
                if batch.exemplars.len() >= MAX_PUSH_EXEMPLARS {
                    break;
                }
                ensure!(
                    ex.labels_refs.len() % 2 == 0,
                    "RW v2 exemplar labels_refs length must be even"
                );
                let mut ex_labels = Vec::with_capacity(ex.labels_refs.len() / 2);
                for pair in ex.labels_refs.as_chunks::<2>().0 {
                    let k = symbols.get(pair[0] as usize).with_context(|| {
                        format!("RW v2 exemplar symbol ref {} out of bounds", pair[0])
                    })?;
                    let v = symbols.get(pair[1] as usize).with_context(|| {
                        format!("RW v2 exemplar symbol ref {} out of bounds", pair[1])
                    })?;
                    if !k.is_empty() && !v.is_empty() {
                        ex_labels.push(Label::new(*k, *v));
                    }
                }
                normalize_labels(&mut ex_labels);
                if !ex_labels.is_empty() {
                    batch.exemplars.push(SeriesExemplar {
                        series_labels: series_labels.clone(),
                        exemplar_labels: ex_labels,
                        value: ex.value,
                        ts_ms: ex.timestamp,
                    });
                }
            }
        }
    }

    Ok(batch)
}

/// Axum HTTP handler for `POST /api/v1/write`.
///
/// Uses validated zero-reencode pass-through whenever edge transforms are disabled and all
/// downstream Remote Write targets match the incoming `(protocol, compression)` with empty
/// `write_relabel` and no `tenant_label` — rejecting corrupt payloads with HTTP 400 while
/// forwarding valid compressed `Bytes` directly with 0 per-sample heap allocations!
pub async fn handle_remote_write(
    sink: PushIngestHandle,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok());
    let ver = headers
        .get("x-prometheus-remote-write-version")
        .and_then(|v| v.to_str().ok());

    let is_v2 = detect_is_v2(ct, ver);
    let wire_proto = if is_v2 { WireProto::V2 } else { WireProto::V1 };
    let enc_raw = primary_encoding(ce);
    let wire_comp = match enc_raw {
        Some(e) if e.eq_ignore_ascii_case("snappy") => Some(WireComp::Snappy),
        Some(e) if e.eq_ignore_ascii_case("zstd") => Some(WireComp::Zstd),
        // Omitted Content-Encoding defaults to Snappy in Prometheus Remote Write.
        None => Some(WireComp::Snappy),
        _ => None,
    };

    // Validated zero-reencode pass-through fast path!
    if let Some(comp) = wire_comp
        && sink.can_passthrough_rw(wire_proto, comp)
    {
        enum FastAttempt {
            Passthrough(IngestCounts),
            FallbackBatch(AgentBatch),
            BadRequest(anyhow::Error),
        }

        let attempt = DECODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let decomp_res = match comp {
                WireComp::Snappy => scratch.decompress_snappy(&body),
                WireComp::Zstd => scratch.decompress_zstd(&body),
            };
            let raw = match decomp_res {
                Ok(r) => r,
                Err(err) => {
                    // When Content-Encoding was omitted, gracefully fall back to uncompressed proto
                    // matching `decode_remote_write` semantics; otherwise reject corrupt frame with 400!
                    scratch.trim();
                    if enc_raw.is_none() && body.len() <= MAX_PUSH_BODY_BYTES {
                        return match decode_proto_by_version(&body, is_v2) {
                            Ok(b) => FastAttempt::FallbackBatch(b),
                            Err(e) => FastAttempt::BadRequest(e),
                        };
                    }
                    return FastAttempt::BadRequest(err);
                }
            };

            let raw_len = raw.len();
            let val_res = if is_v2 {
                validate_rw_v2_proto(raw)
            } else {
                validate_rw_v1_proto(raw)
            };
            let validated = match val_res {
                Ok(v) => v,
                Err(err) => {
                    scratch.trim();
                    return FastAttempt::BadRequest(err);
                }
            };

            // Valid empty request -> return 204 immediately without enqueueing empty block.
            if validated.samples == 0
                && validated.histograms == 0
                && validated.exemplars == 0
                && !validated.has_metadata
            {
                scratch.trim();
                let counts = IngestCounts::default();
                sink.stats
                    .push_requests_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return FastAttempt::Passthrough(counts);
            }

            let pb = PassthroughBlock {
                proto: wire_proto,
                comp,
                samples: validated.samples.min(u32::MAX as usize) as u32,
                histograms: validated.histograms.min(u32::MAX as usize) as u32,
                exemplars: validated.exemplars.min(u32::MAX as usize) as u32,
                has_metadata: validated.has_metadata,
                raw_bytes: raw_len,
                payload: body.clone(), // O(1) refcount bump!
            };
            if let Some(counts) = sink.try_submit_passthrough(&pb) {
                scratch.trim();
                return FastAttempt::Passthrough(counts);
            }

            // Target needed splitting/filtering (e.g. > max_block_samples): decode directly from
            // the already-decompressed scratch buffer without decompressing twice!
            let decoded = decode_proto_by_version(raw, is_v2);
            scratch.trim();
            match decoded {
                Ok(b) => FastAttempt::FallbackBatch(b),
                Err(e) => FastAttempt::BadRequest(e),
            }
        });

        match attempt {
            FastAttempt::Passthrough(counts) => return rw_success_response(counts),
            FastAttempt::FallbackBatch(batch) => {
                let counts = sink.submit(batch);
                return rw_success_response(counts);
            }
            FastAttempt::BadRequest(err) => {
                sink.record_error();
                return (
                    StatusCode::BAD_REQUEST,
                    format!("invalid remote write: {err}"),
                )
                    .into_response();
            }
        }
    }

    match decode_remote_write(&body, ct, ce, ver) {
        Ok(batch) => {
            let counts = sink.submit(batch);
            rw_success_response(counts)
        }
        Err(err) => {
            sink.record_error();
            (
                StatusCode::BAD_REQUEST,
                format!("invalid remote write: {err}"),
            )
                .into_response()
        }
    }
}

#[inline]
fn usize_header_value(n: usize) -> Option<HeaderValue> {
    if n == 0 {
        return Some(HeaderValue::from_static("0"));
    }
    let mut buf = [0u8; 20];
    let mut val = n;
    let mut pos = buf.len();
    while val > 0 {
        pos -= 1;
        buf[pos] = b'0' + (val % 10) as u8;
        val /= 10;
    }
    HeaderValue::from_bytes(&buf[pos..]).ok()
}

fn rw_success_response(counts: IngestCounts) -> Response {
    let mut resp = StatusCode::NO_CONTENT.into_response();
    let h = resp.headers_mut();
    if let Some(v) = usize_header_value(counts.samples) {
        h.insert(HeaderName::from_static(RW_SAMPLES_HDR), v);
    }
    if let Some(v) = usize_header_value(counts.histograms) {
        h.insert(HeaderName::from_static(RW_HISTOGRAMS_HDR), v);
    }
    if let Some(v) = usize_header_value(counts.exemplars) {
        h.insert(HeaderName::from_static(RW_EXEMPLARS_HDR), v);
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AgentConfig, Compression, RemoteWriteConfig, RemoteWriteProtocol};
    use crate::model::{STALE_NAN, SeriesSample, get_label};
    use crate::remotewrite::{compress_payload, encode_rw_v1, encode_rw_v2};
    use axum::Router;
    use axum::routing::post;
    use parking_lot::Mutex;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpListener;

    #[test]
    fn decodes_rw_v1_snappy_and_rw_v2_zstd_bit_exact() {
        let mut batch = AgentBatch::new();
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "req_total"),
                Label::new("env", "prod"),
            ],
            value: -0.0,
            ts_ms: 1_700_000_000_000,
            start_ts_ms: 1_699_000_000_000,
        });
        batch.samples.push(SeriesSample {
            labels: vec![
                Label::new("__name__", "req_total"),
                Label::new("env", "prod"),
            ],
            value: STALE_NAN,
            ts_ms: 1_700_000_015_000,
            start_ts_ms: 1_699_000_000_000,
        });
        batch.histograms.push(SeriesHistogram {
            labels: vec![Label::new("__name__", "dur_s")],
            histogram: zm_core::wire::Histogram {
                count: Some(zm_core::wire::Count::Int(5)),
                sum: 1.25,
                schema: 2,
                timestamp: 1_700_000_000_000,
                ..Default::default()
            },
        });
        batch.exemplars.push(SeriesExemplar {
            series_labels: vec![
                Label::new("__name__", "req_total"),
                Label::new("env", "prod"),
            ],
            exemplar_labels: vec![Label::new("trace_id", "abc123")],
            value: 0.5,
            ts_ms: 1_700_000_000_000,
        });
        batch.metadata.push(SeriesMetadata {
            metric_family: "req_total".into(),
            kind: 1,
            help: "Requests".into(),
            unit: "requests".into(),
        });

        let v1_wire =
            compress_payload(&encode_rw_v1(&batch, true, true, true), Compression::Snappy).unwrap();
        let dec1 = decode_remote_write(
            &v1_wire,
            Some("application/x-protobuf"),
            Some("snappy"),
            Some("0.1.0"),
        )
        .unwrap();
        assert_eq!(dec1.sample_count(), 2);
        assert_eq!(dec1.histograms.len(), 1);
        assert_eq!(dec1.exemplars.len(), 1);
        assert_eq!(dec1.flat.samples[0].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(dec1.flat.samples[1].value.to_bits(), STALE_NAN.to_bits());

        let v2_wire =
            compress_payload(&encode_rw_v2(&batch, true, true, true), Compression::Zstd).unwrap();
        let dec2 = decode_remote_write(
            &v2_wire,
            Some("application/x-protobuf;proto=io.prometheus.write.v2.Request"),
            Some("zstd"),
            Some("2.0.0"),
        )
        .unwrap();
        assert_eq!(dec2.sample_count(), 2);
        assert_eq!(dec2.histograms.len(), 1);
        assert_eq!(dec2.exemplars.len(), 1);
        assert_eq!(dec2.flat.samples[0].start_ts_ms, 1_699_000_000_000);
        assert_eq!(
            get_label(&dec2.exemplars[0].exemplar_labels, "trace_id"),
            Some("abc123")
        );
    }

    #[test]
    fn rw_v2_rejects_out_of_bounds_symbol_ref_and_invalid_symbol0() {
        let bad = zm_core::wire::WriteRequestV2 {
            symbols: vec!["not-empty".into()],
            timeseries: vec![],
        };
        assert!(decode_rw_v2_proto(&bad.encode_to_vec()).is_err());
        assert!(validate_rw_v2_proto(&bad.encode_to_vec()).is_err());

        let oob = zm_core::wire::WriteRequestV2 {
            symbols: vec![String::new(), "k".into()],
            timeseries: vec![zm_core::wire::TimeSeriesV2 {
                labels_refs: vec![1, 99],
                ..Default::default()
            }],
        };
        assert!(decode_rw_v2_proto(&oob.encode_to_vec()).is_err());
        assert!(validate_rw_v2_proto(&oob.encode_to_vec()).is_err());
    }

    #[test]
    fn fuzz_remote_write_decoders_never_panic() {
        use zm_core::prop::Rng;
        let mut rng = Rng::new(Rng::seed_for("fuzz_rw_push"));
        for _ in 0..200 {
            let len = rng.next_usize(128);
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                buf.push(rng.next_usize(256) as u8);
            }
            let _ = decode_remote_write(&buf, Some("application/x-protobuf"), Some("snappy"), None);
            let _ = decode_remote_write(
                &buf,
                Some("application/x-protobuf;proto=io.prometheus.write.v2.Request"),
                Some("zstd"),
                Some("2.0.0"),
            );
            let _ = validate_rw_v1_proto(&buf);
            let _ = validate_rw_v2_proto(&buf);
        }
    }

    #[test]
    fn decode_rw_v1_streaming_handles_multi_sample_single_hist_and_unknown_fields() {
        let mut req = zm_core::wire::WriteRequest::default();
        req.timeseries.push(zm_core::wire::TimeSeries {
            labels: vec![
                zm_core::wire::Label {
                    name: "b".into(),
                    value: "2".into(),
                },
                zm_core::wire::Label {
                    name: "__name__".into(),
                    value: "multi_s".into(),
                },
            ],
            samples: vec![
                zm_core::wire::Sample {
                    value: 1.0,
                    timestamp: 100,
                    start_timestamp: 50,
                },
                zm_core::wire::Sample {
                    value: -0.0,
                    timestamp: 200,
                    start_timestamp: 50,
                },
            ],
            exemplars: vec![],
            histograms: vec![],
        });
        req.timeseries.push(zm_core::wire::TimeSeries {
            labels: vec![zm_core::wire::Label {
                name: "__name__".into(),
                value: "single_s".into(),
            }],
            samples: vec![zm_core::wire::Sample {
                value: STALE_NAN,
                timestamp: 300,
                start_timestamp: 0,
            }],
            exemplars: vec![],
            histograms: vec![],
        });
        req.timeseries.push(zm_core::wire::TimeSeries {
            labels: vec![zm_core::wire::Label {
                name: "__name__".into(),
                value: "hist_only".into(),
            }],
            samples: vec![],
            exemplars: vec![],
            histograms: vec![zm_core::wire::Histogram {
                count: Some(zm_core::wire::Count::Int(3)),
                sum: 4.5,
                schema: 2,
                timestamp: 400,
                ..Default::default()
            }],
        });

        let mut raw = req.encode_to_vec();
        prost::encoding::encode_key(99, prost::encoding::WireType::Varint, &mut raw);
        prost::encoding::encode_varint(12345, &mut raw);

        let mut neg_zero_batch = AgentBatch::new();
        neg_zero_batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "neg_zero_s")],
            value: -0.0,
            ts_ms: 250,
            start_ts_ms: 0,
        });
        let neg_zero_raw =
            crate::remotewrite::encode_rw_v1_owned(neg_zero_batch, false, false, false);
        let neg_zero_dec = decode_rw_v1_proto(&neg_zero_raw).unwrap();
        assert_eq!(neg_zero_dec.sample_count(), 1);
        assert_eq!(
            neg_zero_dec.flat.samples[0].value.to_bits(),
            (-0.0f64).to_bits()
        );

        let batch = decode_rw_v1_proto(&raw).unwrap();
        assert_eq!(batch.sample_count(), 3);
        assert_eq!(batch.histograms.len(), 1);
        assert_eq!(batch.flat.samples[0].value, 1.0);
        assert_eq!(batch.flat.samples[0].start_ts_ms, 50);
        assert_eq!(batch.flat.samples[1].value, 0.0);
        assert_eq!(batch.flat.samples[2].value.to_bits(), STALE_NAN.to_bits());
        assert_eq!(batch.histograms[0].histogram.sum, 4.5);
    }

    #[tokio::test]
    async fn passthrough_rejects_corrupt_frames_with_400_and_forwards_valid_v1_v2_losslessly() {
        // Test BOTH RW v1 Snappy -> RW v1 Snappy AND RW v2 Zstd -> RW v2 Zstd pass-through!
        for (proto, comp, ct, ce, ver) in [
            (
                RemoteWriteProtocol::V1,
                Compression::Snappy,
                "application/x-protobuf",
                "snappy",
                "0.1.0",
            ),
            (
                RemoteWriteProtocol::V2,
                Compression::Zstd,
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                "zstd",
                "2.0.0",
            ),
        ] {
            let received = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
            let rx_c = Arc::clone(&received);
            let app = Router::new().route(
                "/api/v1/write",
                post(move |body: Bytes| {
                    let rx = Arc::clone(&rx_c);
                    async move {
                        rx.lock().push(body.to_vec());
                        StatusCode::NO_CONTENT
                    }
                }),
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });

            let dir = tempfile::tempdir().unwrap();
            let cfg = AgentConfig {
                spool_dir: dir.path().join("spool"),
                remote_write: vec![RemoteWriteConfig {
                    url: format!("http://{addr}/api/v1/write"),
                    protocol: proto,
                    compression: Some(comp),
                    flush_interval: Duration::from_millis(20),
                    queues: 1,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let stats = Arc::new(crate::stats::AgentStats::new());
            let pipe =
                Arc::new(crate::AgentPipeline::from_config(&cfg, Arc::clone(&stats)).unwrap());
            let sink = PushIngestHandle::new(
                Arc::new(parking_lot::RwLock::new(Arc::clone(&pipe))),
                Arc::clone(&stats),
            );

            let mk_headers = || {
                let mut h = HeaderMap::new();
                h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
                h.insert(header::CONTENT_ENCODING, HeaderValue::from_static(ce));
                h.insert(
                    HeaderName::from_static("x-prometheus-remote-write-version"),
                    HeaderValue::from_static(ver),
                );
                h
            };

            // 1. Garbage compressed bytes -> MUST reject with 400!
            let r_bad_comp = handle_remote_write(
                sink.clone(),
                mk_headers(),
                Bytes::from_static(b"\xff\xfe\x00not_valid_compressed_frame"),
            )
            .await;
            assert_eq!(r_bad_comp.status(), StatusCode::BAD_REQUEST);

            // 2. Valid compression wrapping corrupt/truncated protobuf -> MUST reject with 400!
            let bad_proto_wire = compress_payload(b"\x0a\xff\x01\x01", comp).unwrap();
            let r_bad_proto =
                handle_remote_write(sink.clone(), mk_headers(), Bytes::from(bad_proto_wire)).await;
            assert_eq!(r_bad_proto.status(), StatusCode::BAD_REQUEST);

            // 3. Valid compressed payload -> forwarded byte-identically with 204 & exact header!
            let mut batch = AgentBatch::new();
            batch.samples.push(SeriesSample {
                labels: vec![
                    Label::new("__name__", "pt_metric"),
                    Label::new("env", "prod"),
                ],
                value: -0.0,
                ts_ms: 1_700_000_000_000,
                start_ts_ms: 1_699_000_000_000,
            });
            let raw = match proto {
                RemoteWriteProtocol::V1 => encode_rw_v1(&batch, true, true, true),
                _ => encode_rw_v2(&batch, true, true, true),
            };
            let valid_wire = compress_payload(&raw, comp).unwrap();
            let resp =
                handle_remote_write(sink.clone(), mk_headers(), Bytes::from(valid_wire.clone()))
                    .await;
            assert_eq!(resp.status(), StatusCode::NO_CONTENT);
            assert_eq!(
                resp.headers()
                    .get(RW_SAMPLES_HDR)
                    .and_then(|v| v.to_str().ok()),
                Some("1")
            );

            tokio::time::timeout(Duration::from_secs(3), async {
                while received.lock().is_empty() {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            })
            .await
            .expect("passthrough payload did not arrive downstream");

            // Exact byte-for-byte identity proves ZERO re-encoding occurred!
            assert_eq!(received.lock()[0], valid_wire);

            pipe.shutdown().await;
            srv.abort();
        }
    }
}

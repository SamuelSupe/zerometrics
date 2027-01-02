//! Prometheus Remote Write v1 & v2 push ingestion (`POST /api/v1/write`).
//!
//! Supports Snappy, Zstd, gzip, and raw payloads; decodes RW v1 (`WriteRequest`) and RW v2
//! (`proto=io.prometheus.write.v2.Request`, symbol-table decoding); preserves bit-exact IEEE-754
//! values, Native Histograms, Exemplars, and Metadata; and returns accurate
//! `X-Prometheus-Remote-Write-{Samples,Histograms,Exemplars}-Written` headers.

use crate::http_util::decompress_bounded;
use crate::ingest::{
    IngestCounts, MAX_PUSH_BODY_BYTES, MAX_PUSH_EXEMPLARS, MAX_PUSH_SAMPLES, PushIngestHandle,
};
use crate::model::{
    AgentBatch, Label, SeriesExemplar, SeriesHistogram, SeriesMetadata, SeriesSample,
    metric_name_canonical, normalize_labels,
};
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

thread_local! {
    static DECODE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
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
fn decode_proto_by_version(raw: &[u8], is_v2: bool) -> Result<AgentBatch> {
    if is_v2 {
        decode_rw_v2_proto(raw)
    } else {
        decode_rw_v1_proto(raw)
    }
}

/// Decode a Prometheus Remote Write v1 or v2 HTTP body into an [`AgentBatch`].
pub fn decode_remote_write(
    body: &[u8],
    content_type: Option<&str>,
    content_encoding: Option<&str>,
    rw_version: Option<&str>,
) -> Result<AgentBatch> {
    let ver = rw_version.unwrap_or("").trim();
    let is_v2 = ver.starts_with("2.")
        || content_type
            .is_some_and(|ct| contains_ascii_ignore_case(ct, b"io.prometheus.write.v2.request"));

    // Extract primary Content-Encoding token without allocating.
    let enc_raw = content_encoding
        .map(|s| s.split(',').next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty());

    match enc_raw {
        Some(enc) if enc.eq_ignore_ascii_case("snappy") => decode_snappy_with_scratch(body, is_v2),
        Some(enc) if enc.eq_ignore_ascii_case("identity") || enc.eq_ignore_ascii_case("none") => {
            ensure!(
                body.len() <= MAX_PUSH_BODY_BYTES,
                "remote write body exceeds {} bytes",
                MAX_PUSH_BODY_BYTES
            );
            decode_proto_by_version(body, is_v2)
        }
        Some(enc) => {
            let raw = decompress_bounded(body, Some(enc), MAX_PUSH_BODY_BYTES)?;
            decode_proto_by_version(&raw, is_v2)
        }
        None => {
            // Default Content-Encoding in Prometheus Remote Write is Snappy when header is omitted,
            // with graceful raw protobuf fallback if caller sends uncompressed bytes without header.
            ensure!(
                body.len() <= MAX_PUSH_BODY_BYTES,
                "remote write body exceeds {} bytes",
                MAX_PUSH_BODY_BYTES
            );
            match decode_snappy_with_scratch(body, is_v2) {
                Ok(batch) => Ok(batch),
                Err(_) => decode_proto_by_version(body, is_v2),
            }
        }
    }
}

fn decode_snappy_with_scratch(body: &[u8], is_v2: bool) -> Result<AgentBatch> {
    let decoded_len = snap::raw::decompress_len(body).context("invalid snappy frame header")?;
    ensure!(
        decoded_len <= MAX_PUSH_BODY_BYTES,
        "snappy decompressed size {decoded_len} exceeds limit {MAX_PUSH_BODY_BYTES}"
    );
    DECODE_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() < decoded_len {
            buf.resize(decoded_len, 0);
        }
        let written = snap::raw::Decoder::new()
            .decompress(body, &mut buf[..decoded_len])
            .context("snappy decompression failed")?;
        let res = decode_proto_by_version(&buf[..written], is_v2);
        if buf.capacity() > MAX_RETAINED_DECODE_BUF {
            buf.clear();
            buf.shrink_to(MAX_RETAINED_DECODE_BUF);
        }
        res
    })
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
fn decode_wire_label(mut data: &[u8]) -> Result<(String, String)> {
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
                let name_str = std::str::from_utf8(&data[2..val_tag_pos])
                    .context("non-UTF-8 label name in RW v1")?;
                let value_str = std::str::from_utf8(&data[val_start..])
                    .context("non-UTF-8 label value in RW v1")?;
                return Ok((name_str.to_owned(), value_str.to_owned()));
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
    let name_str = std::str::from_utf8(name).context("non-UTF-8 label name in RW v1")?;
    let value_str = std::str::from_utf8(value).context("non-UTF-8 label value in RW v1")?;
    Ok((name_str.to_owned(), value_str.to_owned()))
}

#[inline]
fn decode_wire_sample(mut data: &[u8]) -> Result<(f64, i64, i64)> {
    // Fast path for standard RW v1 Sample layout: [0x09, f64(8 bytes), 0x10, varint timestamp].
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

/// Decode uncompressed RW v1 protobuf (`WriteRequest`) directly into an [`AgentBatch`]
/// without intermediate `TimeSeries` / `Vec<wire::Label>` / `Vec<Sample>` allocations and
/// moving `labels` directly when a series carries a single sample.
pub fn decode_rw_v1_proto(raw: &[u8]) -> Result<AgentBatch> {
    let mut batch = AgentBatch::new();
    if raw.is_empty() {
        return Ok(batch);
    }
    batch
        .samples
        .reserve((raw.len() / 64).clamp(16, MAX_PUSH_SAMPLES));

    let mut cursor = raw;
    let ctx = DecodeContext::default();
    let mut samples_buf: SmallVec<[(f64, i64, i64); 2]> = SmallVec::new();

    while !cursor.is_empty() {
        let (tag, wire_type) = decode_key(&mut cursor)
            .context("failed decoding Prometheus Remote Write v1 protobuf")?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                let mut ts_data = read_len_delimited(&mut cursor)?;
                let mut labels: Vec<Label> = Vec::with_capacity(6);
                let mut canonical = true;
                samples_buf.clear();
                let mut histograms: Vec<zm_core::wire::Histogram> = Vec::new();
                let mut exemplars: Vec<zm_core::wire::Exemplar> = Vec::new();

                while !ts_data.is_empty() {
                    let (ts_tag, ts_wt) =
                        decode_key(&mut ts_data).context("failed decoding RW v1 TimeSeries key")?;
                    match (ts_tag, ts_wt) {
                        (1, WireType::LengthDelimited) => {
                            let l_slice = read_len_delimited(&mut ts_data)?;
                            let (name, value) = decode_wire_label(l_slice)?;
                            if !name.is_empty() && !value.is_empty() {
                                if canonical
                                    && let Some(prev) = labels.last()
                                    && prev.name.as_str() >= name.as_str()
                                {
                                    canonical = false;
                                }
                                labels.push(Label { name, value });
                            }
                        }
                        (2, WireType::LengthDelimited) => {
                            let s_slice = read_len_delimited(&mut ts_data)?;
                            samples_buf.push(decode_wire_sample(s_slice)?);
                        }
                        (3, WireType::LengthDelimited) => {
                            let ex_slice = read_len_delimited(&mut ts_data)?;
                            if batch.exemplars.len() + exemplars.len() < MAX_PUSH_EXEMPLARS {
                                let ex = zm_core::wire::Exemplar::decode(ex_slice)
                                    .context("failed decoding RW v1 Exemplar")?;
                                exemplars.push(ex);
                            }
                        }
                        (4, WireType::LengthDelimited) => {
                            let h_slice = read_len_delimited(&mut ts_data)?;
                            let h = zm_core::wire::Histogram::decode(h_slice)
                                .context("failed decoding RW v1 Histogram")?;
                            histograms.push(h);
                        }
                        (1..=4, _) => bail!("unexpected wire type in RW v1 TimeSeries"),
                        _ => {
                            skip_field(ts_wt, ts_tag, &mut ts_data, ctx.clone())
                                .context("failed skipping unknown RW v1 TimeSeries field")?;
                        }
                    }
                }

                if !canonical {
                    normalize_labels(&mut labels);
                }
                if labels.is_empty() {
                    continue;
                }

                // Fast zero-clone move path: 1 sample, no histograms/exemplars (most RW pushes!).
                if samples_buf.len() == 1 && histograms.is_empty() && exemplars.is_empty() {
                    ensure!(
                        batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    );
                    let (value, ts_ms, start_ts_ms) = samples_buf[0];
                    batch.samples.push(SeriesSample {
                        labels,
                        value,
                        ts_ms,
                        start_ts_ms,
                    });
                    continue;
                }

                if histograms.is_empty() && exemplars.is_empty() && !samples_buf.is_empty() {
                    let count = samples_buf.len();
                    ensure!(
                        batch.samples.len() + batch.histograms.len() + count <= MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    );
                    for &(value, ts_ms, start_ts_ms) in &samples_buf[..count - 1] {
                        batch.samples.push(SeriesSample {
                            labels: labels.clone(),
                            value,
                            ts_ms,
                            start_ts_ms,
                        });
                    }
                    let (value, ts_ms, start_ts_ms) = samples_buf[count - 1];
                    batch.samples.push(SeriesSample {
                        labels,
                        value,
                        ts_ms,
                        start_ts_ms,
                    });
                    continue;
                }

                if samples_buf.is_empty() && histograms.len() == 1 && exemplars.is_empty() {
                    ensure!(
                        batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} observations"
                    );
                    if let Some(h) = histograms.into_iter().next() {
                        batch.histograms.push(SeriesHistogram {
                            labels,
                            histogram: h,
                        });
                    }
                    continue;
                }

                for &(value, ts_ms, start_ts_ms) in &samples_buf {
                    ensure!(
                        batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    );
                    batch.samples.push(SeriesSample {
                        labels: labels.clone(),
                        value,
                        ts_ms,
                        start_ts_ms,
                    });
                }

                for h in histograms {
                    ensure!(
                        batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                        "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} observations"
                    );
                    batch.histograms.push(SeriesHistogram {
                        labels: labels.clone(),
                        histogram: h,
                    });
                }

                for ex in exemplars {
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
                            series_labels: labels.clone(),
                            exemplar_labels: ex_labels,
                            value: ex.value,
                            ts_ms: ex.timestamp,
                        });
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

/// Decode uncompressed RW v2 protobuf (`zm_core::wire::WriteRequestV2`) validating all symbol refs.
pub fn decode_rw_v2_proto(raw: &[u8]) -> Result<AgentBatch> {
    let req = zm_core::wire::WriteRequestV2::decode(raw)
        .context("failed decoding Prometheus Remote Write v2 protobuf")?;

    let syms = &req.symbols;
    if !syms.is_empty() {
        ensure!(
            syms[0].is_empty(),
            "RW v2 invariant violation: symbols[0] must be empty string"
        );
    }

    let lookup = |idx: u32| -> Result<&str> {
        syms.get(idx as usize)
            .map(String::as_str)
            .with_context(|| format!("RW v2 symbol ref {idx} out of bounds (len {})", syms.len()))
    };

    let mut batch = AgentBatch::new();
    batch
        .samples
        .reserve(req.timeseries.len().min(MAX_PUSH_SAMPLES));

    for ts in req.timeseries {
        ensure!(
            ts.labels_refs.len() % 2 == 0,
            "RW v2 labels_refs length must be even"
        );
        let mut labels = Vec::with_capacity(ts.labels_refs.len() / 2);
        for pair in ts.labels_refs.as_chunks::<2>().0 {
            let k = lookup(pair[0])?;
            let v = lookup(pair[1])?;
            if !k.is_empty() && !v.is_empty() {
                labels.push(Label::new(k, v));
            }
        }
        normalize_labels(&mut labels);
        if labels.is_empty() {
            continue;
        }

        if let Some(md) = ts.metadata
            && let Some(family) = metric_name_canonical(&labels)
        {
            let help = lookup(md.help_ref)?;
            let unit = lookup(md.unit_ref)?;
            batch.metadata.push(SeriesMetadata {
                metric_family: family.to_owned(),
                kind: md.kind,
                help: help.to_owned(),
                unit: unit.to_owned(),
            });
        }

        // Fast zero-clone move path when a series has 1 sample and no histograms/exemplars.
        if ts.samples.len() == 1 && ts.histograms.is_empty() && ts.exemplars.is_empty() {
            ensure!(
                batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} samples"
            );
            if let Some(s) = ts.samples.into_iter().next() {
                batch.samples.push(SeriesSample {
                    labels,
                    value: s.value,
                    ts_ms: s.timestamp,
                    start_ts_ms: s.start_timestamp,
                });
            }
            continue;
        }

        if ts.histograms.is_empty() && ts.exemplars.is_empty() && !ts.samples.is_empty() {
            let count = ts.samples.len();
            ensure!(
                batch.samples.len() + batch.histograms.len() + count <= MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} samples"
            );
            let mut it = ts.samples.into_iter();
            for _ in 0..count - 1 {
                if let Some(s) = it.next() {
                    batch.samples.push(SeriesSample {
                        labels: labels.clone(),
                        value: s.value,
                        ts_ms: s.timestamp,
                        start_ts_ms: s.start_timestamp,
                    });
                }
            }
            if let Some(s) = it.next() {
                batch.samples.push(SeriesSample {
                    labels,
                    value: s.value,
                    ts_ms: s.timestamp,
                    start_ts_ms: s.start_timestamp,
                });
            }
            continue;
        }

        if ts.samples.is_empty() && ts.histograms.len() == 1 && ts.exemplars.is_empty() {
            ensure!(
                batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} observations"
            );
            if let Some(h) = ts.histograms.into_iter().next() {
                batch.histograms.push(SeriesHistogram {
                    labels,
                    histogram: h,
                });
            }
            continue;
        }

        for s in ts.samples {
            ensure!(
                batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} samples"
            );
            batch.samples.push(SeriesSample {
                labels: labels.clone(),
                value: s.value,
                ts_ms: s.timestamp,
                start_ts_ms: s.start_timestamp,
            });
        }

        for h in ts.histograms {
            ensure!(
                batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                "remote write v2 exceeds maximum {MAX_PUSH_SAMPLES} observations"
            );
            batch.histograms.push(SeriesHistogram {
                labels: labels.clone(),
                histogram: h,
            });
        }

        for ex in ts.exemplars {
            if batch.exemplars.len() >= MAX_PUSH_EXEMPLARS {
                break;
            }
            ensure!(
                ex.labels_refs.len() % 2 == 0,
                "RW v2 exemplar labels_refs length must be even"
            );
            let mut ex_labels = Vec::with_capacity(ex.labels_refs.len() / 2);
            for pair in ex.labels_refs.as_chunks::<2>().0 {
                let k = lookup(pair[0])?;
                let v = lookup(pair[1])?;
                if !k.is_empty() && !v.is_empty() {
                    ex_labels.push(Label::new(k, v));
                }
            }
            normalize_labels(&mut ex_labels);
            if !ex_labels.is_empty() {
                batch.exemplars.push(SeriesExemplar {
                    series_labels: labels.clone(),
                    exemplar_labels: ex_labels,
                    value: ex.value,
                    ts_ms: ex.timestamp,
                });
            }
        }
    }

    Ok(batch)
}

/// Axum HTTP handler for `POST /api/v1/write`.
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
    use crate::config::Compression;
    use crate::model::{STALE_NAN, get_label};
    use crate::remotewrite::{compress_payload, encode_rw_v1, encode_rw_v2};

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

        // V1 + Snappy
        let v1_wire =
            compress_payload(&encode_rw_v1(&batch, true, true, true), Compression::Snappy).unwrap();
        let dec1 = decode_remote_write(
            &v1_wire,
            Some("application/x-protobuf"),
            Some("snappy"),
            Some("0.1.0"),
        )
        .unwrap();
        assert_eq!(dec1.samples.len(), 2);
        assert_eq!(dec1.histograms.len(), 1);
        assert_eq!(dec1.exemplars.len(), 1);
        assert_eq!(dec1.samples[0].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(dec1.samples[1].value.to_bits(), STALE_NAN.to_bits());

        // V2 + Zstd
        let v2_wire =
            compress_payload(&encode_rw_v2(&batch, true, true, true), Compression::Zstd).unwrap();
        let dec2 = decode_remote_write(
            &v2_wire,
            Some("application/x-protobuf;proto=io.prometheus.write.v2.Request"),
            Some("zstd"),
            Some("2.0.0"),
        )
        .unwrap();
        assert_eq!(dec2.samples.len(), 2);
        assert_eq!(dec2.histograms.len(), 1);
        assert_eq!(dec2.exemplars.len(), 1);
        assert_eq!(dec2.samples[0].start_ts_ms, 1_699_000_000_000);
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

        let oob = zm_core::wire::WriteRequestV2 {
            symbols: vec![String::new(), "k".into()],
            timeseries: vec![zm_core::wire::TimeSeriesV2 {
                labels_refs: vec![1, 99],
                ..Default::default()
            }],
        };
        assert!(decode_rw_v2_proto(&oob.encode_to_vec()).is_err());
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
        }
    }

    #[test]
    fn decode_rw_v1_streaming_handles_multi_sample_single_hist_and_unknown_fields() {
        let mut req = zm_core::wire::WriteRequest::default();
        // Multi-sample series + single-sample series + histogram-only series.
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
        // Append an unknown field (tag 99, varint 12345) to verify skip_field works cleanly.
        prost::encoding::encode_key(99, prost::encoding::WireType::Varint, &mut raw);
        prost::encoding::encode_varint(12345, &mut raw);

        // Verify bit-exact `-0.0` preservation via `encode_rw_v1_owned` (proto3 `optional double`).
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
        assert_eq!(neg_zero_dec.samples.len(), 1);
        assert_eq!(neg_zero_dec.samples[0].value.to_bits(), (-0.0f64).to_bits());

        let batch = decode_rw_v1_proto(&raw).unwrap();
        assert_eq!(batch.samples.len(), 3);
        assert_eq!(batch.histograms.len(), 1);
        assert_eq!(batch.samples[0].value, 1.0);
        assert_eq!(batch.samples[0].start_ts_ms, 50);
        assert_eq!(batch.samples[1].value, 0.0);
        assert_eq!(batch.samples[2].value.to_bits(), STALE_NAN.to_bits());
        assert_eq!(batch.histograms[0].histogram.sum, 4.5);
    }
}

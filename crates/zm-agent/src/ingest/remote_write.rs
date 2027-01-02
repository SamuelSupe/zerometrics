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
    AgentBatch, Label, SeriesExemplar, SeriesHistogram, SeriesMetadata, SeriesSample, metric_name,
    normalize_labels,
};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use prost::Message as _;

const RW_SAMPLES_HDR: &str = "x-prometheus-remote-write-samples-written";
const RW_HISTOGRAMS_HDR: &str = "x-prometheus-remote-write-histograms-written";
const RW_EXEMPLARS_HDR: &str = "x-prometheus-remote-write-exemplars-written";

/// Decode a Prometheus Remote Write v1 or v2 HTTP body into an [`AgentBatch`].
pub fn decode_remote_write(
    body: &[u8],
    content_type: Option<&str>,
    content_encoding: Option<&str>,
    rw_version: Option<&str>,
) -> Result<AgentBatch> {
    let ct = content_type.unwrap_or("").to_ascii_lowercase();
    let ver = rw_version.unwrap_or("").trim();
    let is_v2 = ct.contains("io.prometheus.write.v2.request") || ver.starts_with("2.");

    // Default Content-Encoding in Prometheus Remote Write is Snappy when header is omitted,
    // with graceful raw protobuf fallback if caller sends uncompressed bytes explicitly or without header.
    let raw = match content_encoding.map(str::trim).filter(|s| !s.is_empty()) {
        Some(enc) => decompress_bounded(body, Some(enc), MAX_PUSH_BODY_BYTES)?,
        None => {
            ensure!(
                body.len() <= MAX_PUSH_BODY_BYTES,
                "remote write body exceeds {} bytes",
                MAX_PUSH_BODY_BYTES
            );
            match decompress_bounded(body, Some("snappy"), MAX_PUSH_BODY_BYTES) {
                Ok(dec) => dec,
                Err(_) => body.to_vec(),
            }
        }
    };

    if is_v2 {
        decode_rw_v2_proto(&raw)
    } else {
        decode_rw_v1_proto(&raw)
    }
}

/// Decode uncompressed RW v1 protobuf (`zm_core::wire::WriteRequest`).
pub fn decode_rw_v1_proto(raw: &[u8]) -> Result<AgentBatch> {
    let req = zm_core::wire::WriteRequest::decode(raw)
        .context("failed decoding Prometheus Remote Write v1 protobuf")?;

    let mut batch = AgentBatch::new();
    for ts in req.timeseries {
        let mut labels: Vec<Label> = ts
            .labels
            .into_iter()
            .filter(|l| !l.name.is_empty() && !l.value.is_empty())
            .map(|l| Label::new(l.name, l.value))
            .collect();
        normalize_labels(&mut labels);
        if labels.is_empty() {
            continue;
        }

        for s in ts.samples {
            ensure!(
                batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
                "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} samples"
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
                "remote write v1 exceeds maximum {MAX_PUSH_SAMPLES} observations"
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

    for md in req.metadata {
        if !md.metric_family_name.is_empty() {
            batch.metadata.push(SeriesMetadata {
                metric_family: md.metric_family_name,
                kind: md.kind,
                help: md.help,
                unit: md.unit,
            });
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
            && let Some(family) = metric_name(&labels)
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
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let ver = headers
        .get("x-prometheus-remote-write-version")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    match decode_remote_write(&body, ct.as_deref(), ce.as_deref(), ver.as_deref()) {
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

fn rw_success_response(counts: IngestCounts) -> Response {
    let mut resp = StatusCode::NO_CONTENT.into_response();
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&counts.samples.to_string()) {
        h.insert(HeaderName::from_static(RW_SAMPLES_HDR), v);
    }
    if let Ok(v) = HeaderValue::from_str(&counts.histograms.to_string()) {
        h.insert(HeaderName::from_static(RW_HISTOGRAMS_HDR), v);
    }
    if let Ok(v) = HeaderValue::from_str(&counts.exemplars.to_string()) {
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
}

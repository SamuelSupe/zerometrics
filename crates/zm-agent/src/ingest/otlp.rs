//! OpenTelemetry OTLP/HTTP (`POST /v1/metrics`, streaming protobuf + JSON, gzip/zstd) and
//! OTLP/gRPC (`MetricsService::export`) push ingestion.
//!
//! Decodes Gauge, Sum, Histogram, ExponentialHistogram, and Summary metrics, Exemplars
//! (`trace_id`/`span_id` hex-encoded), and Resource attributes (`service.name` -> `job`,
//! `service.instance.id` -> `instance`) directly into [`FlatBatch`] with strict DoS bounds
//! and zero panics.

use crate::http_util::{decompress_bounded_into, now_ms, sanitize_label_name_cow};
use crate::ingest::{MAX_PUSH_BODY_BYTES, MAX_PUSH_EXEMPLARS, MAX_PUSH_SAMPLES, PushIngestHandle};
use crate::model::{
    AgentBatch, FlatBatch, FlatLabel, Label, STALE_NAN, SeriesExemplar, SeriesHistogram,
    SeriesMetadata, normalize_labels,
};
use anyhow::{Context, Result, bail, ensure};
use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    metrics_service_server::{MetricsService, MetricsServiceServer},
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as AnyVal};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar as OtlpExemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Histogram,
    HistogramDataPoint, NumberDataPoint, Summary, SummaryDataPoint, exemplar::Value as ExVal,
    exponential_histogram_data_point::Buckets, metric::Data as MetricData,
    number_data_point::Value as NumVal,
};
use prost::Message as _;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeMap;
use tonic::codec::CompressionEncoding;

const MAX_ATTR_DEPTH: usize = 32;
const MAX_EXEMPLAR_LABELS: usize = 32;
const MAX_ID_BYTES: usize = 64;
const MAX_HISTOGRAM_BUCKETS: usize = 65_536;
const MAX_RETAINED_OTLP_BUF: usize = 4 * 1024 * 1024;

thread_local! {
    static OTLP_DECOMP_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Tonic OTLP/gRPC `MetricsService` backed by the live [`PushIngestHandle`].
#[derive(Clone)]
pub struct OtlpGrpcCollector {
    sink: PushIngestHandle,
}

impl OtlpGrpcCollector {
    pub fn new(sink: PushIngestHandle) -> Self {
        Self { sink }
    }

    /// Wrap into a configured `MetricsServiceServer` with gzip & 32 MiB decode cap.
    pub fn into_service(self) -> MetricsServiceServer<Self> {
        MetricsServiceServer::new(self)
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Gzip)
            .max_decoding_message_size(MAX_PUSH_BODY_BYTES)
    }
}

#[tonic::async_trait]
impl MetricsService for OtlpGrpcCollector {
    async fn export(
        &self,
        request: tonic::Request<ExportMetricsServiceRequest>,
    ) -> std::result::Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
        let req = request.into_inner();
        match convert_otlp_request(req, now_ms()) {
            Ok((batch, rejected, first_err)) => {
                self.sink.submit(batch);
                let resp = ExportMetricsServiceResponse {
                    partial_success: (rejected > 0).then(|| ExportMetricsPartialSuccess {
                        rejected_data_points: rejected,
                        error_message: first_err
                            .unwrap_or_else(|| "one or more data points rejected".into()),
                    }),
                };
                Ok(tonic::Response::new(resp))
            }
            Err(err) => {
                self.sink.record_error();
                Err(tonic::Status::invalid_argument(err.to_string()))
            }
        }
    }
}

/// Axum HTTP handler for `POST /v1/metrics` (supports both `application/x-protobuf` via streaming
/// wire decoder and `application/json`).
pub async fn handle_otlp_http(sink: PushIngestHandle, headers: HeaderMap, body: Bytes) -> Response {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf")
        .split(';')
        .next()
        .unwrap_or("")
        .trim();
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok());

    let is_json = ct.eq_ignore_ascii_case("application/json");
    let is_proto = ct.is_empty() || ct.eq_ignore_ascii_case("application/x-protobuf");
    if !is_json && !is_proto {
        sink.record_error();
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected application/x-protobuf or application/json",
        )
            .into_response();
    }

    let ts_now = now_ms();
    let enc_raw = ce
        .map(|s| s.split(',').next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty());

    let decode_res = match enc_raw {
        None => {
            if body.len() > MAX_PUSH_BODY_BYTES {
                Err(anyhow::anyhow!(
                    "payload size {} exceeds limit {MAX_PUSH_BODY_BYTES}",
                    body.len()
                ))
            } else if is_json {
                decode_otlp_json(&body, ts_now)
            } else {
                decode_otlp_proto(&body, ts_now)
            }
        }
        Some(e) if e.eq_ignore_ascii_case("identity") || e.eq_ignore_ascii_case("none") => {
            if body.len() > MAX_PUSH_BODY_BYTES {
                Err(anyhow::anyhow!(
                    "payload size {} exceeds limit {MAX_PUSH_BODY_BYTES}",
                    body.len()
                ))
            } else if is_json {
                decode_otlp_json(&body, ts_now)
            } else {
                decode_otlp_proto(&body, ts_now)
            }
        }
        Some(_) => OTLP_DECOMP_SCRATCH.with(|cell| {
            let mut raw = cell.borrow_mut();
            let res =
                decompress_bounded_into(&body, ce, MAX_PUSH_BODY_BYTES, &mut raw).and_then(|()| {
                    if is_json {
                        decode_otlp_json(&raw, ts_now)
                    } else {
                        decode_otlp_proto(&raw, ts_now)
                    }
                });
            if raw.capacity() > MAX_RETAINED_OTLP_BUF {
                raw.clear();
                raw.shrink_to(MAX_RETAINED_OTLP_BUF);
            }
            res
        }),
    };

    if is_json {
        match decode_res {
            Ok((batch, rejected, first_err)) => {
                sink.submit(batch);
                let body_json = if rejected > 0 {
                    serde_json::json!({
                        "partialSuccess": {
                            "rejectedDataPoints": rejected.to_string(),
                            "errorMessage": first_err.unwrap_or_default()
                        }
                    })
                    .to_string()
                } else {
                    "{}".to_owned()
                };
                let mut resp = (StatusCode::OK, body_json).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                resp
            }
            Err(err) => {
                sink.record_error();
                (StatusCode::BAD_REQUEST, format!("invalid OTLP JSON: {err}")).into_response()
            }
        }
    } else {
        match decode_res {
            Ok((batch, rejected, first_err)) => {
                sink.submit(batch);
                let bytes = if rejected > 0 {
                    ExportMetricsServiceResponse {
                        partial_success: Some(ExportMetricsPartialSuccess {
                            rejected_data_points: rejected,
                            error_message: first_err.unwrap_or_default(),
                        }),
                    }
                    .encode_to_vec()
                } else {
                    Vec::new()
                };
                let mut resp = (StatusCode::OK, bytes).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/x-protobuf"),
                );
                resp
            }
            Err(err) => {
                sink.record_error();
                (
                    StatusCode::BAD_REQUEST,
                    format!("invalid OTLP protobuf: {err}"),
                )
                    .into_response()
            }
        }
    }
}

#[inline]
fn read_ld<'a>(cursor: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = decode_varint(cursor).context("truncated length-delimited OTLP field")? as usize;
    ensure!(cursor.len() >= len, "truncated OTLP submessage");
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

#[inline]
fn read_fixed64(cursor: &mut &[u8]) -> Result<u64> {
    ensure!(cursor.len() >= 8, "truncated OTLP fixed64 field");
    let v = u64::from_le_bytes([
        cursor[0], cursor[1], cursor[2], cursor[3], cursor[4], cursor[5], cursor[6], cursor[7],
    ]);
    *cursor = &cursor[8..];
    Ok(v)
}

#[inline]
fn decode_otlp_any_value_cow<'a>(mut data: &'a [u8]) -> Result<Cow<'a, str>> {
    let ctx = DecodeContext::default();
    let mut out: Cow<'a, str> = Cow::Borrowed("");
    while !data.is_empty() {
        let (tag, wt) = decode_key(&mut data).context("invalid OTLP AnyValue key")?;
        match (tag, wt) {
            (1, WireType::LengthDelimited) => {
                let s = std::str::from_utf8(read_ld(&mut data)?)
                    .context("non-UTF-8 OTLP string_value")?;
                out = Cow::Borrowed(s);
            }
            (2, WireType::Varint) => {
                let b = decode_varint(&mut data).context("invalid OTLP bool_value")? != 0;
                out = Cow::Borrowed(if b { "true" } else { "false" });
            }
            (3, WireType::Varint) => {
                let n = decode_varint(&mut data).context("invalid OTLP int_value")? as i64;
                out = Cow::Owned(n.to_string());
            }
            (4, WireType::SixtyFourBit) => {
                let d = f64::from_bits(read_fixed64(&mut data)?);
                out = Cow::Owned(d.to_string());
            }
            (5 | 6, WireType::LengthDelimited) => {
                // Rare nested ArrayValue / KeyValueList -> delegate to prost decoder.
                let sub = read_ld(&mut data)?;
                if tag == 5 {
                    let arr = opentelemetry_proto::tonic::common::v1::ArrayValue::decode(sub)
                        .context("invalid OTLP ArrayValue")?;
                    let mut parts = Vec::with_capacity(arr.values.len());
                    for item in &arr.values {
                        parts.push(any_to_string(item, 1)?);
                    }
                    out = Cow::Owned(serde_json::to_string(&parts).unwrap_or_default());
                } else {
                    let kvl = opentelemetry_proto::tonic::common::v1::KeyValueList::decode(sub)
                        .context("invalid OTLP KeyValueList")?;
                    let mut map = BTreeMap::new();
                    for kv in &kvl.values {
                        if let Some(ref av) = kv.value {
                            map.insert(kv.key.clone(), any_to_string(av, 1)?);
                        }
                    }
                    out = Cow::Owned(serde_json::to_string(&map).unwrap_or_default());
                }
            }
            (7, WireType::LengthDelimited) => {
                let b = read_ld(&mut data)?;
                out = Cow::Owned(base64::engine::general_purpose::STANDARD.encode(b));
            }
            (8, WireType::Varint) => {
                bail!("unsupported OTLP string index attribute");
            }
            _ => {
                skip_field(wt, tag, &mut data, ctx.clone())
                    .context("failed skipping unknown OTLP AnyValue field")?;
            }
        }
    }
    Ok(out)
}

#[inline]
fn decode_otlp_kv_cow<'a>(mut data: &'a [u8]) -> Result<(&'a str, Option<Cow<'a, str>>)> {
    let ctx = DecodeContext::default();
    let mut key: &'a str = "";
    let mut val: Option<Cow<'a, str>> = None;
    while !data.is_empty() {
        let (tag, wt) = decode_key(&mut data).context("invalid OTLP KeyValue key")?;
        match (tag, wt) {
            (1, WireType::LengthDelimited) => {
                key = std::str::from_utf8(read_ld(&mut data)?)
                    .context("non-UTF-8 OTLP attribute key")?;
            }
            (2, WireType::LengthDelimited) => {
                let av_slice = read_ld(&mut data)?;
                val = Some(decode_otlp_any_value_cow(av_slice)?);
            }
            _ => {
                skip_field(wt, tag, &mut data, ctx.clone())
                    .context("failed skipping unknown OTLP KeyValue field")?;
            }
        }
    }
    Ok((key, val))
}

fn push_common_labels_to_flat(
    common: &[Label],
    flat: &mut FlatBatch,
    out: &mut SmallVec<[FlatLabel; 8]>,
) -> Result<()> {
    out.clear();
    out.reserve(common.len());
    for l in common {
        if l.name.is_empty() || l.value.is_empty() {
            continue;
        }
        let (no, nl) = flat
            .push_bytes(l.name.as_bytes())
            .context("flat batch arena overflow")?;
        let (vo, vl) = flat
            .push_bytes(l.value.as_bytes())
            .context("flat batch arena overflow")?;
        out.push(FlatLabel {
            name_off: no,
            name_len: nl,
            val_off: vo,
            val_len: vl,
        });
    }
    Ok(())
}

/// Streaming zero-`prost` OTLP protobuf decoder for `ExportMetricsServiceRequest`, decoding
/// `Gauge` and `Sum` `NumberDataPoint`s directly into [`AgentBatch::flat`] with ~0 per-point
/// heap allocations while preserving 100% parity for Histograms, ExponentialHistograms,
/// Summaries, Exemplars, and Resource/Scope labels!
pub fn decode_otlp_proto(
    raw: &[u8],
    default_ts_ms: i64,
) -> Result<(AgentBatch, i64, Option<String>)> {
    let est = (raw.len() / 80).clamp(16, MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(raw.len().min(16 * 1024 * 1024), est * 6, est),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;

    let mut rejected = 0i64;
    let mut first_err: Option<String> = None;
    let mut cursor = raw;
    let ctx = DecodeContext::default();
    let mut common_spans: SmallVec<[FlatLabel; 8]> = SmallVec::new();

    while !cursor.is_empty() {
        let (tag, wt) = decode_key(&mut cursor).context("invalid OTLP request field key")?;
        match (tag, wt) {
            (1, WireType::LengthDelimited) => {
                let mut rm_data = read_ld(&mut cursor)?;
                let mut resource_labels: Vec<Label> = Vec::new();
                let mut scope_slices: SmallVec<[&[u8]; 4]> = SmallVec::new();

                while !rm_data.is_empty() {
                    let (rm_tag, rm_wt) =
                        decode_key(&mut rm_data).context("invalid OTLP ResourceMetrics key")?;
                    match (rm_tag, rm_wt) {
                        (1, WireType::LengthDelimited) => {
                            let mut res_data = read_ld(&mut rm_data)?;
                            let mut service_name: Option<String> = None;
                            let mut service_namespace: Option<String> = None;
                            while !res_data.is_empty() {
                                let (r_tag, r_wt) = decode_key(&mut res_data)
                                    .context("invalid OTLP Resource key")?;
                                match (r_tag, r_wt) {
                                    (1, WireType::LengthDelimited) => {
                                        let kv_slice = read_ld(&mut res_data)?;
                                        let (k, v_opt) = decode_otlp_kv_cow(kv_slice)?;
                                        if let Some(v) = v_opt
                                            && !v.is_empty()
                                        {
                                            match k {
                                                "service.name" => {
                                                    service_name = Some(v.into_owned())
                                                }
                                                "service.namespace" => {
                                                    service_namespace = Some(v.into_owned())
                                                }
                                                "service.instance.id" => resource_labels
                                                    .push(Label::new("instance", v.into_owned())),
                                                other
                                                    if !other.is_empty() && other != "__name__" =>
                                                {
                                                    let san = sanitize_label_name_cow(other);
                                                    resource_labels.push(Label::new(
                                                        format!("resource_{san}"),
                                                        v.into_owned(),
                                                    ));
                                                }
                                                _ => {}
                                            }
                                        }
                                    }
                                    _ => {
                                        skip_field(r_wt, r_tag, &mut res_data, ctx.clone())
                                            .context("failed skipping OTLP Resource field")?;
                                    }
                                }
                            }
                            if let Some(svc) = service_name {
                                let job = match service_namespace {
                                    Some(ns) => format!("{ns}/{svc}"),
                                    None => svc,
                                };
                                resource_labels.push(Label::new("job", job));
                            }
                        }
                        (2, WireType::LengthDelimited) => {
                            scope_slices.push(read_ld(&mut rm_data)?);
                        }
                        _ => {
                            skip_field(rm_wt, rm_tag, &mut rm_data, ctx.clone())
                                .context("failed skipping OTLP ResourceMetrics field")?;
                        }
                    }
                }

                for mut sm_data in scope_slices {
                    let mut common = resource_labels.clone();
                    let mut metric_slices: SmallVec<[&[u8]; 8]> = SmallVec::new();
                    while !sm_data.is_empty() {
                        let (sm_tag, sm_wt) =
                            decode_key(&mut sm_data).context("invalid OTLP ScopeMetrics key")?;
                        match (sm_tag, sm_wt) {
                            (1, WireType::LengthDelimited) => {
                                let mut sc_data = read_ld(&mut sm_data)?;
                                while !sc_data.is_empty() {
                                    let (sc_tag, sc_wt) = decode_key(&mut sc_data)
                                        .context("invalid OTLP InstrumentationScope key")?;
                                    match (sc_tag, sc_wt) {
                                        (1, WireType::LengthDelimited) => {
                                            let s = std::str::from_utf8(read_ld(&mut sc_data)?)
                                                .context("non-UTF-8 OTLP scope name")?;
                                            if !s.is_empty() {
                                                common.push(Label::new("otel_scope_name", s));
                                            }
                                        }
                                        (2, WireType::LengthDelimited) => {
                                            let s = std::str::from_utf8(read_ld(&mut sc_data)?)
                                                .context("non-UTF-8 OTLP scope version")?;
                                            if !s.is_empty() {
                                                common.push(Label::new("otel_scope_version", s));
                                            }
                                        }
                                        _ => {
                                            skip_field(sc_wt, sc_tag, &mut sc_data, ctx.clone())
                                                .context("failed skipping OTLP scope field")?;
                                        }
                                    }
                                }
                            }
                            (2, WireType::LengthDelimited) => {
                                metric_slices.push(read_ld(&mut sm_data)?);
                            }
                            _ => {
                                skip_field(sm_wt, sm_tag, &mut sm_data, ctx.clone())
                                    .context("failed skipping OTLP ScopeMetrics field")?;
                            }
                        }
                    }

                    // Intern `common` (resource + scope) labels ONCE per ScopeMetrics into `batch.flat.bytes`!
                    push_common_labels_to_flat(&common, &mut batch.flat, &mut common_spans)?;

                    for mut m_data in metric_slices {
                        let mut m_name: &str = "";
                        let mut m_desc: &str = "";
                        let mut m_unit: &str = "";
                        let mut data_tag: u32 = 0;
                        let mut data_slice: &[u8] = &[];

                        while !m_data.is_empty() {
                            let (m_tag, m_wt) =
                                decode_key(&mut m_data).context("invalid OTLP Metric key")?;
                            match (m_tag, m_wt) {
                                (1, WireType::LengthDelimited) => {
                                    m_name = std::str::from_utf8(read_ld(&mut m_data)?)
                                        .context("non-UTF-8 OTLP metric name")?;
                                }
                                (2, WireType::LengthDelimited) => {
                                    m_desc = std::str::from_utf8(read_ld(&mut m_data)?)
                                        .context("non-UTF-8 OTLP metric description")?;
                                }
                                (3, WireType::LengthDelimited) => {
                                    m_unit = std::str::from_utf8(read_ld(&mut m_data)?)
                                        .context("non-UTF-8 OTLP metric unit")?;
                                }
                                (5 | 7 | 9 | 10 | 11, WireType::LengthDelimited) => {
                                    data_tag = m_tag;
                                    data_slice = read_ld(&mut m_data)?;
                                }
                                _ => {
                                    skip_field(m_wt, m_tag, &mut m_data, ctx.clone())
                                        .context("failed skipping OTLP Metric field")?;
                                }
                            }
                        }

                        if m_name.is_empty() || data_tag == 0 {
                            continue;
                        }

                        match data_tag {
                            5 => {
                                // Gauge
                                batch.metadata.push(SeriesMetadata {
                                    metric_family: m_name.to_owned(),
                                    kind: 2,
                                    help: m_desc.to_owned(),
                                    unit: m_unit.to_owned(),
                                });
                                let m_val_span = batch
                                    .flat
                                    .push_bytes(m_name.as_bytes())
                                    .context("flat batch arena overflow")?;
                                let mut g_data = data_slice;
                                while !g_data.is_empty() {
                                    let (gt, gw) = decode_key(&mut g_data)
                                        .context("invalid OTLP Gauge key")?;
                                    match (gt, gw) {
                                        (1, WireType::LengthDelimited) => {
                                            let dp_slice = read_ld(&mut g_data)?;
                                            if let Err(e) = decode_number_dp_wire_flat(
                                                dp_slice,
                                                name_key_span,
                                                m_val_span,
                                                &common_spans,
                                                default_ts_ms,
                                                &mut batch,
                                            ) {
                                                rejected += 1;
                                                first_err.get_or_insert_with(|| e.to_string());
                                            }
                                        }
                                        _ => {
                                            skip_field(gw, gt, &mut g_data, ctx.clone())
                                                .context("failed skipping OTLP Gauge field")?;
                                        }
                                    }
                                }
                            }
                            7 => {
                                // Sum
                                let mut is_monotonic = false;
                                let mut dp_slices: SmallVec<[&[u8]; 8]> = SmallVec::new();
                                let mut s_data = data_slice;
                                while !s_data.is_empty() {
                                    let (st, sw) =
                                        decode_key(&mut s_data).context("invalid OTLP Sum key")?;
                                    match (st, sw) {
                                        (1, WireType::LengthDelimited) => {
                                            dp_slices.push(read_ld(&mut s_data)?);
                                        }
                                        (3, WireType::Varint) => {
                                            is_monotonic = decode_varint(&mut s_data)
                                                .context("invalid OTLP Sum is_monotonic")?
                                                != 0;
                                        }
                                        _ => {
                                            skip_field(sw, st, &mut s_data, ctx.clone())
                                                .context("failed skipping OTLP Sum field")?;
                                        }
                                    }
                                }
                                batch.metadata.push(SeriesMetadata {
                                    metric_family: m_name.to_owned(),
                                    kind: if is_monotonic { 1 } else { 2 },
                                    help: m_desc.to_owned(),
                                    unit: m_unit.to_owned(),
                                });
                                let m_val_span = batch
                                    .flat
                                    .push_bytes(m_name.as_bytes())
                                    .context("flat batch arena overflow")?;
                                for dp_slice in dp_slices {
                                    if let Err(e) = decode_number_dp_wire_flat(
                                        dp_slice,
                                        name_key_span,
                                        m_val_span,
                                        &common_spans,
                                        default_ts_ms,
                                        &mut batch,
                                    ) {
                                        rejected += 1;
                                        first_err.get_or_insert_with(|| e.to_string());
                                    }
                                }
                            }
                            9 => {
                                batch.metadata.push(SeriesMetadata {
                                    metric_family: m_name.to_owned(),
                                    kind: 3,
                                    help: m_desc.to_owned(),
                                    unit: m_unit.to_owned(),
                                });
                                let h = Histogram::decode(data_slice)
                                    .context("invalid OTLP Histogram")?;
                                for dp in h.data_points {
                                    if let Err(e) = convert_histogram_dp_flat(
                                        m_name,
                                        name_key_span,
                                        &common_spans,
                                        dp,
                                        default_ts_ms,
                                        &mut batch,
                                    ) {
                                        rejected += 1;
                                        first_err.get_or_insert_with(|| e.to_string());
                                    }
                                }
                            }
                            10 => {
                                batch.metadata.push(SeriesMetadata {
                                    metric_family: m_name.to_owned(),
                                    kind: 3,
                                    help: m_desc.to_owned(),
                                    unit: m_unit.to_owned(),
                                });
                                let eh = ExponentialHistogram::decode(data_slice)
                                    .context("invalid OTLP ExponentialHistogram")?;
                                for dp in eh.data_points {
                                    if let Err(e) = convert_exp_histogram_dp(
                                        m_name,
                                        &common,
                                        dp,
                                        default_ts_ms,
                                        &mut batch,
                                    ) {
                                        rejected += 1;
                                        first_err.get_or_insert_with(|| e.to_string());
                                    }
                                }
                            }
                            11 => {
                                batch.metadata.push(SeriesMetadata {
                                    metric_family: m_name.to_owned(),
                                    kind: 5,
                                    help: m_desc.to_owned(),
                                    unit: m_unit.to_owned(),
                                });
                                let sum =
                                    Summary::decode(data_slice).context("invalid OTLP Summary")?;
                                for dp in sum.data_points {
                                    if let Err(e) = convert_summary_dp_flat(
                                        m_name,
                                        name_key_span,
                                        &common_spans,
                                        dp,
                                        default_ts_ms,
                                        &mut batch,
                                    ) {
                                        rejected += 1;
                                        first_err.get_or_insert_with(|| e.to_string());
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {
                skip_field(wt, tag, &mut cursor, ctx.clone())
                    .context("failed skipping unknown OTLP ExportMetricsServiceRequest field")?;
            }
        }
    }

    Ok((batch, rejected, first_err))
}

fn decode_number_dp_wire_flat(
    mut data: &[u8],
    name_key_span: (u32, u32),
    metric_val_span: (u32, u32),
    common_spans: &[FlatLabel],
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    check_obs_cap(batch)?;
    let ctx = DecodeContext::default();
    let label_start = batch.flat.labels.len();
    batch.flat.labels.reserve(common_spans.len() + 4);
    batch.flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: metric_val_span.0,
        val_len: metric_val_span.1,
    });
    batch.flat.labels.extend_from_slice(common_spans);

    let mut time_unix_nano = 0u64;
    let mut start_time_unix_nano = 0u64;
    let mut flags = 0u32;
    let mut val_opt: Option<f64> = None;
    let mut ex_slices: SmallVec<[&[u8]; 1]> = SmallVec::new();

    while !data.is_empty() {
        let (tag, wt) = decode_key(&mut data).context("invalid OTLP NumberDataPoint key")?;
        match (tag, wt) {
            (7, WireType::LengthDelimited) => {
                let kv_slice = read_ld(&mut data)?;
                let (k, v_opt) = match decode_otlp_kv_cow(kv_slice) {
                    Ok(kv) => kv,
                    Err(e) => {
                        batch.flat.labels.truncate(label_start);
                        return Err(e);
                    }
                };
                if !k.is_empty()
                    && k != "__name__"
                    && let Some(v) = v_opt
                    && !v.is_empty()
                {
                    let san = sanitize_label_name_cow(k);
                    let Some((no, nl)) = batch.flat.push_bytes(san.as_bytes()) else {
                        batch.flat.labels.truncate(label_start);
                        bail!("flat batch arena overflow");
                    };
                    let Some((vo, vl)) = batch.flat.push_bytes(v.as_bytes()) else {
                        batch.flat.labels.truncate(label_start);
                        bail!("flat batch arena overflow");
                    };
                    batch.flat.labels.push(FlatLabel {
                        name_off: no,
                        name_len: nl,
                        val_off: vo,
                        val_len: vl,
                    });
                }
            }
            (2, WireType::SixtyFourBit) => {
                start_time_unix_nano = read_fixed64(&mut data)?;
            }
            (3, WireType::SixtyFourBit) => {
                time_unix_nano = read_fixed64(&mut data)?;
            }
            (4, WireType::SixtyFourBit) => {
                val_opt = Some(f64::from_bits(read_fixed64(&mut data)?));
            }
            (6, WireType::SixtyFourBit) => {
                val_opt = Some((read_fixed64(&mut data)? as i64) as f64);
            }
            (8, WireType::Varint) => {
                flags =
                    decode_varint(&mut data).context("invalid OTLP NumberDataPoint flags")? as u32;
            }
            (5, WireType::LengthDelimited) => {
                ex_slices.push(read_ld(&mut data)?);
            }
            _ => {
                skip_field(wt, tag, &mut data, ctx.clone())
                    .context("failed skipping OTLP NumberDataPoint field")?;
            }
        }
    }

    let value = if flags & 1 != 0 {
        STALE_NAN
    } else {
        match val_opt {
            Some(v) => v,
            None => {
                batch.flat.labels.truncate(label_start);
                bail!("OTLP number data point missing value");
            }
        }
    };
    let ts_ms = nano_to_ms(time_unix_nano, default_ts_ms);
    let start_ts_ms = if start_time_unix_nano > 0 {
        nano_to_ms(start_time_unix_nano, 0)
    } else {
        0
    };

    let sample_idx = batch.flat.samples.len();
    batch
        .flat
        .finish_sample(label_start, value, ts_ms, start_ts_ms);

    if !ex_slices.is_empty() && batch.exemplars.len() < MAX_PUSH_EXEMPLARS {
        let mut parsed_exs = Vec::with_capacity(ex_slices.len());
        for s in ex_slices {
            if let Ok(ex) = OtlpExemplar::decode(s) {
                parsed_exs.push(ex);
            }
        }
        if !parsed_exs.is_empty() {
            let sls = batch.flat.sample_labels(sample_idx);
            let mut series_labels = Vec::with_capacity(sls.len());
            for l in sls {
                series_labels.push(Label {
                    name: batch.flat.str_at(l.name_off, l.name_len).to_owned(),
                    value: batch.flat.str_at(l.val_off, l.val_len).to_owned(),
                });
            }
            collect_exemplars(&series_labels, parsed_exs, ts_ms, batch);
        }
    }
    Ok(())
}

/// Convert a protobuf [`ExportMetricsServiceRequest`] (e.g. from OTLP/gRPC) into [`AgentBatch`]
/// writing scalar data points directly into [`AgentBatch::flat`] with shared resource/scope spans.
pub fn convert_otlp_request(
    req: ExportMetricsServiceRequest,
    default_ts_ms: i64,
) -> Result<(AgentBatch, i64, Option<String>)> {
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(4096, 256, 64),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;
    let mut common_spans: SmallVec<[FlatLabel; 8]> = SmallVec::new();
    let mut rejected = 0i64;
    let mut first_err: Option<String> = None;

    for rm in req.resource_metrics {
        let mut resource_labels = Vec::new();
        if let Some(res) = rm.resource {
            extract_resource_labels(&res.attributes, &mut resource_labels)?;
        }

        for sm in rm.scope_metrics {
            let mut common = resource_labels.clone();
            if let Some(scope) = sm.scope {
                if !scope.name.is_empty() {
                    common.push(Label::new("otel_scope_name", scope.name));
                }
                if !scope.version.is_empty() {
                    common.push(Label::new("otel_scope_version", scope.version));
                }
            }
            push_common_labels_to_flat(&common, &mut batch.flat, &mut common_spans)?;

            for metric in sm.metrics {
                if metric.name.is_empty() {
                    continue;
                }
                let Some(data) = metric.data else {
                    continue;
                };
                let kind = match &data {
                    MetricData::Gauge(_) => 2,
                    MetricData::Sum(s) if s.is_monotonic => 1,
                    MetricData::Sum(_) => 2,
                    MetricData::Histogram(_) | MetricData::ExponentialHistogram(_) => 3,
                    MetricData::Summary(_) => 5,
                };
                batch.metadata.push(SeriesMetadata {
                    metric_family: metric.name.clone(),
                    kind,
                    help: metric.description,
                    unit: metric.unit,
                });

                match data {
                    MetricData::Gauge(g) => {
                        let m_span = batch
                            .flat
                            .push_bytes(metric.name.as_bytes())
                            .context("flat batch arena overflow")?;
                        for dp in g.data_points {
                            if let Err(e) = convert_number_dp_flat(
                                name_key_span,
                                m_span,
                                &common_spans,
                                dp,
                                default_ts_ms,
                                &mut batch,
                            ) {
                                rejected += 1;
                                first_err.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }
                    MetricData::Sum(s) => {
                        let m_span = batch
                            .flat
                            .push_bytes(metric.name.as_bytes())
                            .context("flat batch arena overflow")?;
                        for dp in s.data_points {
                            if let Err(e) = convert_number_dp_flat(
                                name_key_span,
                                m_span,
                                &common_spans,
                                dp,
                                default_ts_ms,
                                &mut batch,
                            ) {
                                rejected += 1;
                                first_err.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }
                    MetricData::Histogram(h) => {
                        for dp in h.data_points {
                            if let Err(e) = convert_histogram_dp_flat(
                                &metric.name,
                                name_key_span,
                                &common_spans,
                                dp,
                                default_ts_ms,
                                &mut batch,
                            ) {
                                rejected += 1;
                                first_err.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }
                    MetricData::ExponentialHistogram(eh) => {
                        for dp in eh.data_points {
                            if let Err(e) = convert_exp_histogram_dp(
                                &metric.name,
                                &common,
                                dp,
                                default_ts_ms,
                                &mut batch,
                            ) {
                                rejected += 1;
                                first_err.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }
                    MetricData::Summary(sum) => {
                        for dp in sum.data_points {
                            if let Err(e) = convert_summary_dp_flat(
                                &metric.name,
                                name_key_span,
                                &common_spans,
                                dp,
                                default_ts_ms,
                                &mut batch,
                            ) {
                                rejected += 1;
                                first_err.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }
                }
            }
        }
    }

    Ok((batch, rejected, first_err))
}

#[inline]
fn check_obs_cap(batch: &AgentBatch) -> Result<()> {
    ensure!(
        batch.sample_count() + batch.histograms.len() < MAX_PUSH_SAMPLES,
        "OTLP request exceeds maximum {MAX_PUSH_SAMPLES} observations"
    );
    Ok(())
}

#[inline]
fn nano_to_ms(ns: u64, fallback_ms: i64) -> i64 {
    if ns == 0 {
        fallback_ms
    } else {
        (ns / 1_000_000).min(i64::MAX as u64) as i64
    }
}

#[inline]
fn any_to_cow(v: &AnyValue, depth: usize) -> Result<Cow<'_, str>> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    let Some(ref val) = v.value else {
        return Ok(Cow::Borrowed(""));
    };
    Ok(match val {
        AnyVal::StringValue(s) => Cow::Borrowed(s.as_str()),
        AnyVal::BoolValue(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
        AnyVal::IntValue(n) => Cow::Owned(n.to_string()),
        AnyVal::DoubleValue(d) => Cow::Owned(d.to_string()),
        AnyVal::BytesValue(b) => Cow::Owned(base64::engine::general_purpose::STANDARD.encode(b)),
        AnyVal::ArrayValue(arr) => {
            let mut parts = Vec::with_capacity(arr.values.len());
            for item in &arr.values {
                parts.push(any_to_string(item, depth + 1)?);
            }
            Cow::Owned(serde_json::to_string(&parts).unwrap_or_default())
        }
        AnyVal::KvlistValue(kvl) => {
            let mut map = BTreeMap::new();
            for kv in &kvl.values {
                if let Some(ref av) = kv.value {
                    map.insert(kv.key.clone(), any_to_string(av, depth + 1)?);
                }
            }
            Cow::Owned(serde_json::to_string(&map).unwrap_or_default())
        }
        AnyVal::StringValueStrindex(_) => bail!("unsupported OTLP string index attribute"),
    })
}

fn any_to_string(v: &AnyValue, depth: usize) -> Result<String> {
    Ok(any_to_cow(v, depth)?.into_owned())
}

fn extract_resource_labels(attrs: &[KeyValue], out: &mut Vec<Label>) -> Result<()> {
    let mut service_name: Option<String> = None;
    let mut service_namespace: Option<String> = None;

    for kv in attrs {
        let Some(ref av) = kv.value else {
            continue;
        };
        let v = any_to_cow(av, 0)?;
        if v.is_empty() {
            continue;
        }
        match kv.key.as_str() {
            "service.name" => service_name = Some(v.into_owned()),
            "service.namespace" => service_namespace = Some(v.into_owned()),
            "service.instance.id" => out.push(Label::new("instance", v.into_owned())),
            other if !other.is_empty() && other != "__name__" => {
                let san = sanitize_label_name_cow(other);
                out.push(Label::new(format!("resource_{san}"), v.into_owned()));
            }
            _ => {}
        }
    }
    if let Some(svc) = service_name {
        let job = match service_namespace {
            Some(ns) => format!("{ns}/{svc}"),
            None => svc,
        };
        out.push(Label::new("job", job));
    }
    Ok(())
}

fn push_kv_attrs_to_flat(attrs: &[KeyValue], flat: &mut FlatBatch) -> Result<()> {
    for kv in attrs {
        if kv.key.is_empty() || kv.key == "__name__" {
            continue;
        }
        if let Some(ref av) = kv.value {
            let v = any_to_cow(av, 0)?;
            if !v.is_empty() {
                let san = sanitize_label_name_cow(&kv.key);
                let (no, nl) = flat
                    .push_bytes(san.as_bytes())
                    .context("flat batch arena overflow")?;
                let (vo, vl) = flat
                    .push_bytes(v.as_bytes())
                    .context("flat batch arena overflow")?;
                flat.labels.push(FlatLabel {
                    name_off: no,
                    name_len: nl,
                    val_off: vo,
                    val_len: vl,
                });
            }
        }
    }
    Ok(())
}

fn build_dp_labels(
    metric_name: &str,
    common: &[Label],
    attrs: &[KeyValue],
    extra: Option<(&str, String)>,
) -> Result<Vec<Label>> {
    let mut labels = Vec::with_capacity(common.len() + attrs.len() + 2);
    labels.push(Label::new("__name__", metric_name));
    labels.extend(common.iter().cloned());
    for kv in attrs {
        if kv.key.is_empty() || kv.key == "__name__" {
            continue;
        }
        if let Some(ref av) = kv.value {
            let v = any_to_cow(av, 0)?;
            if !v.is_empty() {
                let san = sanitize_label_name_cow(&kv.key);
                labels.push(Label::new(san.into_owned(), v.into_owned()));
            }
        }
    }
    if let Some((k, v)) = extra {
        labels.push(Label::new(k, v));
    }
    normalize_labels(&mut labels);
    Ok(labels)
}

fn convert_number_dp_flat(
    name_key_span: (u32, u32),
    metric_val_span: (u32, u32),
    common_spans: &[FlatLabel],
    dp: NumberDataPoint,
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    check_obs_cap(batch)?;
    let ts_ms = nano_to_ms(dp.time_unix_nano, default_ts_ms);
    let start_ts_ms = if dp.start_time_unix_nano > 0 {
        nano_to_ms(dp.start_time_unix_nano, 0)
    } else {
        0
    };
    let value = if dp.flags & 1 != 0 {
        STALE_NAN
    } else {
        match dp.value.context("OTLP number data point missing value")? {
            NumVal::AsDouble(d) => d,
            NumVal::AsInt(n) => n as f64,
        }
    };

    let label_start = batch.flat.labels.len();
    batch
        .flat
        .labels
        .reserve(common_spans.len() + dp.attributes.len() + 1);
    batch.flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: metric_val_span.0,
        val_len: metric_val_span.1,
    });
    batch.flat.labels.extend_from_slice(common_spans);
    if let Err(e) = push_kv_attrs_to_flat(&dp.attributes, &mut batch.flat) {
        batch.flat.labels.truncate(label_start);
        return Err(e);
    }

    let sample_idx = batch.flat.samples.len();
    batch
        .flat
        .finish_sample(label_start, value, ts_ms, start_ts_ms);

    if !dp.exemplars.is_empty() && batch.exemplars.len() < MAX_PUSH_EXEMPLARS {
        let sls = batch.flat.sample_labels(sample_idx);
        let mut series_labels = Vec::with_capacity(sls.len());
        for l in sls {
            series_labels.push(Label {
                name: batch.flat.str_at(l.name_off, l.name_len).to_owned(),
                value: batch.flat.str_at(l.val_off, l.val_len).to_owned(),
            });
        }
        collect_exemplars(&series_labels, dp.exemplars, ts_ms, batch);
    }
    Ok(())
}

fn convert_histogram_dp_flat(
    metric_name: &str,
    name_key_span: (u32, u32),
    common_spans: &[FlatLabel],
    dp: HistogramDataPoint,
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    let ts_ms = nano_to_ms(dp.time_unix_nano, default_ts_ms);
    let start_ts_ms = if dp.start_time_unix_nano > 0 {
        nano_to_ms(dp.start_time_unix_nano, 0)
    } else {
        0
    };
    let stale = dp.flags & 1 != 0;
    ensure!(
        dp.bucket_counts.len() <= MAX_HISTOGRAM_BUCKETS,
        "OTLP histogram exceeds max bucket count"
    );

    // Intern DP attributes ONCE into `batch.flat.bytes` so every bucket + _count + _sum reuses them!
    let attr_base_start = batch.flat.labels.len();
    batch
        .flat
        .labels
        .reserve(common_spans.len() + dp.attributes.len());
    batch.flat.labels.extend_from_slice(common_spans);
    if let Err(e) = push_kv_attrs_to_flat(&dp.attributes, &mut batch.flat) {
        batch.flat.labels.truncate(attr_base_start);
        return Err(e);
    }
    let shared_attrs: SmallVec<[FlatLabel; 12]> = batch.flat.labels[attr_base_start..].into();
    batch.flat.labels.truncate(attr_base_start);

    let bucket_name = format!("{metric_name}_bucket");
    let bname_span = batch
        .flat
        .push_bytes(bucket_name.as_bytes())
        .context("flat batch arena overflow")?;
    let le_key_span = batch
        .flat
        .push_bytes(b"le")
        .context("flat batch arena overflow")?;

    let mut cumulative = 0u64;
    for (idx, &cnt) in dp.bucket_counts.iter().enumerate() {
        check_obs_cap(batch)?;
        cumulative = cumulative.saturating_add(cnt);
        let le_cow: Cow<'static, str> = match dp.explicit_bounds.get(idx) {
            Some(&bound) => Cow::Owned(bound.to_string()),
            None => Cow::Borrowed("+Inf"),
        };
        let (lvo, lvl) = batch
            .flat
            .push_bytes(le_cow.as_bytes())
            .context("flat batch arena overflow")?;
        let ls = batch.flat.labels.len();
        batch.flat.labels.push(FlatLabel {
            name_off: name_key_span.0,
            name_len: name_key_span.1,
            val_off: bname_span.0,
            val_len: bname_span.1,
        });
        batch.flat.labels.extend_from_slice(&shared_attrs);
        batch.flat.labels.push(FlatLabel {
            name_off: le_key_span.0,
            name_len: le_key_span.1,
            val_off: lvo,
            val_len: lvl,
        });
        batch.flat.finish_sample(
            ls,
            if stale { STALE_NAN } else { cumulative as f64 },
            ts_ms,
            start_ts_ms,
        );
    }

    check_obs_cap(batch)?;
    let count_span = batch
        .flat
        .push_bytes(format!("{metric_name}_count").as_bytes())
        .context("flat batch arena overflow")?;
    let ls = batch.flat.labels.len();
    batch.flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: count_span.0,
        val_len: count_span.1,
    });
    batch.flat.labels.extend_from_slice(&shared_attrs);
    batch.flat.finish_sample(
        ls,
        if stale { STALE_NAN } else { dp.count as f64 },
        ts_ms,
        start_ts_ms,
    );

    if let Some(sum_val) = dp.sum {
        check_obs_cap(batch)?;
        let sum_span = batch
            .flat
            .push_bytes(format!("{metric_name}_sum").as_bytes())
            .context("flat batch arena overflow")?;
        let ls = batch.flat.labels.len();
        batch.flat.labels.push(FlatLabel {
            name_off: name_key_span.0,
            name_len: name_key_span.1,
            val_off: sum_span.0,
            val_len: sum_span.1,
        });
        batch.flat.labels.extend_from_slice(&shared_attrs);
        batch.flat.finish_sample(
            ls,
            if stale { STALE_NAN } else { sum_val },
            ts_ms,
            start_ts_ms,
        );
    }

    if !dp.exemplars.is_empty() && batch.exemplars.len() < MAX_PUSH_EXEMPLARS {
        let mut base_labels = Vec::with_capacity(shared_attrs.len() + 1);
        base_labels.push(Label::new("__name__", metric_name));
        for l in &shared_attrs {
            base_labels.push(Label {
                name: batch.flat.str_at(l.name_off, l.name_len).to_owned(),
                value: batch.flat.str_at(l.val_off, l.val_len).to_owned(),
            });
        }
        normalize_labels(&mut base_labels);
        collect_exemplars(&base_labels, dp.exemplars, ts_ms, batch);
    }
    Ok(())
}

fn convert_exp_histogram_dp(
    metric_name: &str,
    common: &[Label],
    dp: ExponentialHistogramDataPoint,
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    check_obs_cap(batch)?;
    ensure!(
        (-4..=30).contains(&dp.scale),
        "unsupported OTLP exponential histogram scale {}",
        dp.scale
    );
    let ts_ms = nano_to_ms(dp.time_unix_nano, default_ts_ms);
    let start_ts_ms = if dp.start_time_unix_nano > 0 {
        nano_to_ms(dp.start_time_unix_nano, 0)
    } else {
        0
    };
    let stale = dp.flags & 1 != 0;
    let (pos_spans, pos_deltas) = convert_exp_side(dp.positive, dp.scale)?;
    let (neg_spans, neg_deltas) = convert_exp_side(dp.negative, dp.scale)?;

    let labels = build_dp_labels(metric_name, common, &dp.attributes, None)?;
    collect_exemplars(&labels, dp.exemplars, ts_ms, batch);

    batch.histograms.push(SeriesHistogram {
        labels,
        histogram: zm_core::wire::Histogram {
            count: Some(zm_core::wire::Count::Int(dp.count)),
            sum: if stale {
                STALE_NAN
            } else {
                dp.sum.unwrap_or(0.0)
            },
            schema: dp.scale.min(8),
            zero_threshold: dp.zero_threshold,
            zero_count: Some(zm_core::wire::ZeroCount::Int(dp.zero_count)),
            negative_spans: neg_spans,
            negative_deltas: neg_deltas,
            negative_counts: Vec::new(),
            positive_spans: pos_spans,
            positive_deltas: pos_deltas,
            positive_counts: Vec::new(),
            reset_hint: 0,
            timestamp: ts_ms,
            custom_values: Vec::new(),
            start_timestamp: start_ts_ms,
        },
    });
    Ok(())
}

fn convert_exp_side(
    side: Option<Buckets>,
    scale: i32,
) -> Result<(Vec<zm_core::wire::Span>, Vec<i64>)> {
    let Some(side) = side else {
        return Ok((Vec::new(), Vec::new()));
    };
    ensure!(
        side.bucket_counts.len() <= MAX_HISTOGRAM_BUCKETS,
        "exponential histogram bucket count exceeds limit"
    );
    if side.bucket_counts.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    if scale <= 8 {
        let offset = side
            .offset
            .checked_add(1)
            .context("bucket offset overflow")?;
        let deltas = counts_to_deltas(&side.bucket_counts)?;
        return Ok((
            vec![zm_core::wire::Span {
                offset,
                length: side.bucket_counts.len() as u32,
            }],
            deltas,
        ));
    }

    let shift = scale - 8;
    let mut merged: BTreeMap<i32, i64> = BTreeMap::new();
    for (i, &c) in side.bucket_counts.iter().enumerate() {
        if c == 0 {
            continue;
        }
        let idx = side
            .offset
            .checked_add(i as i32)
            .context("bucket index overflow")?;
        let entry = merged.entry((idx >> shift) + 1).or_default();
        *entry = entry
            .checked_add(i64::try_from(c).context("bucket count overflow")?)
            .context("merged bucket count overflow")?;
    }
    pack_sparse_buckets(merged)
}

fn counts_to_deltas(counts: &[u64]) -> Result<Vec<i64>> {
    let mut deltas = Vec::with_capacity(counts.len());
    let mut prev = 0i64;
    for &c in counts {
        let cur = i64::try_from(c).context("bucket count exceeds i64::MAX")?;
        deltas.push(cur.checked_sub(prev).context("bucket delta overflow")?);
        prev = cur;
    }
    Ok(deltas)
}

fn pack_sparse_buckets(
    buckets: BTreeMap<i32, i64>,
) -> Result<(Vec<zm_core::wire::Span>, Vec<i64>)> {
    if buckets.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut spans = Vec::new();
    let mut deltas = Vec::new();
    let mut prev_val = 0i64;
    let mut prev_idx: Option<i32> = None;

    for (idx, val) in buckets {
        match prev_idx {
            None => {
                spans.push(zm_core::wire::Span {
                    offset: idx,
                    length: 1,
                });
            }
            Some(last) if idx == last + 1 => {
                if let Some(sp) = spans.last_mut() {
                    sp.length += 1;
                }
            }
            Some(last) => {
                spans.push(zm_core::wire::Span {
                    offset: idx - last - 1,
                    length: 1,
                });
            }
        }
        deltas.push(val.checked_sub(prev_val).context("delta overflow")?);
        prev_val = val;
        prev_idx = Some(idx);
    }
    Ok((spans, deltas))
}

fn convert_summary_dp_flat(
    metric_name: &str,
    name_key_span: (u32, u32),
    common_spans: &[FlatLabel],
    dp: SummaryDataPoint,
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    let ts_ms = nano_to_ms(dp.time_unix_nano, default_ts_ms);
    let start_ts_ms = if dp.start_time_unix_nano > 0 {
        nano_to_ms(dp.start_time_unix_nano, 0)
    } else {
        0
    };
    let stale = dp.flags & 1 != 0;

    let attr_base_start = batch.flat.labels.len();
    batch
        .flat
        .labels
        .reserve(common_spans.len() + dp.attributes.len());
    batch.flat.labels.extend_from_slice(common_spans);
    if let Err(e) = push_kv_attrs_to_flat(&dp.attributes, &mut batch.flat) {
        batch.flat.labels.truncate(attr_base_start);
        return Err(e);
    }
    let shared_attrs: SmallVec<[FlatLabel; 12]> = batch.flat.labels[attr_base_start..].into();
    batch.flat.labels.truncate(attr_base_start);

    let m_span = batch
        .flat
        .push_bytes(metric_name.as_bytes())
        .context("flat batch arena overflow")?;
    let q_key_span = batch
        .flat
        .push_bytes(b"quantile")
        .context("flat batch arena overflow")?;

    for qv in dp.quantile_values {
        check_obs_cap(batch)?;
        let qv_str = qv.quantile.to_string();
        let (qvo, qvl) = batch
            .flat
            .push_bytes(qv_str.as_bytes())
            .context("flat batch arena overflow")?;
        let ls = batch.flat.labels.len();
        batch.flat.labels.push(FlatLabel {
            name_off: name_key_span.0,
            name_len: name_key_span.1,
            val_off: m_span.0,
            val_len: m_span.1,
        });
        batch.flat.labels.extend_from_slice(&shared_attrs);
        batch.flat.labels.push(FlatLabel {
            name_off: q_key_span.0,
            name_len: q_key_span.1,
            val_off: qvo,
            val_len: qvl,
        });
        batch.flat.finish_sample(
            ls,
            if stale { STALE_NAN } else { qv.value },
            ts_ms,
            start_ts_ms,
        );
    }

    check_obs_cap(batch)?;
    let count_span = batch
        .flat
        .push_bytes(format!("{metric_name}_count").as_bytes())
        .context("flat batch arena overflow")?;
    let ls = batch.flat.labels.len();
    batch.flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: count_span.0,
        val_len: count_span.1,
    });
    batch.flat.labels.extend_from_slice(&shared_attrs);
    batch.flat.finish_sample(
        ls,
        if stale { STALE_NAN } else { dp.count as f64 },
        ts_ms,
        start_ts_ms,
    );

    check_obs_cap(batch)?;
    let sum_span = batch
        .flat
        .push_bytes(format!("{metric_name}_sum").as_bytes())
        .context("flat batch arena overflow")?;
    let ls = batch.flat.labels.len();
    batch.flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: sum_span.0,
        val_len: sum_span.1,
    });
    batch.flat.labels.extend_from_slice(&shared_attrs);
    batch.flat.finish_sample(
        ls,
        if stale { STALE_NAN } else { dp.sum },
        ts_ms,
        start_ts_ms,
    );
    Ok(())
}

fn collect_exemplars(
    series_labels: &[Label],
    raw: Vec<OtlpExemplar>,
    fallback_ts_ms: i64,
    batch: &mut AgentBatch,
) {
    for ex in raw {
        if batch.exemplars.len() >= MAX_PUSH_EXEMPLARS {
            break;
        }
        let Some(val) = ex.value.map(|v| match v {
            ExVal::AsDouble(d) => d,
            ExVal::AsInt(n) => n as f64,
        }) else {
            continue;
        };
        if ex.trace_id.len() > MAX_ID_BYTES || ex.span_id.len() > MAX_ID_BYTES {
            continue;
        }
        let mut ex_labels = Vec::new();
        for kv in ex.filtered_attributes.iter().take(MAX_EXEMPLAR_LABELS) {
            if kv.key.is_empty() || kv.key == "__name__" {
                continue;
            }
            if let Some(ref av) = kv.value
                && let Ok(v) = any_to_cow(av, 0)
                && !v.is_empty()
            {
                let san = sanitize_label_name_cow(&kv.key);
                ex_labels.push(Label::new(san.into_owned(), v.into_owned()));
            }
        }
        if !ex.trace_id.is_empty() && ex.trace_id.iter().any(|&b| b != 0) {
            ex_labels.push(Label::new("trace_id", hex_encode(&ex.trace_id)));
        }
        if !ex.span_id.is_empty() && ex.span_id.iter().any(|&b| b != 0) {
            ex_labels.push(Label::new("span_id", hex_encode(&ex.span_id)));
        }
        normalize_labels(&mut ex_labels);
        if ex_labels.is_empty() || ex_labels.len() > MAX_EXEMPLAR_LABELS {
            continue;
        }
        let ts_ms = nano_to_ms(ex.time_unix_nano, fallback_ts_ms);
        batch.exemplars.push(SeriesExemplar {
            series_labels: series_labels.to_vec(),
            exemplar_labels: ex_labels,
            value: val,
            ts_ms,
        });
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Decode OTLP/HTTP canonical JSON (`ExportMetricsServiceRequest` JSON encoding) into [`AgentBatch`].
pub fn decode_otlp_json(
    raw: &[u8],
    default_ts_ms: i64,
) -> Result<(AgentBatch, i64, Option<String>)> {
    let root: serde_json::Value =
        serde_json::from_slice(raw).context("invalid OTLP JSON document")?;
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(4096, 256, 64),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;
    let mut common_spans: SmallVec<[FlatLabel; 8]> = SmallVec::new();
    let mut rejected = 0i64;
    let mut first_err: Option<String> = None;

    let Some(rms) = root
        .get("resourceMetrics")
        .or_else(|| root.get("resource_metrics"))
        .and_then(|v| v.as_array())
    else {
        return Ok((batch, 0, None));
    };

    for rm in rms {
        let mut res_labels = Vec::new();
        if let Some(attrs) = rm
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|a| a.as_array())
        {
            let kvs = json_attrs_to_kvs(attrs);
            extract_resource_labels(&kvs, &mut res_labels)?;
        }

        let Some(sms) = rm
            .get("scopeMetrics")
            .or_else(|| rm.get("scope_metrics"))
            .and_then(|v| v.as_array())
        else {
            continue;
        };

        for sm in sms {
            let mut common = res_labels.clone();
            if let Some(scope) = sm.get("scope") {
                if let Some(sn) = scope.get("name").and_then(|v| v.as_str())
                    && !sn.is_empty()
                {
                    common.push(Label::new("otel_scope_name", sn));
                }
                if let Some(sv) = scope.get("version").and_then(|v| v.as_str())
                    && !sv.is_empty()
                {
                    common.push(Label::new("otel_scope_version", sv));
                }
            }
            push_common_labels_to_flat(&common, &mut batch.flat, &mut common_spans)?;

            let Some(metrics) = sm.get("metrics").and_then(|v| v.as_array()) else {
                continue;
            };
            for m in metrics {
                let name = m.get("name").and_then(|v| v.as_str()).unwrap_or("");
                if name.is_empty() {
                    continue;
                }
                let help = m
                    .get("description")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_owned();
                let unit = m
                    .get("unit")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_owned();

                if let Some(g) = m.get("gauge") {
                    batch.metadata.push(SeriesMetadata {
                        metric_family: name.to_owned(),
                        kind: 2,
                        help,
                        unit,
                    });
                    let m_span = batch
                        .flat
                        .push_bytes(name.as_bytes())
                        .context("flat batch arena overflow")?;
                    for dp in json_dp_array(g) {
                        if let Err(e) = ingest_json_number_dp(
                            name_key_span,
                            m_span,
                            &common_spans,
                            dp,
                            default_ts_ms,
                            &mut batch,
                        ) {
                            rejected += 1;
                            first_err.get_or_insert_with(|| e.to_string());
                        }
                    }
                } else if let Some(s) = m.get("sum") {
                    let mono = s
                        .get("isMonotonic")
                        .or_else(|| s.get("is_monotonic"))
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    batch.metadata.push(SeriesMetadata {
                        metric_family: name.to_owned(),
                        kind: if mono { 1 } else { 2 },
                        help,
                        unit,
                    });
                    let m_span = batch
                        .flat
                        .push_bytes(name.as_bytes())
                        .context("flat batch arena overflow")?;
                    for dp in json_dp_array(s) {
                        if let Err(e) = ingest_json_number_dp(
                            name_key_span,
                            m_span,
                            &common_spans,
                            dp,
                            default_ts_ms,
                            &mut batch,
                        ) {
                            rejected += 1;
                            first_err.get_or_insert_with(|| e.to_string());
                        }
                    }
                } else if let Some(h) = m.get("histogram") {
                    batch.metadata.push(SeriesMetadata {
                        metric_family: name.to_owned(),
                        kind: 3,
                        help,
                        unit,
                    });
                    for dp in json_dp_array(h) {
                        let parsed = parse_json_histogram_dp(dp);
                        if let Err(e) = convert_histogram_dp_flat(
                            name,
                            name_key_span,
                            &common_spans,
                            parsed,
                            default_ts_ms,
                            &mut batch,
                        ) {
                            rejected += 1;
                            first_err.get_or_insert_with(|| e.to_string());
                        }
                    }
                } else if let Some(eh) = m
                    .get("exponentialHistogram")
                    .or_else(|| m.get("exponential_histogram"))
                {
                    batch.metadata.push(SeriesMetadata {
                        metric_family: name.to_owned(),
                        kind: 3,
                        help,
                        unit,
                    });
                    for dp in json_dp_array(eh) {
                        let parsed = parse_json_exp_histogram_dp(dp);
                        if let Err(e) = convert_exp_histogram_dp(
                            name,
                            &common,
                            parsed,
                            default_ts_ms,
                            &mut batch,
                        ) {
                            rejected += 1;
                            first_err.get_or_insert_with(|| e.to_string());
                        }
                    }
                } else if let Some(sum) = m.get("summary") {
                    batch.metadata.push(SeriesMetadata {
                        metric_family: name.to_owned(),
                        kind: 5,
                        help,
                        unit,
                    });
                    for dp in json_dp_array(sum) {
                        let parsed = parse_json_summary_dp(dp);
                        if let Err(e) = convert_summary_dp_flat(
                            name,
                            name_key_span,
                            &common_spans,
                            parsed,
                            default_ts_ms,
                            &mut batch,
                        ) {
                            rejected += 1;
                            first_err.get_or_insert_with(|| e.to_string());
                        }
                    }
                }
            }
        }
    }

    Ok((batch, rejected, first_err))
}

fn json_dp_array(parent: &serde_json::Value) -> &[serde_json::Value] {
    parent
        .get("dataPoints")
        .or_else(|| parent.get("data_points"))
        .and_then(|v| v.as_array())
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn json_u64(v: Option<&serde_json::Value>) -> u64 {
    match v {
        Some(serde_json::Value::Number(n)) => n.as_u64().unwrap_or(0),
        Some(serde_json::Value::String(s)) => s.parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

fn json_i64(v: Option<&serde_json::Value>) -> Option<i64> {
    match v {
        Some(serde_json::Value::Number(n)) => n.as_i64(),
        Some(serde_json::Value::String(s)) => s.parse::<i64>().ok(),
        _ => None,
    }
}

fn json_f64(v: Option<&serde_json::Value>) -> Option<f64> {
    match v {
        Some(serde_json::Value::Number(n)) => n.as_f64(),
        Some(serde_json::Value::String(s)) => s.parse::<f64>().ok(),
        _ => None,
    }
}

fn json_attrs_to_kvs(arr: &[serde_json::Value]) -> Vec<KeyValue> {
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let key = item
            .get("key")
            .and_then(|k| k.as_str())
            .unwrap_or("")
            .to_owned();
        let val = item.get("value").and_then(json_to_any_value);
        out.push(KeyValue {
            key,
            value: val,
            ..Default::default()
        });
    }
    out
}

fn json_to_any_value(v: &serde_json::Value) -> Option<AnyValue> {
    if let Some(s) = v.get("stringValue").and_then(|x| x.as_str()) {
        return Some(AnyValue {
            value: Some(AnyVal::StringValue(s.to_owned())),
        });
    }
    if let Some(n) = json_i64(v.get("intValue")) {
        return Some(AnyValue {
            value: Some(AnyVal::IntValue(n)),
        });
    }
    if let Some(d) = json_f64(v.get("doubleValue")) {
        return Some(AnyValue {
            value: Some(AnyVal::DoubleValue(d)),
        });
    }
    if let Some(b) = v.get("boolValue").and_then(|x| x.as_bool()) {
        return Some(AnyValue {
            value: Some(AnyVal::BoolValue(b)),
        });
    }
    None
}

fn json_hex_or_b64_bytes(v: Option<&serde_json::Value>) -> Vec<u8> {
    let Some(s) = v.and_then(|x| x.as_str()).filter(|s| !s.is_empty()) else {
        return Vec::new();
    };
    if s.len() % 2 == 0 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut out = Vec::with_capacity(s.len() / 2);
        for pair in s.as_bytes().as_chunks::<2>().0 {
            if let Ok(hex_str) = std::str::from_utf8(pair)
                && let Ok(byte) = u8::from_str_radix(hex_str, 16)
            {
                out.push(byte);
            }
        }
        return out;
    }
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .unwrap_or_default()
}

fn parse_json_exemplars(dp: &serde_json::Value) -> Vec<OtlpExemplar> {
    let Some(arr) = dp.get("exemplars").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .map(|ex| {
            let value =
                if let Some(d) = json_f64(ex.get("asDouble").or_else(|| ex.get("as_double"))) {
                    Some(ExVal::AsDouble(d))
                } else {
                    json_i64(ex.get("asInt").or_else(|| ex.get("as_int"))).map(ExVal::AsInt)
                };
            let filtered = ex
                .get("filteredAttributes")
                .or_else(|| ex.get("filtered_attributes"))
                .and_then(|v| v.as_array())
                .map(|a| json_attrs_to_kvs(a))
                .unwrap_or_default();
            OtlpExemplar {
                filtered_attributes: filtered,
                time_unix_nano: json_u64(
                    ex.get("timeUnixNano").or_else(|| ex.get("time_unix_nano")),
                ),
                span_id: json_hex_or_b64_bytes(ex.get("spanId").or_else(|| ex.get("span_id"))),
                trace_id: json_hex_or_b64_bytes(ex.get("traceId").or_else(|| ex.get("trace_id"))),
                value,
            }
        })
        .collect()
}

fn ingest_json_number_dp(
    name_key_span: (u32, u32),
    metric_val_span: (u32, u32),
    common_spans: &[FlatLabel],
    dp: &serde_json::Value,
    default_ts_ms: i64,
    batch: &mut AgentBatch,
) -> Result<()> {
    let attrs = dp
        .get("attributes")
        .and_then(|v| v.as_array())
        .map(|a| json_attrs_to_kvs(a))
        .unwrap_or_default();
    let value = if let Some(d) = json_f64(dp.get("asDouble").or_else(|| dp.get("as_double"))) {
        Some(NumVal::AsDouble(d))
    } else {
        json_i64(dp.get("asInt").or_else(|| dp.get("as_int"))).map(NumVal::AsInt)
    };
    let proto_dp = NumberDataPoint {
        attributes: attrs,
        start_time_unix_nano: json_u64(
            dp.get("startTimeUnixNano")
                .or_else(|| dp.get("start_time_unix_nano")),
        ),
        time_unix_nano: json_u64(dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano"))),
        exemplars: parse_json_exemplars(dp),
        flags: json_u64(dp.get("flags")) as u32,
        value,
    };
    convert_number_dp_flat(
        name_key_span,
        metric_val_span,
        common_spans,
        proto_dp,
        default_ts_ms,
        batch,
    )
}

fn parse_json_histogram_dp(dp: &serde_json::Value) -> HistogramDataPoint {
    let attrs = dp
        .get("attributes")
        .and_then(|v| v.as_array())
        .map(|a| json_attrs_to_kvs(a))
        .unwrap_or_default();
    let bucket_counts = dp
        .get("bucketCounts")
        .or_else(|| dp.get("bucket_counts"))
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().map(|x| json_u64(Some(x))).collect())
        .unwrap_or_default();
    let explicit_bounds = dp
        .get("explicitBounds")
        .or_else(|| dp.get("explicit_bounds"))
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|x| json_f64(Some(x))).collect())
        .unwrap_or_default();
    HistogramDataPoint {
        attributes: attrs,
        start_time_unix_nano: json_u64(
            dp.get("startTimeUnixNano")
                .or_else(|| dp.get("start_time_unix_nano")),
        ),
        time_unix_nano: json_u64(dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano"))),
        count: json_u64(dp.get("count")),
        sum: json_f64(dp.get("sum")),
        bucket_counts,
        explicit_bounds,
        exemplars: parse_json_exemplars(dp),
        flags: json_u64(dp.get("flags")) as u32,
        min: json_f64(dp.get("min")),
        max: json_f64(dp.get("max")),
    }
}

fn parse_json_exp_buckets(v: Option<&serde_json::Value>) -> Option<Buckets> {
    let obj = v?;
    let offset = json_i64(obj.get("offset")).unwrap_or(0) as i32;
    let bucket_counts = obj
        .get("bucketCounts")
        .or_else(|| obj.get("bucket_counts"))
        .and_then(|a| a.as_array())
        .map(|arr| arr.iter().map(|x| json_u64(Some(x))).collect())
        .unwrap_or_default();
    Some(Buckets {
        offset,
        bucket_counts,
    })
}

fn parse_json_exp_histogram_dp(dp: &serde_json::Value) -> ExponentialHistogramDataPoint {
    let attrs = dp
        .get("attributes")
        .and_then(|v| v.as_array())
        .map(|a| json_attrs_to_kvs(a))
        .unwrap_or_default();
    ExponentialHistogramDataPoint {
        attributes: attrs,
        start_time_unix_nano: json_u64(
            dp.get("startTimeUnixNano")
                .or_else(|| dp.get("start_time_unix_nano")),
        ),
        time_unix_nano: json_u64(dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano"))),
        count: json_u64(dp.get("count")),
        sum: json_f64(dp.get("sum")),
        scale: json_i64(dp.get("scale")).unwrap_or(0) as i32,
        zero_count: json_u64(dp.get("zeroCount").or_else(|| dp.get("zero_count"))),
        positive: parse_json_exp_buckets(dp.get("positive")),
        negative: parse_json_exp_buckets(dp.get("negative")),
        flags: json_u64(dp.get("flags")) as u32,
        exemplars: parse_json_exemplars(dp),
        min: json_f64(dp.get("min")),
        max: json_f64(dp.get("max")),
        zero_threshold: json_f64(dp.get("zeroThreshold").or_else(|| dp.get("zero_threshold")))
            .unwrap_or(0.0),
    }
}

fn parse_json_summary_dp(dp: &serde_json::Value) -> SummaryDataPoint {
    let attrs = dp
        .get("attributes")
        .and_then(|v| v.as_array())
        .map(|a| json_attrs_to_kvs(a))
        .unwrap_or_default();
    let quantile_values = dp
        .get("quantileValues")
        .or_else(|| dp.get("quantile_values"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .map(|q| {
                    opentelemetry_proto::tonic::metrics::v1::summary_data_point::ValueAtQuantile {
                        quantile: json_f64(q.get("quantile")).unwrap_or(0.0),
                        value: json_f64(q.get("value")).unwrap_or(0.0),
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    SummaryDataPoint {
        attributes: attrs,
        start_time_unix_nano: json_u64(
            dp.get("startTimeUnixNano")
                .or_else(|| dp.get("start_time_unix_nano")),
        ),
        time_unix_nano: json_u64(dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano"))),
        count: json_u64(dp.get("count")),
        sum: json_f64(dp.get("sum")).unwrap_or(0.0),
        quantile_values,
        flags: json_u64(dp.get("flags")) as u32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, ResourceMetrics, ScopeMetrics, Sum,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;

    fn sample_otlp_request() -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![
                        KeyValue {
                            key: "service.name".into(),
                            value: Some(AnyValue {
                                value: Some(AnyVal::StringValue("checkout".into())),
                            }),
                            ..Default::default()
                        },
                        KeyValue {
                            key: "service.instance.id".into(),
                            value: Some(AnyValue {
                                value: Some(AnyVal::StringValue("pod-1".into())),
                            }),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        Metric {
                            name: "cpu_ratio".into(),
                            data: Some(MetricData::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    value: Some(NumVal::AsDouble(0.75)),
                                    exemplars: vec![OtlpExemplar {
                                        time_unix_nano: 1_700_000_000_000_000_000,
                                        trace_id: vec![0xaa, 0xbb, 0xcc, 0xdd],
                                        span_id: vec![0x11, 0x22],
                                        value: Some(ExVal::AsDouble(0.75)),
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "req_count".into(),
                            data: Some(MetricData::Sum(Sum {
                                is_monotonic: true,
                                aggregation_temporality: 2,
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    value: Some(NumVal::AsInt(42)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "http_dur".into(),
                            data: Some(MetricData::Histogram(Histogram {
                                aggregation_temporality: 2,
                                data_points: vec![HistogramDataPoint {
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    count: 3,
                                    sum: Some(1.5),
                                    bucket_counts: vec![1, 2],
                                    explicit_bounds: vec![0.5],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "exp_dur".into(),
                            data: Some(MetricData::ExponentialHistogram(ExponentialHistogram {
                                aggregation_temporality: 2,
                                data_points: vec![ExponentialHistogramDataPoint {
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    count: 5,
                                    sum: Some(2.5),
                                    scale: 2,
                                    zero_count: 1,
                                    positive: Some(Buckets {
                                        offset: 0,
                                        bucket_counts: vec![2, 2],
                                    }),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "rpc_sum".into(),
                            data: Some(MetricData::Summary(Summary {
                                data_points: vec![SummaryDataPoint {
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    count: 4,
                                    sum: 10.0,
                                    quantile_values: vec![
                                        opentelemetry_proto::tonic::metrics::v1::summary_data_point::ValueAtQuantile {
                                            quantile: 0.99,
                                            value: 3.2,
                                        },
                                    ],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn converts_all_five_otlp_metric_types_exemplars_and_resource_attributes() {
        let req = sample_otlp_request();
        let wire = req.encode_to_vec();
        let (batch, rejected, _) = convert_otlp_request(req, 1000).unwrap();
        let (stream_batch, stream_rej, _) = decode_otlp_proto(&wire, 1000).unwrap();
        assert_eq!(rejected, 0);
        assert_eq!(stream_rej, 0);
        assert_eq!(
            stream_batch, batch,
            "streaming OTLP decoder diverged from prost converter"
        );
        assert_eq!(batch.histograms.len(), 1);
        assert_eq!(batch.exemplars.len(), 1);

        let samples = batch.all_samples_cloned();
        let gauge = samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("cpu_ratio"))
            .unwrap();
        assert_eq!(get_label(&gauge.labels, "job"), Some("checkout"));
        assert_eq!(get_label(&gauge.labels, "instance"), Some("pod-1"));
        assert_eq!(gauge.value, 0.75);

        assert_eq!(
            get_label(&batch.exemplars[0].exemplar_labels, "trace_id"),
            Some("aabbccdd")
        );
        assert_eq!(
            get_label(&batch.exemplars[0].exemplar_labels, "span_id"),
            Some("1122")
        );
        assert_eq!(batch.histograms[0].histogram.schema, 2);
        assert_eq!(batch.histograms[0].histogram.positive_deltas, vec![2, 0]);
    }

    #[test]
    fn decodes_otlp_http_json_with_exemplars() {
        let json = br#"{
          "resourceMetrics": [{
            "resource": {
              "attributes": [
                {"key": "service.name", "value": {"stringValue": "billing"}},
                {"key": "service.instance.id", "value": {"stringValue": "b-0"}}
              ]
            },
            "scopeMetrics": [{
              "metrics": [{
                "name": "invoices_total",
                "sum": {
                  "isMonotonic": true,
                  "dataPoints": [{
                    "timeUnixNano": "1700000000000000000",
                    "asInt": "17",
                    "exemplars": [{
                      "timeUnixNano": "1700000000000000000",
                      "asDouble": 1.0,
                      "traceId": "01020304",
                      "spanId": "0a0b"
                    }]
                  }]
                }
              }]
            }]
          }]
        }"#;
        let (batch, rejected, _) = decode_otlp_json(json, 1000).unwrap();
        assert_eq!(rejected, 0);
        let samples = batch.all_samples_cloned();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 17.0);
        assert_eq!(get_label(&samples[0].labels, "job"), Some("billing"));
        assert_eq!(batch.exemplars.len(), 1);
        assert_eq!(
            get_label(&batch.exemplars[0].exemplar_labels, "trace_id"),
            Some("01020304")
        );
    }

    #[tokio::test]
    async fn live_otlp_grpc_client_exports_to_collector() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::AgentConfig {
            spool_dir: dir.path().join("spool"),
            ..Default::default()
        };
        let stats = std::sync::Arc::new(crate::stats::AgentStats::new());
        let pipe = std::sync::Arc::new(
            crate::AgentPipeline::from_config(&cfg, std::sync::Arc::clone(&stats)).unwrap(),
        );
        let sink = PushIngestHandle::new(
            std::sync::Arc::new(parking_lot::RwLock::new(std::sync::Arc::clone(&pipe))),
            std::sync::Arc::clone(&stats),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        let svc = OtlpGrpcCollector::new(sink).into_service();
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let mut client = MetricsServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        let resp = client.export(sample_otlp_request()).await.unwrap();
        assert!(resp.into_inner().partial_success.is_none());
        assert_eq!(
            stats
                .push_requests_total
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert!(
            stats
                .push_samples_total
                .load(std::sync::atomic::Ordering::Relaxed)
                >= 8
        );

        srv.abort();
        pipe.shutdown().await;
    }
}

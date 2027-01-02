//! OpenTelemetry OTLP/HTTP (`POST /v1/metrics`, protobuf + JSON, gzip/zstd) and
//! OTLP/gRPC (`MetricsService::export`) push ingestion.
//!
//! Decodes Gauge, Sum, Histogram, ExponentialHistogram, and Summary metrics, Exemplars
//! (`trace_id`/`span_id` hex-encoded), and Resource attributes (`service.name` -> `job`,
//! `service.instance.id` -> `instance`) with strict DoS bounds and zero panics.

use crate::http_util::{decompress_bounded, now_ms, sanitize_label_name};
use crate::ingest::{MAX_PUSH_BODY_BYTES, MAX_PUSH_EXEMPLARS, MAX_PUSH_SAMPLES, PushIngestHandle};
use crate::model::{
    AgentBatch, Label, STALE_NAN, SeriesExemplar, SeriesHistogram, SeriesMetadata, SeriesSample,
    normalize_labels,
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
    Exemplar as OtlpExemplar, ExponentialHistogramDataPoint, HistogramDataPoint, NumberDataPoint,
    SummaryDataPoint, exemplar::Value as ExVal, exponential_histogram_data_point::Buckets,
    metric::Data as MetricData, number_data_point::Value as NumVal,
};
use prost::Message as _;
use std::collections::BTreeMap;
use tonic::codec::CompressionEncoding;

const MAX_ATTR_DEPTH: usize = 32;
const MAX_EXEMPLAR_LABELS: usize = 32;
const MAX_ID_BYTES: usize = 64;
const MAX_HISTOGRAM_BUCKETS: usize = 65_536;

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

/// Axum HTTP handler for `POST /v1/metrics` (supports both `application/x-protobuf` and `application/json`).
pub async fn handle_otlp_http(sink: PushIngestHandle, headers: HeaderMap, body: Bytes) -> Response {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/x-protobuf")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok());

    let raw = match decompress_bounded(&body, ce, MAX_PUSH_BODY_BYTES) {
        Ok(b) => b,
        Err(err) => {
            sink.record_error();
            return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
        }
    };

    if ct == "application/json" {
        match decode_otlp_json(&raw, now_ms()) {
            Ok((batch, rejected, first_err)) => {
                sink.submit(batch);
                let body_json = if rejected > 0 {
                    serde_json::json!({
                        "partialSuccess": {
                            "rejectedDataPoints": rejected.to_string(),
                            "errorMessage": first_err.unwrap_or_default()
                        }
                    })
                } else {
                    serde_json::json!({})
                };
                let mut resp = (StatusCode::OK, body_json.to_string()).into_response();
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
    } else if ct.is_empty() || ct == "application/x-protobuf" {
        match ExportMetricsServiceRequest::decode(raw.as_slice())
            .context("invalid OTLP protobuf")
            .and_then(|req| convert_otlp_request(req, now_ms()))
        {
            Ok((batch, rejected, first_err)) => {
                sink.submit(batch);
                let out = ExportMetricsServiceResponse {
                    partial_success: (rejected > 0).then(|| ExportMetricsPartialSuccess {
                        rejected_data_points: rejected,
                        error_message: first_err.unwrap_or_default(),
                    }),
                };
                let mut resp = (StatusCode::OK, out.encode_to_vec()).into_response();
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
    } else {
        sink.record_error();
        (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected application/x-protobuf or application/json",
        )
            .into_response()
    }
}

/// Convert a protobuf [`ExportMetricsServiceRequest`] into an [`AgentBatch`].
pub fn convert_otlp_request(
    req: ExportMetricsServiceRequest,
    default_ts_ms: i64,
) -> Result<(AgentBatch, i64, Option<String>)> {
    let mut batch = AgentBatch::new();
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
                        for dp in g.data_points {
                            if let Err(e) = convert_number_dp(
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
                    MetricData::Sum(s) => {
                        for dp in s.data_points {
                            if let Err(e) = convert_number_dp(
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
                    MetricData::Histogram(h) => {
                        for dp in h.data_points {
                            if let Err(e) = convert_histogram_dp(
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
                            if let Err(e) = convert_summary_dp(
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
                }
            }
        }
    }

    Ok((batch, rejected, first_err))
}

fn check_obs_cap(batch: &AgentBatch) -> Result<()> {
    ensure!(
        batch.samples.len() + batch.histograms.len() < MAX_PUSH_SAMPLES,
        "OTLP request exceeds maximum {MAX_PUSH_SAMPLES} observations"
    );
    Ok(())
}

fn nano_to_ms(ns: u64, fallback_ms: i64) -> i64 {
    if ns == 0 {
        fallback_ms
    } else {
        (ns / 1_000_000).min(i64::MAX as u64) as i64
    }
}

fn any_to_string(v: &AnyValue, depth: usize) -> Result<String> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    let Some(ref val) = v.value else {
        return Ok(String::new());
    };
    Ok(match val {
        AnyVal::StringValue(s) => s.clone(),
        AnyVal::BoolValue(b) => if *b { "true" } else { "false" }.to_owned(),
        AnyVal::IntValue(n) => n.to_string(),
        AnyVal::DoubleValue(d) => d.to_string(),
        AnyVal::BytesValue(b) => base64::engine::general_purpose::STANDARD.encode(b),
        AnyVal::ArrayValue(arr) => {
            let mut parts = Vec::with_capacity(arr.values.len());
            for item in &arr.values {
                parts.push(any_to_string(item, depth + 1)?);
            }
            serde_json::to_string(&parts).unwrap_or_default()
        }
        AnyVal::KvlistValue(kvl) => {
            let mut map = BTreeMap::new();
            for kv in &kvl.values {
                if let Some(ref av) = kv.value {
                    map.insert(kv.key.clone(), any_to_string(av, depth + 1)?);
                }
            }
            serde_json::to_string(&map).unwrap_or_default()
        }
        AnyVal::StringValueStrindex(_) => bail!("unsupported OTLP string index attribute"),
    })
}

fn extract_resource_labels(attrs: &[KeyValue], out: &mut Vec<Label>) -> Result<()> {
    let mut service_name: Option<String> = None;
    let mut service_namespace: Option<String> = None;

    for kv in attrs {
        let Some(ref av) = kv.value else {
            continue;
        };
        let v = any_to_string(av, 0)?;
        if v.is_empty() {
            continue;
        }
        match kv.key.as_str() {
            "service.name" => service_name = Some(v),
            "service.namespace" => service_namespace = Some(v),
            "service.instance.id" => out.push(Label::new("instance", v)),
            other if !other.is_empty() && other != "__name__" => {
                out.push(Label::new(
                    format!("resource_{}", sanitize_label_name(other)),
                    v,
                ));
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
            let v = any_to_string(av, 0)?;
            if !v.is_empty() {
                labels.push(Label::new(sanitize_label_name(&kv.key), v));
            }
        }
    }
    if let Some((k, v)) = extra {
        labels.push(Label::new(k, v));
    }
    normalize_labels(&mut labels);
    Ok(labels)
}

fn convert_number_dp(
    metric_name: &str,
    common: &[Label],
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
    let labels = build_dp_labels(metric_name, common, &dp.attributes, None)?;
    collect_exemplars(&labels, dp.exemplars, ts_ms, batch);
    batch.samples.push(SeriesSample {
        labels,
        value,
        ts_ms,
        start_ts_ms,
    });
    Ok(())
}

fn convert_histogram_dp(
    metric_name: &str,
    common: &[Label],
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

    // Emit standard cumulative Prometheus classic histogram buckets + _count + _sum.
    let mut cumulative = 0u64;
    let bucket_name = format!("{metric_name}_bucket");
    for (idx, &cnt) in dp.bucket_counts.iter().enumerate() {
        check_obs_cap(batch)?;
        cumulative = cumulative.saturating_add(cnt);
        let le = match dp.explicit_bounds.get(idx) {
            Some(&bound) => bound.to_string(),
            None => "+Inf".to_owned(),
        };
        let labels = build_dp_labels(&bucket_name, common, &dp.attributes, Some(("le", le)))?;
        batch.samples.push(SeriesSample {
            labels,
            value: if stale { STALE_NAN } else { cumulative as f64 },
            ts_ms,
            start_ts_ms,
        });
    }

    check_obs_cap(batch)?;
    let count_labels = build_dp_labels(
        &format!("{metric_name}_count"),
        common,
        &dp.attributes,
        None,
    )?;
    batch.samples.push(SeriesSample {
        labels: count_labels.clone(),
        value: if stale { STALE_NAN } else { dp.count as f64 },
        ts_ms,
        start_ts_ms,
    });

    if let Some(sum_val) = dp.sum {
        check_obs_cap(batch)?;
        let sum_labels =
            build_dp_labels(&format!("{metric_name}_sum"), common, &dp.attributes, None)?;
        batch.samples.push(SeriesSample {
            labels: sum_labels,
            value: if stale { STALE_NAN } else { sum_val },
            ts_ms,
            start_ts_ms,
        });
    }

    let base_labels = build_dp_labels(metric_name, common, &dp.attributes, None)?;
    collect_exemplars(&base_labels, dp.exemplars, ts_ms, batch);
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

    // Downscale buckets from scale > 8 into scale = 8 cleanly.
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

fn convert_summary_dp(
    metric_name: &str,
    common: &[Label],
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

    for qv in dp.quantile_values {
        check_obs_cap(batch)?;
        let labels = build_dp_labels(
            metric_name,
            common,
            &dp.attributes,
            Some(("quantile", qv.quantile.to_string())),
        )?;
        batch.samples.push(SeriesSample {
            labels,
            value: if stale { STALE_NAN } else { qv.value },
            ts_ms,
            start_ts_ms,
        });
    }

    check_obs_cap(batch)?;
    let count_labels = build_dp_labels(
        &format!("{metric_name}_count"),
        common,
        &dp.attributes,
        None,
    )?;
    batch.samples.push(SeriesSample {
        labels: count_labels,
        value: if stale { STALE_NAN } else { dp.count as f64 },
        ts_ms,
        start_ts_ms,
    });

    check_obs_cap(batch)?;
    let sum_labels = build_dp_labels(&format!("{metric_name}_sum"), common, &dp.attributes, None)?;
    batch.samples.push(SeriesSample {
        labels: sum_labels,
        value: if stale { STALE_NAN } else { dp.sum },
        ts_ms,
        start_ts_ms,
    });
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
                && let Ok(v) = any_to_string(av, 0)
                && !v.is_empty()
            {
                ex_labels.push(Label::new(sanitize_label_name(&kv.key), v));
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
    let mut batch = AgentBatch::new();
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
                    for dp in json_dp_array(g) {
                        if let Err(e) =
                            ingest_json_number_dp(name, &common, dp, default_ts_ms, &mut batch)
                        {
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
                    for dp in json_dp_array(s) {
                        if let Err(e) =
                            ingest_json_number_dp(name, &common, dp, default_ts_ms, &mut batch)
                        {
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
                        if let Err(e) =
                            convert_histogram_dp(name, &common, parsed, default_ts_ms, &mut batch)
                        {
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
                        if let Err(e) =
                            convert_summary_dp(name, &common, parsed, default_ts_ms, &mut batch)
                        {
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
    metric_name: &str,
    common: &[Label],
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
    convert_number_dp(metric_name, common, proto_dp, default_ts_ms, batch)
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
        ExponentialHistogram, Gauge, Histogram, Metric, ResourceMetrics, ScopeMetrics, Sum, Summary,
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
        let (batch, rejected, _) = convert_otlp_request(sample_otlp_request(), 1000).unwrap();
        assert_eq!(rejected, 0);
        assert_eq!(batch.histograms.len(), 1);
        assert_eq!(batch.exemplars.len(), 1);

        let gauge = batch
            .samples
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
        assert_eq!(batch.samples.len(), 1);
        assert_eq!(batch.samples[0].value, 17.0);
        assert_eq!(get_label(&batch.samples[0].labels, "job"), Some("billing"));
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

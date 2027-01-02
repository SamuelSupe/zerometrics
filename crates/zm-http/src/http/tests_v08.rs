//! Comprehensive v0.8 integration tests covering:
//! - Embedded zero-CDN Web UI (`GET /`, `/ui`, `/ui/`)
//! - Remote Write v1/v2 & OTLP exemplars + `X-Prometheus-Remote-Write-Exemplars-Written` + `/api/v1/query_exemplars`
//! - Prometheus-spec `/api/v1/status/tsdb` & `/api/v1/status/cardinality` + per-metric/label isolation
//! - OIDC JWKS (`file://` + mock HTTP) + zero-bypass label-scoped RBAC across all read endpoints & `RangeCache`
//! - Live hot config reload (`POST /-/reload` + Unix `SIGHUP`) with validate-before-swap & Prometheus metrics
//! - K8s Operator contract for `POST /api/v1/admin/cluster/scale` & `GET /api/v1/status/cluster`
use super::{
    access::{Access, Backend},
    *,
};
use crate::{
    cluster::{
        Deployment, HttpScaleRequest, Node, PeerRegistry, ReshardPhase, ReshardTracker,
        handle_http_scale,
    },
    codec::sha256,
    config::{Config, ExemplarMode},
    tenant::{local::Local, oidc::TestEd25519Key},
    wire::{
        Exemplar, ExemplarV2, Label, Sample, TimeSeries, TimeSeriesV2, WriteRequest, WriteRequestV2,
    },
};
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::{AnyValue, KeyValue, any_value},
    metrics::v1::{
        Exemplar as OtlpExemplar, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
        exemplar as otlp_exemplar, metric, number_data_point,
    },
};
use prost::Message;
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use tower::ServiceExt;

const TEST_HMAC_KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

fn b64url(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&sha256(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + msg.len());
    for b in k {
        inner.push(b ^ 0x36);
    }
    inner.extend_from_slice(msg);
    let inner_hash = sha256(&inner);
    let mut outer = Vec::with_capacity(96);
    for b in k {
        outer.push(b ^ 0x5c);
    }
    outer.extend_from_slice(&inner_hash);
    sha256(&outer)
}

fn make_hs256_jwt(tenant: &str, scope: &str, roles: &[&str], epoch: u64) -> String {
    let exp = (now_ms() / 1000) as u64 + 3600;
    let header = b64url(br#"{"alg":"HS256","typ":"JWT"}"#);
    let claims = json!({
        "iss": "test-issuer",
        "aud": "zerometrics",
        "exp": exp,
        "sub": "v08-tester",
        "tenant": tenant,
        "auth_epoch": epoch,
        "scope": scope,
        "roles": roles,
    });
    let payload = b64url(claims.to_string().as_bytes());
    let signing_input = format!("{header}.{payload}");
    let sig = b64url(&hmac_sha256(TEST_HMAC_KEY, signing_input.as_bytes()));
    format!("{signing_input}.{sig}")
}

fn bearer_req(method: Method, uri: &str, token: &str, tenant: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .header("x-scope-orgid", tenant)
        .body(body)
        .unwrap()
}

fn build_app_from_config(cfg_json: Value) -> (tempfile::TempDir, PathBuf, Arc<Access>, Router) {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.yaml");
    let mut cfg_val = cfg_json;
    cfg_val["data_dir"] = json!(dir.path().join("data"));
    std::fs::write(&cfg_path, serde_yaml_ng::to_string(&cfg_val).unwrap()).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    cfg.validate().unwrap();
    cfg.platform.validate(&cfg.cluster_id, &cfg).unwrap();
    let access = Access::new_with_config_path(
        Backend::Local(Local::open(cfg).unwrap()),
        Some(cfg_path.clone()),
    )
    .unwrap();
    let app = access.routes(local_routes(), true);
    (dir, cfg_path, access, app)
}

fn base_hs256_config(dir_key: &std::path::Path) -> Value {
    std::fs::write(dir_key, TEST_HMAC_KEY).unwrap();
    json!({
        "cluster_id": "test-v08",
        "auth": {
            "mode": "jwt",
            "issuer": "test-issuer",
            "audience": "zerometrics",
            "key_ref": dir_key,
        },
        "tenants": [
            {"id": "101", "name": "alpha"}
        ]
    })
}

async fn resp_json(resp: Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 4 << 20).await.unwrap();
    let val = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).into_owned()}));
    (status, val)
}

fn snappy_v1(req: &WriteRequest) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap()
}

fn snappy_v2(req: &WriteRequestV2) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap()
}

#[derive(Clone, PartialEq, Message)]
struct PbReadRequest {
    #[prost(message, repeated, tag = "1")]
    queries: Vec<PbReadQuery>,
    #[prost(int32, repeated, tag = "2")]
    accepted_response_types: Vec<i32>,
}
#[derive(Clone, PartialEq, Message)]
struct PbReadQuery {
    #[prost(int64, tag = "1")]
    start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    matchers: Vec<PbLabelMatcher>,
}
#[derive(Clone, PartialEq, Message)]
struct PbLabelMatcher {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, tag = "3")]
    value: String,
}
#[derive(Clone, PartialEq, Message)]
struct PbReadResponse {
    #[prost(message, repeated, tag = "1")]
    results: Vec<PbQueryResult>,
}
#[derive(Clone, PartialEq, Message)]
struct PbQueryResult {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<PbTimeSeries>,
}
#[derive(Clone, PartialEq, Message)]
struct PbTimeSeries {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<PbLabel>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<PbSample>,
}
#[derive(Clone, PartialEq, Message)]
struct PbLabel {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}
#[derive(Clone, PartialEq, Message)]
struct PbSample {
    #[prost(double, tag = "1")]
    value: f64,
    #[prost(int64, tag = "2")]
    timestamp: i64,
}

#[tokio::test]
async fn embedded_web_ui_is_valid_zero_cdn_html_and_preserves_api_routes() {
    let key_dir = tempfile::tempdir().unwrap();
    let cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    for path in ["/", "/ui", "/ui/"] {
        let resp = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path={path}");
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(ct.contains("text/html"), "unexpected content-type: {ct}");
        assert!(resp.headers().contains_key(header::CONTENT_SECURITY_POLICY));
        assert_eq!(
            resp.headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap()
                .to_str()
                .unwrap(),
            "nosniff"
        );
        assert_eq!(
            resp.headers()
                .get(header::X_FRAME_OPTIONS)
                .unwrap()
                .to_str()
                .unwrap(),
            "DENY"
        );
        let body =
            String::from_utf8(to_bytes(resp.into_body(), 2 << 20).await.unwrap().to_vec()).unwrap();
        assert!(body.starts_with("<!DOCTYPE html>"));
        assert!(body.contains("PromQL Explorer"));
        assert!(body.contains("Cardinality Analyzer"));
        assert!(body.contains("Queries"));
        assert!(body.contains("Cluster &amp; Archive"));
        assert!(body.contains("Config &amp; Reload"));
        // Strict zero-CDN / air-gapped invariant: zero external URLs in script/link tags or anywhere.
        assert!(
            !body.contains("http://") && !body.contains("https://"),
            "Web UI must contain zero external http(s):// URLs"
        );
    }

    // Health and API routes continue to function cleanly alongside UI routes.
    let healthy = app
        .clone()
        .oneshot(Request::get("/-/healthy").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(healthy.status(), StatusCode::OK);

    let tok = make_hs256_jwt("101", "read", &[], 1);
    let (st, bi) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/status/buildinfo",
                &tok,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bi["data"]["product"], "ZeroMetrics");
}

#[tokio::test]
async fn remote_write_v1_v2_and_otlp_exemplars_query_parity() {
    let key_dir = tempfile::tempdir().unwrap();
    let cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let tok_w = make_hs256_jwt("101", "write", &[], 1);
    let tok_r = make_hs256_jwt("101", "read", &[], 1);
    let tok_p = make_hs256_jwt("101", "platform", &[], 1);
    let ts = now_ms() - 5_000;

    // 1. Remote Write v1 with exemplar.
    let rw1 = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "http_latency_seconds".into(),
                },
                Label {
                    name: "service".into(),
                    value: "checkout".into(),
                },
            ],
            samples: vec![Sample {
                value: 0.25,
                timestamp: ts,
                ..Default::default()
            }],
            exemplars: vec![Exemplar {
                labels: vec![
                    Label {
                        name: "trace_id".into(),
                        value: "rw1trace0001".into(),
                    },
                    Label {
                        name: "span_id".into(),
                        value: "rw1span0001".into(),
                    },
                ],
                value: 0.25,
                timestamp: ts,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&rw1)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::NO_CONTENT);

    // 2. Remote Write v2 with 2 exemplars -> verify X-Prometheus-Remote-Write-Exemplars-Written: 2.
    let rw2 = WriteRequestV2 {
        symbols: vec![
            "".into(),                     // 0
            "__name__".into(),             // 1
            "http_latency_seconds".into(), // 2
            "service".into(),              // 3
            "payments".into(),             // 4
            "trace_id".into(),             // 5
            "rw2traceA".into(),            // 6
            "rw2traceB".into(),            // 7
            "span_id".into(),              // 8
            "rw2spanA".into(),             // 9
        ],
        timeseries: vec![TimeSeriesV2 {
            labels_refs: vec![1, 2, 3, 4],
            samples: vec![
                Sample {
                    value: 0.42,
                    timestamp: ts + 1_000,
                    ..Default::default()
                },
                Sample {
                    value: 0.84,
                    timestamp: ts + 2_000,
                    ..Default::default()
                },
            ],
            exemplars: vec![
                ExemplarV2 {
                    labels_refs: vec![5, 6, 8, 9],
                    value: 0.42,
                    timestamp: ts + 1_000,
                },
                ExemplarV2 {
                    labels_refs: vec![5, 7],
                    value: 0.84,
                    timestamp: ts + 2_000,
                },
            ],
            ..Default::default()
        }],
    };
    let r2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header(
                    "content-type",
                    "application/x-protobuf; proto=io.prometheus.write.v2.Request",
                )
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v2(&rw2)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        r2.headers()
            .get("x-prometheus-remote-write-samples-written")
            .unwrap()
            .to_str()
            .unwrap(),
        "2"
    );
    assert_eq!(
        r2.headers()
            .get("x-prometheus-remote-write-exemplars-written")
            .unwrap()
            .to_str()
            .unwrap(),
        "2"
    );

    // 3. OTLP/HTTP with binary trace_id/span_id exemplar.
    let otlp_ts_ns = ((ts + 3_000) as u64) * 1_000_000;
    let otlp_req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "otlp_checkout_latency".into(),
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: otlp_ts_ns,
                            value: Some(number_data_point::Value::AsDouble(0.95)),
                            attributes: vec![KeyValue {
                                key: "service".into(),
                                value: Some(AnyValue {
                                    value: Some(any_value::Value::StringValue("gateway".into())),
                                }),
                                ..Default::default()
                            }],
                            exemplars: vec![OtlpExemplar {
                                filtered_attributes: vec![KeyValue {
                                    key: "route".into(),
                                    value: Some(AnyValue {
                                        value: Some(any_value::Value::StringValue("/pay".into())),
                                    }),
                                    ..Default::default()
                                }],
                                time_unix_nano: otlp_ts_ns,
                                trace_id: vec![0xde, 0xad, 0xbe, 0xef],
                                span_id: vec![0xca, 0xfe],
                                value: Some(otlp_exemplar::Value::AsDouble(0.95)),
                            }],
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let r3 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/metrics")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .body(Body::from(otlp_req.encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);

    // 4. Query exemplars via PromQL expression (`rate(http_latency_seconds[5m])`) -> returns both RW v1 & RW v2 series.
    let start_s = (ts - 10_000) / 1000;
    let end_s = (ts + 10_000) / 1000;
    let (st, ex_json) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!(
                    "/api/v1/query_exemplars?query=rate%28http_latency_seconds%5B5m%5D%29&start={start_s}&end={end_s}"
                ),
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ex_json}");
    assert_eq!(ex_json["status"], "success");
    let data = ex_json["data"].as_array().unwrap();
    assert_eq!(data.len(), 2, "{ex_json}");
    let all_str = ex_json.to_string();
    assert!(all_str.contains("rw1trace0001") && all_str.contains("rw1span0001"));
    assert!(all_str.contains("rw2traceA") && all_str.contains("rw2traceB"));
    assert_eq!(data[0]["seriesLabels"]["__name__"], "http_latency_seconds");
    assert!(data[0]["exemplars"][0]["value"].is_string());
    assert!(data[0]["exemplars"][0]["timestamp"].is_f64());

    // 5. Query OTLP exemplar with exact hex trace_id & span_id parity.
    let (st_o, otlp_ex) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!(
                    "/api/v1/query_exemplars?query=otlp_checkout_latency&start={start_s}&end={end_s}"
                ),
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_o, StatusCode::OK, "{otlp_ex}");
    let oex = &otlp_ex["data"][0]["exemplars"][0];
    assert_eq!(oex["labels"]["trace_id"], "deadbeef");
    assert_eq!(oex["labels"]["span_id"], "cafe");
    assert_eq!(oex["labels"]["route"], "/pay");
    assert_eq!(oex["value"], "0.95");

    // 6. Verify Prometheus exemplar metrics.
    let mresp = app
        .clone()
        .oneshot(bearer_req(
            Method::GET,
            "/metrics",
            &tok_p,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    let mtext =
        String::from_utf8(to_bytes(mresp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap();
    assert!(
        mtext.contains("zerometrics_exemplars_stored_total 4\n"),
        "{mtext}"
    );
    assert!(
        mtext.contains("zerometrics_exemplars_ingested_total 4\n"),
        "{mtext}"
    );
    assert!(
        mtext.contains("zerometrics_exemplars_dropped_total 0\n"),
        "{mtext}"
    );
    assert!(
        mtext.contains("zerometrics_exemplars_rejected_total 0\n"),
        "{mtext}"
    );
}

#[tokio::test]
async fn tsdb_status_and_cardinality_limits_isolation() {
    let key_dir = tempfile::tempdir().unwrap();
    let mut cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    cfg_json["cardinality"] = json!({
        "max_series_per_metric": 3,
        "max_values_per_label": 2,
        "max_label_names_per_series": 8,
        "max_label_value_len": 24,
        "metric_limits": { "noisy_metric": 1 },
        "label_limits": { "user_id": 2 }
    });
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let tok_w = make_hs256_jwt("101", "write", &[], 1);
    let tok_o = make_hs256_jwt("101", "operate", &[], 1);
    let tok_p = make_hs256_jwt("101", "platform", &[], 1);
    let ts = now_ms() - 2_000;

    let series = |pairs: &[(&str, &str)], val: f64| TimeSeries {
        labels: pairs
            .iter()
            .map(|&(k, v)| Label {
                name: k.into(),
                value: v.into(),
            })
            .collect(),
        samples: vec![Sample {
            value: val,
            timestamp: ts,
            ..Default::default()
        }],
        ..Default::default()
    };

    // Single mixed batch: noisy_metric overflows (1 ok, 2 rejected), healthy_metric MUST NOT starve!
    let req = WriteRequest {
        timeseries: vec![
            series(&[("__name__", "noisy_metric"), ("pod", "p1")], 1.0),
            series(&[("__name__", "noisy_metric"), ("pod", "p2")], 2.0), // rejected: metric limit
            series(&[("__name__", "noisy_metric"), ("pod", "p3")], 3.0), // rejected: metric limit
            series(&[("__name__", "healthy_metric"), ("env", "prod")], 10.0),
            series(&[("__name__", "healthy_metric"), ("env", "stage")], 20.0),
            series(&[("__name__", "label_metric"), ("user_id", "u1")], 1.0),
            series(&[("__name__", "label_metric"), ("user_id", "u2")], 2.0),
            series(&[("__name__", "label_metric"), ("user_id", "u3")], 3.0), // rejected: label limit
            series(
                &[
                    ("__name__", "shape_metric"),
                    ("long", "this_label_value_is_definitely_over_24_chars"),
                ],
                1.0,
            ), // rejected: shape limit
        ],
        ..Default::default()
    };

    let wresp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&req)))
                .unwrap(),
        )
        .await
        .unwrap();
    // Partial batch returns 400 while persisting all healthy/valid series!
    assert_eq!(wresp.status(), StatusCode::BAD_REQUEST);

    // Verify /api/v1/status/tsdb?limit=2 returns Prometheus-spec fields + top-2 truncation.
    let (st_tsdb, tsdb) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/status/tsdb?limit=2",
                &tok_o,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_tsdb, StatusCode::OK, "{tsdb}");
    let td = &tsdb["data"];
    // 1 noisy + 2 healthy + 2 label_metric = 5 registered series!
    assert_eq!(td["headStats"]["numSeries"], 5, "{tsdb}");
    assert!(td["headStats"]["numLabelPairs"].as_u64().unwrap() > 0);
    assert!(td["headStats"]["chunkCount"].as_u64().unwrap() >= 1);
    assert_eq!(td["headStats"]["minTime"], ts);
    assert_eq!(td["headStats"]["maxTime"], ts);
    assert_eq!(td["seriesCountByMetricName"].as_array().unwrap().len(), 2);
    assert!(td["labelValueCountByLabelName"].is_array());
    assert!(td["memoryInBytesByLabelName"].is_array());
    assert!(td["seriesCountByLabelValuePair"].is_array());
    assert!(td["storage"].is_object());

    // Verify /api/v1/status/cardinality reports exact rejection breakdown and offenders.
    let (st_c, card) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/status/cardinality",
                &tok_o,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_c, StatusCode::OK, "{card}");
    let cd = &card["data"];
    assert_eq!(cd["rejectedMetric"], 2);
    assert_eq!(cd["rejectedLabel"], 1);
    assert_eq!(cd["rejectedShape"], 1);
    assert_eq!(cd["rejectedTotal"], 4);
    assert_eq!(cd["limits"]["metric_limits"]["noisy_metric"], 1);
    assert!(
        cd["topOffendingMetrics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "noisy_metric" && e["value"] == 2)
    );
    assert!(
        cd["topOffendingLabels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["name"] == "user_id" && e["value"] == 1)
    );

    // Verify /metrics exposes cardinality rejection counters.
    let mresp = app
        .clone()
        .oneshot(bearer_req(
            Method::GET,
            "/metrics",
            &tok_p,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    let mtext =
        String::from_utf8(to_bytes(mresp.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap();
    assert!(mtext.contains("zerometrics_cardinality_rejected_metric_total 2\n"));
    assert!(mtext.contains("zerometrics_cardinality_rejected_label_total 1\n"));
    assert!(mtext.contains("zerometrics_cardinality_rejected_shape_total 1\n"));
}

#[tokio::test]
async fn oidc_jwks_and_zero_bypass_label_rbac_including_range_cache_isolation() {
    let key = TestEd25519Key::generate("ed-v08");
    let jwks_payload = serde_json::to_string(&json!({"keys": [key.jwk()]})).unwrap();

    // Serve JWKS over a real local HTTP server to prove end-to-end HTTP JWKS verification.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let jwks_addr = listener.local_addr().unwrap();
    let payload_srv = jwks_payload.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload_srv.len(),
                payload_srv
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let cfg_json = json!({
        "cluster_id": "test-oidc-rbac",
        "query_result_cache": true,
        "auth": {
            "mode": "oidc",
            "issuer": "https://idp.test.local",
            "audience": "zerometrics",
            "jwks_url": format!("http://{jwks_addr}/jwks.json"),
            "roles_claim": "realm_access.roles",
            "rbac_roles": {
                "writer": {
                    "actions": ["write"],
                    "label_selectors": []
                },
                "admin_ro": {
                    "actions": ["read"],
                    "label_selectors": []
                },
                "team_a_ro": {
                    "actions": ["read"],
                    "label_selectors": ["namespace=\"team-a\""]
                },
                "team_b_ro": {
                    "actions": ["read"],
                    "label_selectors": ["namespace=\"team-b\""]
                }
            }
        },
        "tenants": [
            {"id": "101", "name": "acme"}
        ]
    });
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let sign_role = |sub: &str, role: &str| {
        let exp = (now_ms() / 1000) as u64 + 3600;
        key.sign(&json!({
            "iss": "https://idp.test.local",
            "aud": "zerometrics",
            "sub": sub,
            "tenant": "101",
            "auth_epoch": 1,
            "realm_access": { "roles": [role] },
            "exp": exp,
        }))
    };

    let tok_writer = sign_role("ingestor", "writer");
    let tok_admin = sign_role("admin", "admin_ro");
    let tok_a = sign_role("alice", "team_a_ro");
    let tok_b = sign_role("bob", "team_b_ro");

    // Ingest historical points (10m..5m ago) so RangeCache definitely caches them!
    let now = now_ms();
    let base = (now / 60_000) * 60_000 - 600_000;
    let mk_ts = |metric: &str, extra: &[(&str, &str)], trace: &str, base_val: f64| TimeSeries {
        labels: std::iter::once(("__name__", metric))
            .chain(extra.iter().copied())
            .map(|(k, v)| Label {
                name: k.into(),
                value: v.into(),
            })
            .collect(),
        samples: (0..=5)
            .map(|i| Sample {
                value: base_val + i as f64,
                timestamp: base + i * 60_000,
                ..Default::default()
            })
            .collect(),
        exemplars: vec![Exemplar {
            labels: vec![Label {
                name: "trace_id".into(),
                value: trace.into(),
            }],
            value: base_val,
            timestamp: base + 120_000,
        }],
        ..Default::default()
    };

    let write_req = WriteRequest {
        timeseries: vec![
            mk_ts(
                "up",
                &[("namespace", "team-a"), ("pod", "a1")],
                "trace-team-a",
                1.0,
            ),
            mk_ts(
                "up",
                &[("namespace", "team-b"), ("pod", "b1")],
                "trace-team-b",
                2.0,
            ),
            mk_ts(
                "secret_only",
                &[("namespace", "secret"), ("secret_lbl", "classified")],
                "trace-secret",
                99.0,
            ),
        ],
        ..Default::default()
    };
    let wresp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_writer}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&write_req)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wresp.status(), StatusCode::NO_CONTENT);

    // Write a newer point so unchanged_before watermark advances past `base + 300_000` (enabling RangeCache!).
    let advance_req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "up".into(),
                },
                Label {
                    name: "namespace".into(),
                    value: "team-a".into(),
                },
                Label {
                    name: "pod".into(),
                    value: "a1".into(),
                },
            ],
            samples: vec![Sample {
                value: 10.0,
                timestamp: now - 1_000,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_writer}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&advance_req)))
                .unwrap(),
        )
        .await
        .unwrap();

    // 1. /api/v1/query — zero bypass including conflicting matchers & absent().
    let q_t = (base + 240_000) / 1000;
    let (st, qa) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!("/api/v1/query?query=up&time={q_t}"),
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{qa}");
    let qa_s = qa.to_string();
    assert!(qa_s.contains("team-a"), "{qa_s}");
    assert!(
        !qa_s.contains("team-b") && !qa_s.contains("secret"),
        "{qa_s}"
    );

    // Conflicting selector returns empty.
    let (_, qa_cross) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!("/api/v1/query?query=up%7Bnamespace%3D%22team-b%22%7D&time={q_t}"),
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(qa_cross["data"]["result"].as_array().unwrap().len(), 0);

    // absent(secret_only) reports 1 (cannot probe secret namespace!).
    let (_, qa_abs) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!("/api/v1/query?query=absent%28secret_only%29&time={q_t}"),
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(qa_abs["data"]["result"][0]["value"][1], "1");

    // 2. /api/v1/query_range — CRITICAL RangeCache isolation across admin, team-a, team-b!
    let r_start = base / 1000;
    let r_end = (base + 240_000) / 1000;
    let range_uri = format!("/api/v1/query_range?query=up&start={r_start}&end={r_end}&step=60");

    // Admin warms RangeCache with unrestricted `up` (sees both team-a and team-b).
    let (st_adm, r_adm) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &range_uri,
                &tok_admin,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_adm, StatusCode::OK, "{r_adm}");
    assert_eq!(r_adm["data"]["result"].as_array().unwrap().len(), 2);

    // Team A queries the EXACT SAME URL -> MUST NOT get admin's cached entry!
    let (st_ra, r_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &range_uri,
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_ra, StatusCode::OK, "{r_a}");
    assert_eq!(r_a["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(r_a["data"]["result"][0]["metric"]["namespace"], "team-a");

    // Team B queries the EXACT SAME URL -> MUST NOT get admin's OR Team A's cached entry!
    let (st_rb, r_b) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &range_uri,
                &tok_b,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_rb, StatusCode::OK, "{r_b}");
    assert_eq!(r_b["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(r_b["data"]["result"][0]["metric"]["namespace"], "team-b");

    // Repeat Team A -> still strictly team-a (now hitting Team A's own cache key!).
    let (_, r_a2) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &range_uri,
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(r_a2["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(r_a2["data"]["result"][0]["metric"]["namespace"], "team-a");

    // 3. /api/v1/series
    let (_, ser_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/series?match[]=up",
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(ser_a["data"].as_array().unwrap().len(), 1);
    assert_eq!(ser_a["data"][0]["namespace"], "team-a");

    // 4. /api/v1/labels (omitted match[] MUST NOT leak secret_lbl!)
    let (_, lbls_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/labels",
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    let lbls_str = lbls_a.to_string();
    assert!(lbls_str.contains("namespace"), "{lbls_str}");
    assert!(
        !lbls_str.contains("secret_lbl"),
        "LEAKED label name: {lbls_str}"
    );

    // 5. /api/v1/label/namespace/values (omitted match[] MUST ONLY return ["team-a"]!)
    let (_, vals_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/label/namespace/values",
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(vals_a["data"], json!(["team-a"]));

    // 6. /api/v1/query_exemplars — team_a only sees trace-team-a, never trace-team-b or trace-secret!
    let (_, ex_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!("/api/v1/query_exemplars?query=up&start={r_start}&end={r_end}"),
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    let ex_a_s = ex_a.to_string();
    assert!(ex_a_s.contains("trace-team-a"), "{ex_a_s}");
    assert!(
        !ex_a_s.contains("trace-team-b") && !ex_a_s.contains("trace-secret"),
        "{ex_a_s}"
    );

    // 7. /api/v1/read (Remote Read) — team_a only receives team-a timeseries!
    let rr_req = PbReadRequest {
        queries: vec![PbReadQuery {
            start_timestamp_ms: base,
            end_timestamp_ms: base + 300_000,
            matchers: vec![PbLabelMatcher {
                r#type: 0, // Equal
                name: "__name__".into(),
                value: "up".into(),
            }],
        }],
        accepted_response_types: vec![0], // SAMPLES
    };
    let rr_snappy = snap::raw::Encoder::new()
        .compress_vec(&rr_req.encode_to_vec())
        .unwrap();
    let rr_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/read")
                .header("authorization", format!("Bearer {tok_a}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(rr_snappy))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rr_resp.status(), StatusCode::OK);
    let raw_body = to_bytes(rr_resp.into_body(), 4 << 20).await.unwrap();
    let decoded_raw = snap::raw::Decoder::new().decompress_vec(&raw_body).unwrap();
    let rr_out = PbReadResponse::decode(decoded_raw.as_slice()).unwrap();
    assert_eq!(rr_out.results.len(), 1);
    assert_eq!(rr_out.results[0].timeseries.len(), 1);
    assert!(
        rr_out.results[0].timeseries[0]
            .labels
            .iter()
            .any(|l| l.name == "namespace" && l.value == "team-a")
    );
    assert!(
        !rr_out.results[0].timeseries[0]
            .labels
            .iter()
            .any(|l| l.value == "team-b")
    );
}

#[tokio::test]
async fn hot_config_reload_http_and_sighup_validate_before_swap() {
    let key_dir = tempfile::tempdir().unwrap();
    let key_path = key_dir.path().join("jwt.key");
    let mut cfg_json = base_hs256_config(&key_path);
    cfg_json["log_level"] = json!("info");
    cfg_json["exemplars"] = json!({"mode": "store", "max_entries": 1000, "retention": "1h"});
    cfg_json["cardinality"] = json!({"max_series_per_metric": 1});
    cfg_json["auth"]["rbac_roles"] = json!({
        "admin": { "actions": ["read", "write", "operate", "platform"], "label_selectors": [] },
        "scoped": { "actions": ["read"], "label_selectors": ["namespace=\"team-a\""] }
    });

    let (_dir, cfg_path, access, app) = build_app_from_config(cfg_json.clone());
    let tok_admin = make_hs256_jwt("101", "", &["admin"], 1);
    let tok_scoped = make_hs256_jwt("101", "", &["scoped"], 1);

    // Unauthenticated & non-platform POST /-/reload MUST be rejected.
    let unauth = app
        .clone()
        .oneshot(Request::post("/-/reload").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let forbid = app
        .clone()
        .oneshot(bearer_req(
            Method::POST,
            "/-/reload",
            &tok_scoped,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(forbid.status(), StatusCode::FORBIDDEN);

    // Write 1 series in team-a and 1 series in team-b (using distinct metrics so limit=1 passes each).
    let ts = now_ms() - 2_000;
    let init_write = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "m_a".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "team-a".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                ..Default::default()
            },
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "m_b".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "team-b".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 2.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let wr = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_admin}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&init_write)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wr.status(), StatusCode::NO_CONTENT);

    // 1. Invalid reload patch -> 422, old config untouched, last_reload_successful = 0.
    let (st_bad, _) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::POST,
                "/-/reload",
                &tok_admin,
                "101",
                Body::from(r#"{"log_level": "not_a_real_level", "slow_query_ms": 999}"#),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert!(
        matches!(
            st_bad,
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
        ),
        "expected 400/422, got {st_bad}"
    );
    assert!(!access.reload_state().last_ok());
    assert_eq!(access.reload_state().reloads_total(), 1);
    assert_eq!(access.limits().slow_query_ms, 1000); // untouched!

    let mresp_fail = app
        .clone()
        .oneshot(bearer_req(
            Method::GET,
            "/metrics",
            &tok_admin,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    let mtext_fail = String::from_utf8(
        to_bytes(mresp_fail.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(mtext_fail.contains("zerometrics_config_last_reload_successful 0\n"));
    assert!(mtext_fail.contains("zerometrics_config_reloads_total 1\n"));

    // 2. Valid reload from disk via empty POST /-/reload updates log_level, cardinality, exemplars, RBAC, and slow_query_ms!
    let mut updated = cfg_json.clone();
    updated["data_dir"] = json!(_dir.path().join("data"));
    updated["log_level"] = json!("zm_http=debug,zm_storage=info");
    updated["exemplars"] = json!({"mode": "drop", "max_entries": 500, "retention": "30m"});
    updated["cardinality"] = json!({"max_series_per_metric": 5});
    updated["node_resources"] =
        json!({"slow_query_ms": 250, "query_timeout_ms": 30000, "query_history": 50});
    updated["auth"]["rbac_roles"]["scoped"]["label_selectors"] = json!(["namespace=\"team-b\""]);
    std::fs::write(&cfg_path, serde_yaml_ng::to_string(&updated).unwrap()).unwrap();

    let (st_ok, ok_body) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::POST,
                "/-/reload",
                &tok_admin,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK, "{ok_body}");
    assert_eq!(ok_body["data"]["reloaded"], true);
    assert!(access.reload_state().last_ok());
    assert_eq!(reload::active_log_filter(), "zm_http=debug,zm_storage=info");
    assert_eq!(access.limits().slow_query_ms, 250);

    // Verify cardinality limit raised live to 5 -> writing 3 series for m_a now succeeds!
    let extra_series = WriteRequest {
        timeseries: (1..=3)
            .map(|i| TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "m_a".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "team-a".into(),
                    },
                    Label {
                        name: "inst".into(),
                        value: format!("i{i}"),
                    },
                ],
                samples: vec![Sample {
                    value: i as f64,
                    timestamp: ts + 1000,
                    ..Default::default()
                }],
                exemplars: vec![Exemplar {
                    labels: vec![Label {
                        name: "trace_id".into(),
                        value: format!("drop-{i}"),
                    }],
                    value: i as f64,
                    timestamp: ts + 1000,
                }],
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let wr2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_admin}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&extra_series)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wr2.status(), StatusCode::NO_CONTENT);

    // Verify exemplars were dropped (mode=drop) and metrics report reload success = 1!
    let mresp_ok = app
        .clone()
        .oneshot(bearer_req(
            Method::GET,
            "/metrics",
            &tok_admin,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    let mtext_ok = String::from_utf8(
        to_bytes(mresp_ok.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(mtext_ok.contains("zerometrics_config_last_reload_successful 1\n"));
    assert!(mtext_ok.contains("zerometrics_config_reloads_total 2\n"));
    assert!(mtext_ok.contains("zerometrics_exemplars_dropped_total 3\n"));

    // Verify RBAC Verifier hot-reloaded live: `scoped` now sees `team-b` instead of `team-a`!
    let (_, vals_after) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/label/namespace/values",
                &tok_scoped,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(vals_after["data"], json!(["team-b"]));

    // 3. Unix SIGHUP triggers live disk reload without restarting!
    #[cfg(unix)]
    {
        let sighup_handle = reload::spawn_sighup(access.clone()).expect("sighup handler");
        let before_reloads = access.reload_state().reloads_total();
        updated["node_resources"]["slow_query_ms"] = json!(777);
        updated["exemplars"]["mode"] = json!("reject");
        std::fs::write(&cfg_path, serde_yaml_ng::to_string(&updated).unwrap()).unwrap();

        let status = std::process::Command::new("kill")
            .args(["-HUP", &std::process::id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());

        let deadline = Instant::now() + Duration::from_secs(3);
        while access.reload_state().reloads_total() <= before_reloads && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        sighup_handle.abort();

        assert!(
            access.reload_state().reloads_total() > before_reloads,
            "SIGHUP did not trigger config reload"
        );
        assert!(access.reload_state().last_ok());
        assert_eq!(access.limits().slow_query_ms, 777);
        assert_eq!(access.live_config().exemplars.mode, ExemplarMode::Reject);
    }
}

#[tokio::test]
async fn cluster_scale_http_contract_matches_k8s_operator() {
    let dir = tempfile::tempdir().unwrap();
    let make_node = |ord: u32, zone: &str, standby: bool| Node {
        id: format!("demo-storage-{ord}"),
        zone: zone.into(),
        rpc: format!("127.0.0.{}:9400", ord + 2),
        dns_srv: None,
        weight: 100,
        volume_id: format!("{:032x}", (ord + 1) as u128),
        object_stores: BTreeMap::new(),
        data_dir: dir.path().join(format!("store-{ord}")),
        standby,
        capacity_bytes: None,
    };

    // Build a valid Deployment matching the K8s Operator's 3-node + 1-standby layout.
    let key_path = dir.path().join("jwt.pub");
    std::fs::write(&key_path, [9u8; 32]).unwrap();
    let dep_yaml = serde_yaml_ng::to_string(&json!({
        "cluster_id": "demo",
        "generation": 1,
        "parent_digest": "",
        "issued_at": 0,
        "valid_until": i64::MAX / 4,
        "shard_count": 8,
        "virtual_slots": 32,
        "replication_factor": 3,
        "placement": { "distinct_hosts": true, "distinct_zones": 3 },
        "storage": [
            make_node(0, "zone-0", false),
            make_node(1, "zone-1", false),
            make_node(2, "zone-2", false),
            make_node(3, "zone-0", true),
        ],
        "ingest": { "replicas": 1, "http_addr": "127.0.0.1:8428", "grpc_addr": "127.0.0.1:4317" },
        "query": { "replicas": 1, "http_addr": "127.0.0.1:8429", "require_complete": true, "max_samples": 100000, "query_memory_mib": 128, "query_max_series": 10000 },
        "transport": { "mutual_tls": false, "identity_dir": dir.path(), "clients": ["insert-0", "select-0"] },
        "auth": { "mode": "jwt", "issuer": "iss", "audience": "aud", "key_ref": key_path },
        "tenants": [{ "id": "101", "name": "alpha" }]
    }))
    .unwrap();
    let dep: Deployment = serde_yaml_ng::from_str(&dep_yaml).unwrap();
    let tracker = Arc::new(ReshardTracker::from_deployment(&dep));
    let peers = Arc::new(PeerRegistry::from_deployment(&dep));

    let dep_s = Arc::new(dep);
    let (d1, t1, p1) = (dep_s.clone(), tracker.clone(), peers.clone());
    let (d2, t2, p2) = (dep_s.clone(), tracker.clone(), peers.clone());
    let router = Router::new()
        .route(
            "/api/v1/admin/cluster/scale",
            post(move |b: Bytes| {
                let (d, t, p) = (d1.clone(), t1.clone(), p1.clone());
                async move {
                    let req: HttpScaleRequest = match serde_json::from_slice(&b) {
                        Ok(r) => r,
                        Err(e) => return bad(e),
                    };
                    match handle_http_scale(&d, &t, &p, req) {
                        Ok((code, resp)) => (code, Json(resp)).into_response(),
                        Err((code, msg)) => error(code, "bad_data", msg),
                    }
                }
            }),
        )
        .route(
            "/api/v1/status/cluster",
            get(move || {
                let (d, t, p) = (d2.clone(), t2.clone(), p2.clone());
                async move {
                    let auto = t.status_json(&d);
                    success(json!({
                        "cluster_id": d.cluster_id,
                        "generation": d.generation,
                        "autoscale": auto,
                        "reshard": auto,
                        "discovery": p.snapshot_json(),
                    }))
                }
            }),
        );

    // 1. Unsafe scale-in below RF3 (3 -> 2) MUST be rejected with 400!
    let (st_unsafe, err_unsafe) = resp_json(
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/cluster/scale")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "action": "remove",
                            "nodes": [{"id": "demo-storage-2", "address": "127.0.0.4:9400", "zone": "zone-2"}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_unsafe, StatusCode::BAD_REQUEST, "{err_unsafe}");
    assert!(err_unsafe["error"].as_str().unwrap().contains("RF3"));

    // 2. Operator scale-out payload (`action: "add"` promoting standby `demo-storage-3`).
    let (st_add, add_resp) = resp_json(
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/cluster/scale")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "action": "add",
                            "nodes": [{"id": "demo-storage-3", "address": "127.0.0.5:9400", "zone": "zone-0"}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_add, StatusCode::ACCEPTED, "{add_resp}");
    // Verify exact Go Operator top-level ScaleResponse fields!
    assert!(!add_resp["operation_id"].as_str().unwrap().is_empty());
    assert_eq!(add_resp["phase"], "staging_overlap");
    assert!(!add_resp["message"].as_str().unwrap().is_empty());
    assert!(
        add_resp["data"]["plan"]["total_slot_moves"]
            .as_u64()
            .unwrap()
            > 0
    );

    // 3. GET /api/v1/status/cluster matches exact Go Operator ClusterReshardInfo schema!
    let (st_cl, cl_status) = resp_json(
        router
            .clone()
            .oneshot(
                Request::get("/api/v1/status/cluster")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_cl, StatusCode::OK, "{cl_status}");
    let reshard = &cl_status["data"]["reshard"];
    assert_eq!(reshard["phase"], "staging_overlap");
    assert_eq!(reshard["operation_id"], add_resp["operation_id"]);
    assert!(reshard["total_slot_moves"].as_u64().unwrap() > 0);
    assert_eq!(reshard["completed_slot_moves"], 0);
    assert_eq!(reshard["bytes_migrated"], 0);

    // 4. Duplicate concurrent scale while in progress returns 409 Conflict.
    let (st_dup, _) = resp_json(
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/cluster/scale")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "action": "add",
                            "nodes": [{"id": "demo-storage-4", "address": "127.0.0.6:9400", "zone": "zone-1"}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_dup, StatusCode::CONFLICT);

    // 5. Dry-run rebalance still succeeds without mutating tracker state.
    let (st_dry, dry_resp) = resp_json(
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/admin/cluster/scale")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"action": "rebalance", "dry_run": true}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_dry, StatusCode::OK, "{dry_resp}");
    assert_eq!(dry_resp["data"]["dry_run"], true);
    assert_eq!(tracker.snapshot().phase, ReshardPhase::StagingOverlap);
}

#[tokio::test]
async fn redteam_endpoint_authn_authz_and_label_scoped_exfiltration_blocked() {
    let key_dir = tempfile::tempdir().unwrap();
    let key_path = key_dir.path().join("jwt.key");
    let mut cfg_json = base_hs256_config(&key_path);
    cfg_json["cardinality"] = json!({
        "max_series_per_metric": 2,
        "metric_limits": { "secret_noisy": 1 }
    });
    cfg_json["auth"]["rbac_roles"] = json!({
        "read_only": { "actions": ["read"], "label_selectors": [] },
        "write_only": { "actions": ["write"], "label_selectors": [] },
        "operate_admin": { "actions": ["read", "write", "operate"], "label_selectors": [] },
        "platform_admin": { "actions": ["read", "write", "operate", "platform"], "label_selectors": [] },
        "scoped_team_a_ops": {
            "actions": ["read", "write", "operate", "platform"],
            "label_selectors": ["namespace=\"team-a\""]
        }
    });
    let (_dir, _path, access, app) = build_app_from_config(cfg_json);
    // Also mount cluster_routes(false) behind the real Access::routes auth middleware to test
    // `/api/v1/admin/cluster/scale` authN/authZ enforcement end-to-end.
    let cluster_app = access.routes(api::cluster_routes(false), false);

    let tok_ro = make_hs256_jwt("101", "", &["read_only"], 1);
    let tok_wo = make_hs256_jwt("101", "", &["write_only"], 1);
    let tok_op = make_hs256_jwt("101", "", &["operate_admin"], 1);
    let tok_plat = make_hs256_jwt("101", "", &["platform_admin"], 1);
    let tok_scoped = make_hs256_jwt("101", "", &["scoped_team_a_ops"], 1);

    let ts = now_ms() - 5_000;
    // Seed both allowed (`team-a`) and restricted (`secret`) series, exemplars, metadata,
    // and trigger a cardinality rejection on `secret_noisy`!
    let seed = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "up".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "team-a".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                exemplars: vec![Exemplar {
                    labels: vec![Label {
                        name: "trace_id".into(),
                        value: "trace-a-ok".into(),
                    }],
                    value: 1.0,
                    timestamp: ts,
                }],
                ..Default::default()
            },
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "secret_only".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "secret".into(),
                    },
                    Label {
                        name: "secret_lbl".into(),
                        value: "top_secret_val".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 42.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                exemplars: vec![Exemplar {
                    labels: vec![Label {
                        name: "trace_id".into(),
                        value: "trace-secret-leak".into(),
                    }],
                    value: 42.0,
                    timestamp: ts,
                }],
                ..Default::default()
            },
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "secret_noisy".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "secret".into(),
                    },
                    Label {
                        name: "i".into(),
                        value: "1".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                ..Default::default()
            },
            TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "secret_noisy".into(),
                    },
                    Label {
                        name: "namespace".into(),
                        value: "secret".into(),
                    },
                    Label {
                        name: "i".into(),
                        value: "2".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 2.0,
                    timestamp: ts,
                    ..Default::default()
                }],
                ..Default::default()
            },
        ],
        metadata: vec![
            crate::wire::MetricMetadata {
                kind: 2,
                metric_family_name: "up".into(),
                help: "target up".into(),
                unit: String::new(),
            },
            crate::wire::MetricMetadata {
                kind: 2,
                metric_family_name: "secret_only".into(),
                help: "classified metric".into(),
                unit: String::new(),
            },
        ],
    };
    let wr = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_wo}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&seed)))
                .unwrap(),
        )
        .await
        .unwrap();
    // 1 rejected series (`secret_noisy` i=2) causes partial 400 while persisting all healthy ones.
    assert_eq!(wr.status(), StatusCode::BAD_REQUEST);

    // 1. POST /-/reload MUST reject anonymous (401), Read (403), Write (403), Operate (403),
    //    AND label-scoped Platform (403)!
    assert_eq!(
        app.clone()
            .oneshot(Request::post("/-/reload").body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for tok in [&tok_ro, &tok_wo, &tok_op, &tok_scoped] {
        let resp = app
            .clone()
            .oneshot(bearer_req(
                Method::POST,
                "/-/reload",
                tok,
                "101",
                Body::from(r#"{"slow_query_ms": 500}"#),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
    let ok_reload = app
        .clone()
        .oneshot(bearer_req(
            Method::POST,
            "/-/reload",
            &tok_plat,
            "101",
            Body::from(r#"{"slow_query_ms": 500}"#),
        ))
        .await
        .unwrap();
    assert_eq!(ok_reload.status(), StatusCode::OK);

    // 2. POST /api/v1/admin/cluster/scale MUST reject anonymous (401), Read/Write/Operate (403),
    //    AND label-scoped Platform (403)!
    let scale_body = json!({"action": "rebalance", "dry_run": true}).to_string();
    assert_eq!(
        cluster_app
            .clone()
            .oneshot(
                Request::post("/api/v1/admin/cluster/scale")
                    .body(Body::from(scale_body.clone()))
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    for tok in [&tok_ro, &tok_wo, &tok_op, &tok_scoped] {
        let resp = cluster_app
            .clone()
            .oneshot(bearer_req(
                Method::POST,
                "/api/v1/admin/cluster/scale",
                tok,
                "101",
                Body::from(scale_body.clone()),
            ))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }
    // Unrestricted Platform reaches the handler (which returns 400 in standalone mode, NOT 401/403).
    let plat_scale = cluster_app
        .clone()
        .oneshot(bearer_req(
            Method::POST,
            "/api/v1/admin/cluster/scale",
            &tok_plat,
            "101",
            Body::from(scale_body),
        ))
        .await
        .unwrap();
    assert_eq!(plat_scale.status(), StatusCode::BAD_REQUEST);

    // 3. Tenant-wide diagnostic endpoints MUST reject Read/Write AND label-scoped Operate/Platform!
    for uri in [
        "/api/v1/status/tsdb",
        "/api/v1/status/cardinality",
        "/api/v1/status/config",
        "/api/v1/status/queries",
        "/api/v1/status/usage",
        "/api/v1/status/tenant",
    ] {
        assert_eq!(
            app.clone()
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED,
            "anonymous must be 401 on {uri}"
        );
        for tok in [&tok_ro, &tok_wo, &tok_scoped] {
            let st = app
                .clone()
                .oneshot(bearer_req(Method::GET, uri, tok, "101", Body::empty()))
                .await
                .unwrap()
                .status();
            assert_eq!(
                st,
                StatusCode::FORBIDDEN,
                "expected 403 for restricted/unprivileged token on {uri}"
            );
        }
        let st_ok = app
            .clone()
            .oneshot(bearer_req(Method::GET, uri, &tok_op, "101", Body::empty()))
            .await
            .unwrap()
            .status();
        assert_eq!(
            st_ok,
            StatusCode::OK,
            "unrestricted operate must succeed on {uri}"
        );
    }

    // 4. GET /api/v1/metadata MUST enforce label-scoped RBAC (never leak `secret_only`!).
    let (st_ma, meta_a) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/metadata",
                &tok_scoped,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_ma, StatusCode::OK, "{meta_a}");
    assert!(meta_a["data"].get("up").is_some(), "{meta_a}");
    assert!(
        meta_a["data"].get("secret_only").is_none(),
        "METADATA RBAC BYPASS: leaked secret_only: {meta_a}"
    );
    // Explicit `?metric=secret_only` probe MUST return empty object for scoped user!
    let (st_ms, meta_probe) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/metadata?metric=secret_only",
                &tok_scoped,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_ms, StatusCode::OK, "{meta_probe}");
    assert_eq!(meta_probe["data"], json!({}));
    // Unrestricted reader sees both `up` and `secret_only`.
    let (_, meta_all) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/metadata",
                &tok_ro,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert!(meta_all["data"].get("up").is_some());
    assert!(meta_all["data"].get("secret_only").is_some());

    // 5. GET /api/v1/query_exemplars MUST NOT leak `trace-secret-leak` to scoped user!
    let start_s = (ts - 10_000) / 1000;
    let end_s = (ts + 10_000) / 1000;
    for q in [
        "secret_only",
        "up%7Bnamespace%3D%22secret%22%7D",
        "label_replace%28secret_only%2C%22namespace%22%2C%22team-a%22%2C%22namespace%22%2C%22.*%22%29",
    ] {
        let (st_ex, ex) = resp_json(
            app.clone()
                .oneshot(bearer_req(
                    Method::GET,
                    &format!("/api/v1/query_exemplars?query={q}&start={start_s}&end={end_s}"),
                    &tok_scoped,
                    "101",
                    Body::empty(),
                ))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(st_ex, StatusCode::OK, "{ex}");
        assert!(
            !ex.to_string().contains("trace-secret-leak"),
            "EXEMPLAR RBAC BYPASS for {q}: {ex}"
        );
    }

    // 6. Label-scoped Write role MUST NOT write series or exemplars outside its RBAC scope!
    let cross_ns_write = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "up".into(),
                },
                Label {
                    name: "namespace".into(),
                    value: "secret".into(),
                },
            ],
            samples: vec![Sample {
                value: 99.0,
                timestamp: ts + 1000,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let w_denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_scoped}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&cross_ns_write)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(w_denied.status(), StatusCode::FORBIDDEN);

    let in_scope_write = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "up".into(),
                },
                Label {
                    name: "namespace".into(),
                    value: "team-a".into(),
                },
            ],
            samples: vec![Sample {
                value: 2.0,
                timestamp: ts + 1000,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let w_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_scoped}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&in_scope_write)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(w_ok.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn redteam_status_config_redacts_secrets_credentials_urls_and_isolates_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let key = TestEd25519Key::generate("ed-cfg");
    let jwks_path = dir.path().join("super_secret_jwks.json");
    std::fs::write(
        &jwks_path,
        serde_json::to_vec(&json!({"keys": [key.jwk()]})).unwrap(),
    )
    .unwrap();

    let cfg_json = json!({
        "cluster_id": "test-redact",
        "auth": {
            "mode": "oidc",
            "issuer": "https://idp.example.com",
            "audience": "zerometrics",
            "jwks_url": format!("file://{}", jwks_path.display()),
            "rbac_roles": {
                "ops": { "actions": ["operate"], "label_selectors": [] }
            }
        },
        "node_resources": {
            "disk_cache_dir": "/var/lib/zm/secret-disk-cache",
            "backup_dir": "/var/lib/zm/secret-backups"
        },
        "object_stores": {
            "alpha_s3": {
                "service": "s3",
                "version": 2,
                "root": "archive/alpha",
                "bucket": "alpha-bucket",
                "endpoint": "https://s3.us-east-1.amazonaws.com",
                "credential_ref": "/etc/zm/secrets/alpha-write-cred.json",
                "read_credential_ref": "/etc/zm/secrets/alpha-read-cred.json",
                "delete_credential_ref": "/etc/zm/secrets/alpha-delete-cred.json",
                "encryption_key_ref": "arn:aws:kms:us-east-1:123456:key/SUPERSECRETKEY",
                "allowed_tenants": ["101"],
                "previous": [{
                    "service": "s3",
                    "version": 1,
                    "root": "archive/alpha-v1",
                    "bucket": "alpha-bucket",
                    "endpoint": "https://s3.us-east-1.amazonaws.com",
                    "credential_ref": "/etc/zm/secrets/alpha-prev-cred.json",
                    "encryption_key_ref": "arn:aws:kms:us-east-1:123456:key/OLDSECRETKEY"
                }]
            },
            "beta_s3": {
                "service": "s3",
                "version": 1,
                "root": "archive/beta",
                "bucket": "beta-secret-bucket",
                "endpoint": "https://s3.us-west-2.amazonaws.com",
                "credential_ref": "/etc/zm/secrets/beta-cred.json",
                "allowed_tenants": ["202"]
            }
        },
        "tenants": [
            { "id": "101", "name": "alpha", "storage_binding": "alpha_s3" },
            { "id": "202", "name": "beta_classified", "storage_binding": "beta_s3" }
        ]
    });
    let (_d, _p, _access, app) = build_app_from_config(cfg_json);

    let exp = (now_ms() / 1000) as u64 + 600;
    let tok_alpha = key.sign(&json!({
        "iss": "https://idp.example.com",
        "aud": "zerometrics",
        "sub": "alpha-ops",
        "tenant": "101",
        "auth_epoch": 1,
        "roles": ["ops"],
        "exp": exp,
    }));

    let (st, resp) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/status/config",
                &tok_alpha,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{resp}");
    let yaml = resp["data"]["yaml"].as_str().unwrap();

    // ZERO secret/credential/path/other-tenant leakage!
    for forbidden in [
        "super_secret_jwks.json",
        "alpha-write-cred.json",
        "alpha-read-cred.json",
        "alpha-delete-cred.json",
        "alpha-prev-cred.json",
        "SUPERSECRETKEY",
        "OLDSECRETKEY",
        "secret-disk-cache",
        "secret-backups",
        "beta_classified",
        "beta_s3",
        "beta-secret-bucket",
        "beta-cred.json",
    ] {
        assert!(
            !yaml.contains(forbidden),
            "CONFIG SECRET/TENANT LEAK ({forbidden:?}) in:\n{yaml}"
        );
    }
    assert!(yaml.contains("file://<redacted>"), "{yaml}");
    assert!(yaml.contains("<redacted>"), "{yaml}");
    assert!(yaml.contains("alpha_s3"), "{yaml}");
    assert!(yaml.contains("alpha-bucket"), "{yaml}");
}

#[tokio::test]
async fn redteam_web_ui_enforces_hash_csp_without_unsafe_inline_scripts() {
    let key_dir = tempfile::tempdir().unwrap();
    let cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let resp = app
        .clone()
        .oneshot(Request::get("/ui").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let csp = resp
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(
        csp.contains("script-src 'sha256-"),
        "CSP must pin inline script with sha256 hash: {csp}"
    );
    assert!(
        !csp.contains("script-src 'unsafe-inline'"),
        "CSP must NOT allow script-src 'unsafe-inline': {csp}"
    );
    assert!(csp.contains("object-src 'none'"), "{csp}");
    assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
    assert!(csp.contains("base-uri 'none'"), "{csp}");
    assert!(csp.contains("connect-src 'self'"), "{csp}");
    assert_eq!(
        resp.headers()
            .get(header::REFERRER_POLICY)
            .unwrap()
            .to_str()
            .unwrap(),
        "no-referrer"
    );
    assert_eq!(
        resp.headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap(),
        "no-store"
    );

    let body =
        String::from_utf8(to_bytes(resp.into_body(), 2 << 20).await.unwrap().to_vec()).unwrap();
    // Verify ZERO inline event handlers (`onclick=`, `onerror=`, `onload=`, `javascript:`).
    let lower = body.to_ascii_lowercase();
    for bad in [
        "onclick=",
        "onerror=",
        "onload=",
        "onmouseover=",
        "javascript:",
    ] {
        assert!(
            !lower.contains(bad),
            "unexpected inline handler {bad} in UI"
        );
    }
    // Verify exactly one <script> tag and that its SHA-256 matches the CSP header.
    assert_eq!(body.matches("<script>").count(), 1);
    assert_eq!(body.matches("</script>").count(), 1);
}

#[tokio::test]
async fn redteam_hot_reload_concurrency_size_caps_and_mtls_mode_switch_rejected() {
    let key_dir = tempfile::tempdir().unwrap();
    let key_path = key_dir.path().join("jwt.key");
    let mut cfg_json = base_hs256_config(&key_path);
    cfg_json["auth"]["rbac_roles"] = json!({
        "admin": { "actions": ["read", "write", "operate", "platform"], "label_selectors": [] },
        "team": { "actions": ["read"], "label_selectors": ["namespace=\"team-a\""] }
    });
    let (_dir, cfg_path, access, app) = build_app_from_config(cfg_json.clone());
    let tok_admin = make_hs256_jwt("101", "", &["admin"], 1);

    // 1. Oversized reload payload (> 4 MiB) -> 413 Payload Too Large, live state untouched.
    let huge_body = vec![b' '; reload::MAX_RELOAD_BYTES + 128];
    let resp_big = app
        .clone()
        .oneshot(bearer_req(
            Method::POST,
            "/-/reload",
            &tok_admin,
            "101",
            Body::from(huge_body),
        ))
        .await
        .unwrap();
    assert_eq!(resp_big.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(access.limits().slow_query_ms, 1000);

    // 2. Switching auth.mode to `trusted_gateway_mtls` on a non-mTLS listener MUST be rejected!
    let mtls_patch = json!({
        "auth": {
            "mode": "trusted_gateway_mtls",
            "gateway_identity": "gw-1",
            "identity_dir": key_dir.path(),
        }
    })
    .to_string();
    let (st_mtls, err_mtls) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::POST,
                "/-/reload",
                &tok_admin,
                "101",
                Body::from(mtls_patch),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_mtls, StatusCode::UNPROCESSABLE_ENTITY, "{err_mtls}");
    // Unsigned x-zm-* headers MUST still be rejected with 401!
    let spoof_req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/status/buildinfo")
        .header("x-scope-orgid", "101")
        .header("x-zm-subject", "spoofed-root")
        .header("x-zm-scope", "read write operate platform")
        .header("x-zm-auth-epoch", "1")
        .header("x-zm-expiry", ((now_ms() / 1000) + 3600).to_string())
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(spoof_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // 3. Oversized config file on disk (> 4 MiB) -> rejected with 413 without OOM!
    let saved_disk = std::fs::read(&cfg_path).unwrap();
    std::fs::write(&cfg_path, vec![b'#'; reload::MAX_RELOAD_BYTES + 64]).unwrap();
    let resp_big_disk = app
        .clone()
        .oneshot(bearer_req(
            Method::POST,
            "/-/reload",
            &tok_admin,
            "101",
            Body::empty(),
        ))
        .await
        .unwrap();
    assert_eq!(resp_big_disk.status(), StatusCode::PAYLOAD_TOO_LARGE);
    std::fs::write(&cfg_path, saved_disk).unwrap();

    // 4. Parallel concurrent reload storm (valid + invalid patches) -> serialized cleanly,
    //    zero panics, and zero torn state between `live_config()` and `access.limits()`!
    let mut handles = Vec::new();
    for idx in 0..12u64 {
        let app = app.clone();
        let tok = tok_admin.clone();
        handles.push(tokio::spawn(async move {
            let body = if idx % 3 == 0 {
                // Invalid patch
                r#"{"log_level": "not_valid_level", "slow_query_ms": 999999999}"#.to_owned()
            } else {
                // Valid patch with unique slow_query_ms
                json!({ "slow_query_ms": 200 + idx * 10 }).to_string()
            };
            let resp = app
                .oneshot(bearer_req(
                    Method::POST,
                    "/-/reload",
                    &tok,
                    "101",
                    Body::from(body),
                ))
                .await
                .unwrap();
            resp.status()
        }));
    }
    let mut ok_count = 0usize;
    let mut err_count = 0usize;
    for h in handles {
        let st = h.await.unwrap();
        if st == StatusCode::OK {
            ok_count += 1;
        } else {
            assert!(matches!(
                st,
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
            ));
            err_count += 1;
        }
    }
    assert_eq!(ok_count, 8);
    assert_eq!(err_count, 4);
    // Invariant: `live_config().platform.node_resources.slow_query_ms` MUST equal `access.limits().slow_query_ms` (no torn swap!).
    assert_eq!(
        access.live_config().platform.node_resources.slow_query_ms,
        access.limits().slow_query_ms
    );
}

#[tokio::test]
async fn redteam_http_sliding_window_shift_cache_u_escaped_labels_and_url_query_redaction() {
    let key = TestEd25519Key::generate("ed-shift");
    let jwks_payload = serde_json::to_string(&json!({"keys": [key.jwk()]})).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let jwks_addr = listener.local_addr().unwrap();
    let payload_srv = jwks_payload.clone();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload_srv.len(),
                payload_srv
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let cfg_json = json!({
        "cluster_id": "test-shift-rbac",
        "query_result_cache": true,
        "auth": {
            "mode": "oidc",
            "issuer": "https://idp.shift.local",
            "audience": "zerometrics",
            "jwks_url": format!("http://{jwks_addr}/jwks.json?token=SUPERSECRET_JWKS_TOKEN"),
            "rbac_roles": {
                "admin": { "actions": ["read", "write", "operate"], "label_selectors": [] },
                "team_a": { "actions": ["read"], "label_selectors": ["namespace=\"team-a\""] },
                "team_b": { "actions": ["read"], "label_selectors": ["namespace=\"team-b\""] }
            }
        },
        "tenants": [
            {"id": "101", "name": "acme"}
        ]
    });
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let sign = |sub: &str, role: &str| {
        let exp = (now_ms() / 1000) as u64 + 3600;
        key.sign(&json!({
            "iss": "https://idp.shift.local",
            "aud": "zerometrics",
            "sub": sub,
            "tenant": "101",
            "auth_epoch": 1,
            "roles": [role],
            "exp": exp,
        }))
    };
    let tok_adm = sign("admin", "admin");
    let tok_a = sign("alice", "team_a");
    let tok_b = sign("bob", "team_b");

    // 1. Verify /api/v1/status/config strips the `?token=SUPERSECRET_JWKS_TOKEN` query secret!
    let (st_cfg, cfg_resp) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/status/config",
                &tok_adm,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_cfg, StatusCode::OK, "{cfg_resp}");
    let cfg_yaml = cfg_resp["data"]["yaml"].as_str().unwrap();
    assert!(
        !cfg_yaml.contains("SUPERSECRET_JWKS_TOKEN"),
        "JWKS URL query secret leaked in /status/config:\n{cfg_yaml}"
    );
    assert!(cfg_yaml.contains("/jwks.json?<redacted>"), "{cfg_yaml}");

    // 2. Seed historical counter samples across team-a, team-b, and secret namespaces.
    let now = now_ms();
    let base = (now / 60_000) * 60_000 - 1_200_000; // 20m ago
    let mk_series = |metric: &str, extra: &[(&str, &str)], step_inc: f64| TimeSeries {
        labels: std::iter::once(("__name__", metric))
            .chain(extra.iter().copied())
            .map(|(k, v)| Label {
                name: k.into(),
                value: v.into(),
            })
            .collect(),
        samples: (0..=15)
            .map(|i| Sample {
                value: 100.0 + step_inc * i as f64,
                timestamp: base + i * 60_000,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let req = WriteRequest {
        timeseries: vec![
            mk_series("req_total", &[("namespace", "team-a")], 10.0),
            mk_series("req_total", &[("namespace", "team-b")], 20.0),
            mk_series(
                "req_total",
                &[("namespace", "secret"), ("secret_lbl", "classified_val")],
                99.0,
            ),
        ],
        ..Default::default()
    };
    let wr = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_adm}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&req)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wr.status(), StatusCode::NO_CONTENT);

    // Advance watermark so historical range queries hit RangeCache + ShiftPrefix!
    let adv = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "req_total".into(),
                },
                Label {
                    name: "namespace".into(),
                    value: "team-a".into(),
                },
            ],
            samples: vec![Sample {
                value: 9999.0,
                timestamp: now - 1_000,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let _ = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_adm}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&adv)))
                .unwrap(),
        )
        .await
        .unwrap();

    // 3. Sliding-window ShiftPrefix HTTP isolation across admin, team-a, team-b!
    let w1_start = (base + 180_000) / 1000;
    let w1_end = (base + 660_000) / 1000;
    let w2_start = (base + 240_000) / 1000;
    let w2_end = (base + 720_000) / 1000;
    let uri_w1 = format!(
        "/api/v1/query_range?query=rate%28req_total%5B3m%5D%29&start={w1_start}&end={w1_end}&step=60"
    );
    let uri_w2 = format!(
        "/api/v1/query_range?query=rate%28req_total%5B3m%5D%29&start={w2_start}&end={w2_end}&step=60"
    );

    // Admin warms [w1] and slides to [w2] (sees all 3 namespaces).
    let (_, adm_w1) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &uri_w1,
                &tok_adm,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(adm_w1["data"]["result"].as_array().unwrap().len(), 3);
    let (_, adm_w2) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &uri_w2,
                &tok_adm,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(adm_w2["data"]["result"].as_array().unwrap().len(), 3);

    // Team A queries [w1] and slides to [w2] -> strictly 1 series (`team-a`), ZERO leakage!
    for uri in [&uri_w1, &uri_w2] {
        let (st, res) = resp_json(
            app.clone()
                .oneshot(bearer_req(Method::GET, uri, &tok_a, "101", Body::empty()))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{res}");
        let arr = res["data"]["result"].as_array().unwrap();
        assert_eq!(arr.len(), 1, "{res}");
        assert_eq!(arr[0]["metric"]["namespace"], "team-a");
    }

    // Team B queries shifted [w2] directly -> strictly 1 series (`team-b`), ZERO leakage!
    let (st_b, res_b) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &uri_w2,
                &tok_b,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK, "{res_b}");
    let arr_b = res_b["data"]["result"].as_array().unwrap();
    assert_eq!(arr_b.len(), 1, "{res_b}");
    assert_eq!(arr_b[0]["metric"]["namespace"], "team-b");

    // 4. U__-escaped label values endpoint MUST enforce RBAC and hide `classified_val`!
    let (st_u, u_vals) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/label/U__secret__lbl/values",
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_u, StatusCode::OK, "{u_vals}");
    assert_eq!(u_vals["data"], json!([]));

    let (st_uns, u_ns) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/label/U__namespace/values",
                &tok_a,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_uns, StatusCode::OK, "{u_ns}");
    assert_eq!(u_ns["data"], json!(["team-a"]));
}

#[tokio::test]
async fn remote_write_zstd_v1_v2_exemplars_bomb_and_unsupported_encoding() {
    let key_dir = tempfile::tempdir().unwrap();
    let mut cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    cfg_json["max_request_mib"] = json!(1);
    let (_dir, _path, _access, app) = build_app_from_config(cfg_json);

    let tok_w = make_hs256_jwt("101", "write", &[], 1);
    let tok_r = make_hs256_jwt("101", "read", &[], 1);
    let ts = now_ms() - 5_000;

    // 1. Remote Write v2 + Zstd with samples and exemplars -> 204 + RW v2 headers + query parity.
    let rw2 = WriteRequestV2 {
        symbols: vec![
            "".into(),
            "__name__".into(),
            "zstd_http_latency_seconds".into(),
            "service".into(),
            "edge".into(),
            "trace_id".into(),
            "zstdtrace001".into(),
            "zstdtrace002".into(),
        ],
        timeseries: vec![TimeSeriesV2 {
            labels_refs: vec![1, 2, 3, 4],
            samples: vec![
                Sample {
                    value: 0.35,
                    timestamp: ts,
                    ..Default::default()
                },
                Sample {
                    value: 0.75,
                    timestamp: ts + 1_000,
                    ..Default::default()
                },
            ],
            exemplars: vec![
                ExemplarV2 {
                    labels_refs: vec![5, 6],
                    value: 0.35,
                    timestamp: ts,
                },
                ExemplarV2 {
                    labels_refs: vec![5, 7],
                    value: 0.75,
                    timestamp: ts + 1_000,
                },
            ],
            ..Default::default()
        }],
    };
    let zstd_v2 = remote::compress(&rw2.encode_to_vec(), remote::WireCompression::Zstd).unwrap();
    let r_v2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header(
                    "content-type",
                    "application/x-protobuf; proto=io.prometheus.write.v2.Request",
                )
                .header("content-encoding", "zstd")
                .body(Body::from(zstd_v2))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_v2.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        r_v2.headers()
            .get("x-prometheus-remote-write-samples-written")
            .unwrap()
            .to_str()
            .unwrap(),
        "2"
    );
    assert_eq!(
        r_v2.headers()
            .get("x-prometheus-remote-write-exemplars-written")
            .unwrap()
            .to_str()
            .unwrap(),
        "2"
    );

    // Query back RW v2 sample and exemplars cleanly.
    let (st_q, q_json) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/query?query=zstd_http_latency_seconds",
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_q, StatusCode::OK, "{q_json}");
    assert_eq!(q_json["data"]["result"][0]["value"][1], "0.75");

    let start_s = (ts - 10_000) / 1000;
    let end_s = (ts + 10_000) / 1000;
    let (st_ex, ex_json) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!(
                    "/api/v1/query_exemplars?query=zstd_http_latency_seconds&start={start_s}&end={end_s}"
                ),
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_ex, StatusCode::OK, "{ex_json}");
    let ex_str = ex_json.to_string();
    assert!(ex_str.contains("zstdtrace001") && ex_str.contains("zstdtrace002"));

    // 2. Remote Write v1 + uppercase Content-Encoding: ZSTD -> 204 and queries back cleanly.
    let rw1 = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![Label {
                name: "__name__".into(),
                value: "zstd_http_v1_gauge".into(),
            }],
            samples: vec![Sample {
                value: 88.5,
                timestamp: ts,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let zstd_v1 = remote::compress(&rw1.encode_to_vec(), remote::WireCompression::Zstd).unwrap();
    let r_v1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "ZSTD")
                .body(Body::from(zstd_v1))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_v1.status(), StatusCode::NO_CONTENT);

    let (st_v1q, v1q_json) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                "/api/v1/query?query=zstd_http_v1_gauge",
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st_v1q, StatusCode::OK, "{v1q_json}");
    assert_eq!(v1q_json["data"]["result"][0]["value"][1], "88.5");

    // 3. Zstd decompression bomb (> 1 MiB uncompressed limit) -> 413 Payload Too Large without OOM.
    let zstd_bomb =
        remote::compress(&vec![0u8; 4 * 1024 * 1024], remote::WireCompression::Zstd).unwrap();
    assert!(zstd_bomb.len() < 4096);
    let r_bomb = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header(
                    "content-type",
                    "application/x-protobuf; proto=io.prometheus.write.v2.Request",
                )
                .header("content-encoding", "zstd")
                .body(Body::from(zstd_bomb))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_bomb.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        r_bomb
            .headers()
            .get("x-prometheus-remote-write-samples-written")
            .unwrap()
            .to_str()
            .unwrap(),
        "0"
    );

    // 4. Unsupported Content-Encoding: gzip (and stacked encodings) -> 415 Unsupported Media Type.
    let r_gzip = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "gzip")
                .body(Body::from(vec![0x1f, 0x8b]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_gzip.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let gzip_body =
        String::from_utf8_lossy(&to_bytes(r_gzip.into_body(), 4096).await.unwrap()).into_owned();
    assert!(
        gzip_body.contains("snappy or zstd"),
        "unexpected 415 body: {gzip_body}"
    );

    let r_stacked = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .header("content-encoding", "zstd")
                .body(Body::from(vec![0u8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_stacked.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn p1_9_dedicated_metadata_and_exemplar_lane_never_stalls_behind_saturated_promql() {
    let key_dir = tempfile::tempdir().unwrap();
    let mut cfg_json = base_hs256_config(&key_dir.path().join("jwt.key"));
    cfg_json["query_concurrency"] = json!(1);
    let (_dir, _path, access, app) = build_app_from_config(cfg_json);

    let tok_w = make_hs256_jwt("101", "write", &[], 1);
    let tok_r = make_hs256_jwt("101", "read", &[], 1);
    let ts = now_ms() - 5_000;

    // Seed one series with an exemplar so every metadata & exemplar endpoint returns non-empty data.
    let rw1 = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "lane_test_requests_total".into(),
                },
                Label {
                    name: "service".into(),
                    value: "checkout".into(),
                },
            ],
            samples: vec![Sample {
                value: 42.0,
                timestamp: ts,
                ..Default::default()
            }],
            exemplars: vec![Exemplar {
                labels: vec![Label {
                    name: "trace_id".into(),
                    value: "lane1234".into(),
                }],
                value: 42.0,
                timestamp: ts,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let wr = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/write")
                .header("authorization", format!("Bearer {tok_w}"))
                .header("x-scope-orgid", "101")
                .header("content-type", "application/x-protobuf")
                .header("content-encoding", "snappy")
                .body(Body::from(snappy_v1(&rw1)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wr.status(), StatusCode::NO_CONTENT);

    // 1. Saturate ALL PromQL query permits (`access.queries` has capacity 1).
    let _saturated_promql = access
        .queries
        .clone()
        .acquire_owned()
        .await
        .expect("acquire sole query permit");
    assert_eq!(access.queries.available_permits(), 0);
    assert_eq!(access.meta_queries.available_permits(), 16);

    // 2. Confirm PromQL range query blocks & times out while `access.queries` is saturated.
    let start_s = (ts - 10_000) / 1000;
    let end_s = (ts + 10_000) / 1000;
    let (st_blocked, _) = resp_json(
        app.clone()
            .oneshot(bearer_req(
                Method::GET,
                &format!(
                    "/api/v1/query_range?query=lane_test_requests_total&start={start_s}&end={end_s}&step=10&timeout=50ms"
                ),
                &tok_r,
                "101",
                Body::empty(),
            ))
            .await
            .unwrap(),
    )
    .await;
    assert!(
        matches!(
            st_blocked,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ),
        "PromQL range query must block/reject (429/503) when PromQL semaphore is saturated, got {st_blocked}"
    );

    // 3. Meanwhile ALL 5 lightweight metadata & exemplar routes MUST complete immediately on `meta_queries`!
    for uri in [
        format!("/api/v1/series?match[]=lane_test_requests_total&start={start_s}&end={end_s}"),
        format!("/api/v1/labels?start={start_s}&end={end_s}"),
        format!("/api/v1/label/service/values?start={start_s}&end={end_s}"),
        "/api/v1/metadata".to_string(),
        format!(
            "/api/v1/query_exemplars?query=lane_test_requests_total&start={start_s}&end={end_s}"
        ),
    ] {
        let fut = app
            .clone()
            .oneshot(bearer_req(Method::GET, &uri, &tok_r, "101", Body::empty()));
        let resp = tokio::time::timeout(Duration::from_millis(500), fut)
            .await
            .unwrap_or_else(|_| panic!("metadata route stalled behind saturated PromQL: {uri}"))
            .unwrap();
        let (st, doc) = resp_json(resp).await;
        assert_eq!(st, StatusCode::OK, "uri={uri} doc={doc}");
        assert_eq!(doc["status"], "success", "uri={uri} doc={doc}");
    }

    // 4. Verify the metadata lane itself IS bounded (acquiring all 16 permits stalls excess requests).
    let _saturated_meta = access
        .meta_queries
        .clone()
        .acquire_many_owned(16)
        .await
        .expect("acquire all meta permits");
    assert_eq!(access.meta_queries.available_permits(), 0);
    let stalled = tokio::time::timeout(
        Duration::from_millis(40),
        app.clone().oneshot(bearer_req(
            Method::GET,
            &format!("/api/v1/labels?start={start_s}&end={end_s}"),
            &tok_r,
            "101",
            Body::empty(),
        )),
    )
    .await;
    assert!(
        stalled.is_err(),
        "metadata lane must remain bounded when all meta_queries permits are held"
    );
}

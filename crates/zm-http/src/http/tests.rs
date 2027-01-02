use super::{
    access::{Access, Backend},
    api::Params,
    promql_api::{
        format_expr, normalize_label_name, parse_http_timestamp, translate_ast, unescape_label_name,
    },
    queries::{Running, Tracker},
    *,
};
use crate::{
    codec::sha256,
    config::Config,
    tenant::{NodeResources, local::Local},
    wire::{Label, Sample, TimeSeries, WriteRequest},
};
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use flate2::{Compression, write::GzEncoder};
use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::{AnyValue, KeyValue, any_value},
    metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    },
};
use prost::Message;
use serde_json::{Value, json};
use std::io::Write;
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

fn make_jwt(tenant: &str, scope: &str, epoch: u64) -> String {
    let exp = (now_ms() / 1000) as u64 + 3600;
    let header = b64url(br#"{"alg":"HS256","typ":"JWT"}"#);
    let claims = json!({
        "iss": "test-issuer",
        "aud": "zerometrics",
        "exp": exp,
        "sub": "unit-tester",
        "tenant": tenant,
        "auth_epoch": epoch,
        "scope": scope,
    });
    let payload = b64url(claims.to_string().as_bytes());
    let signing_input = format!("{header}.{payload}");
    let sig = b64url(&hmac_sha256(TEST_HMAC_KEY, signing_input.as_bytes()));
    format!("{signing_input}.{sig}")
}

fn test_router(max_request_mib: usize) -> (tempfile::TempDir, Router) {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("test.issuer");
    std::fs::write(&key_path, TEST_HMAC_KEY).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let cfg_json = json!({
        "cluster_id": "test-http",
        "data_dir": dir.path().join("data"),
        "max_request_mib": max_request_mib,
        "auth": {
            "issuer": "test-issuer",
            "audience": "zerometrics",
            "key_ref": key_path,
        },
        "tenants": [
            {"id": "101", "name": "alpha"}
        ]
    });
    let cfg_path = dir.path().join("config.json");
    std::fs::write(&cfg_path, cfg_json.to_string()).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    cfg.validate().unwrap();
    cfg.platform.validate(&cfg.cluster_id, &cfg).unwrap();
    let access = Access::new(Backend::Local(Local::open(cfg).unwrap())).unwrap();
    let app = access.routes(local_routes(), true);
    (dir, app)
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = to_bytes(resp.into_body(), 16 << 20).await.unwrap().to_vec();
    (status, headers, body)
}

fn authed_req(method: Method, uri: &str, scope: &str, body: Body) -> Request<Body> {
    let token = make_jwt("101", scope, 1);
    Request::builder()
        .method(method)
        .uri(uri)
        .header("x-scope-orgid", "101")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(body)
        .unwrap()
}

#[test]
fn timestamp_and_label_unescaping_match_prometheus_3_17() {
    // Float precision & rounding
    assert_eq!(
        parse_http_timestamp("1700000000.1234").unwrap(),
        1_700_000_000_123
    );
    assert_eq!(
        parse_http_timestamp("1700000000.1236").unwrap(),
        1_700_000_000_124
    );
    assert_eq!(parse_http_timestamp("-0.5").unwrap(), -500);
    // RFC3339Nano
    assert_eq!(
        parse_http_timestamp("2024-01-01T00:00:00.250Z").unwrap(),
        1_704_067_200_250
    );
    // Prometheus MinTime / MaxTime formatted boundaries
    assert_eq!(
        parse_http_timestamp("-292273086-05-16T16:47:06Z").unwrap(),
        -9_223_309_901_257_974_000
    );
    assert_eq!(
        parse_http_timestamp("292277025-08-18T07:12:54.999999999Z").unwrap(),
        9_223_309_901_257_974_999
    );
    // Reject non-finite, overflow, and garbage
    for bad in ["", "NaN", "Inf", "-Inf", "1e20", "not-a-time"] {
        assert!(
            parse_http_timestamp(bad).is_err(),
            "expected err for {bad:?}"
        );
    }

    // UTF-8 ValueEncodingEscaping unescaping
    assert_eq!(unescape_label_name("job"), "job");
    assert_eq!(unescape_label_name("U__my_2e_label"), "my.label");
    assert_eq!(unescape_label_name("U__a__b"), "a_b");
    assert_eq!(unescape_label_name("U___533a_"), "区");
    assert_eq!(unescape_label_name("U___1f600_"), "😀");
    // Malformed escapes returned unchanged (matching Prometheus)
    assert_eq!(unescape_label_name("U__bad_zz_"), "U__bad_zz_");
    assert_eq!(unescape_label_name("U__unclosed_2e"), "U__unclosed_2e");
    assert!(normalize_label_name("").is_err());
}

#[test]
fn params_handle_empty_values_and_post_precedence() {
    let p = Params::parse(
        Some("query=from_get&start=&end=&limit=&metric=".into()),
        Bytes::from_static(b"query=from_post"),
    );
    assert_eq!(p.get("query"), Some("from_post"));
    assert_eq!(p.at("start", i64::MIN).unwrap(), i64::MIN);
    assert_eq!(p.at("end", i64::MAX).unwrap(), i64::MAX);
    assert_eq!(p.limit().unwrap(), 0);

    let neg = Params::parse(Some("limit=-5".into()), Bytes::new());
    assert!(neg.limit().is_err());
}

#[test]
fn format_and_parse_query_roundtrip_all_ast_shapes() {
    let queries = [
        "1 + 2 * 3",
        r#"sum by (job, "my.label") (rate(http_requests_total{job="api", code=~"2.."}[5m] offset -1m))"#,
        r#"topk(5, avg without (instance) ({"metric.utf8", "k.1"="v"} @ start()))"#,
        r#"rate(up[5m:1m] @ 1700000000) / on (job) group_left (env) up"#,
        r#"-(up == bool 1)"#,
        r#"vector(1) or up"#,
        r#"scalar(up) + 1"#,
        r#"label_replace(up, "dst", "$1", "src", "(.*)")"#,
        r#"{__name__="", job="a"}"#,
        r#"a / ignoring () group_left b"#,
        r#"(-2) ^ 2"#,
        r#"(+Inf) ^ 2"#,
        r#"(-Inf) ^ 2"#,
        r#"+Inf"#,
        r#"-Inf"#,
    ];
    for q in queries {
        let parsed = zm_promql::parse_expr(q).unwrap();
        let formatted = format_expr(&parsed);
        let reparsed = zm_promql::parse_expr(&formatted)
            .unwrap_or_else(|e| panic!("reparse failed for {formatted:?}: {e}"));
        assert_eq!(
            format_expr(&reparsed),
            formatted,
            "idempotent format for {q}"
        );
        let ast = translate_ast(&parsed);
        assert!(
            ast.is_object() && ast["type"].is_string(),
            "ast for {q}: {ast}"
        );
    }

    // Specific Prometheus 3.17.0 parity assertions
    let empty_name = zm_promql::parse_expr(r#"{__name__="", job="a"}"#).unwrap();
    assert!(format_expr(&empty_name).contains(r#"__name__="""#));

    let ign_gl = zm_promql::parse_expr("a / ignoring () group_left b").unwrap();
    let ign_gl_str = format_expr(&ign_gl);
    assert!(
        ign_gl_str.contains("ignoring () group_left ()"),
        "{ign_gl_str}"
    );
    assert!(zm_promql::parse_expr(&ign_gl_str).is_ok());

    let at_ts = zm_promql::parse_expr("up @ 1700000000").unwrap();
    assert_eq!(format_expr(&at_ts), "up @ 1700000000.000");

    // Binary ^ with signed NumberLiteral / Unary LHS parenthesizes the base
    for (lhs, expected) in [
        (zm_promql::ast::Expr::NumberLiteral(-2.0, 0), "(-2) ^ 2"),
        (
            zm_promql::ast::Expr::NumberLiteral(f64::INFINITY, 0),
            "(+Inf) ^ 2",
        ),
    ] {
        let pow = zm_promql::ast::Expr::Binary {
            op: zm_promql::ast::BinOp::Pow,
            lhs: Box::new(lhs),
            rhs: Box::new(zm_promql::ast::Expr::NumberLiteral(2.0, 0)),
            matching: None,
            return_bool: false,
            pos: 0,
        };
        assert_eq!(format_expr(&pow), expected);
    }

    // Dynamic duration min_of / max_of formatting and AST translation
    let dyn_ms = zm_promql::ast::Expr::MatrixSelector(zm_promql::ast::MatrixSelector {
        vector: zm_promql::ast::VectorSelector {
            name: "up".into(),
            matchers: vec![],
            pos: 0,
            offset_ms: 0,
            offset_expr: None,
            has_offset: false,
            timestamp_ms: None,
            start_or_end: None,
            anchored: false,
            smoothed: false,
        },
        range_ms: 0,
        range_expr: Some(zm_promql::ast::DurationExpr::Dynamic(Box::new(
            zm_promql::ast::DurNode::MinOf(vec![
                zm_promql::ast::DurNode::Step,
                zm_promql::ast::DurNode::MaxOf(vec![
                    zm_promql::ast::DurNode::Range,
                    zm_promql::ast::DurNode::ConstSecs(60.0),
                ]),
            ]),
        ))),
        has_duration_expr: true,
    });
    assert_eq!(
        format_expr(&dyn_ms),
        "up[min_of(step(), max_of(range(), 1m))]"
    );
    let dyn_ast = translate_ast(&dyn_ms);
    assert_eq!(dyn_ast["rangeExpr"]["type"], "durationExpr");
    assert_eq!(dyn_ast["rangeExpr"]["op"], "min_of");
    assert_eq!(dyn_ast["rangeExpr"]["lhs"]["type"], "durationExpr");
    assert_eq!(dyn_ast["rangeExpr"]["lhs"]["op"], "step");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["type"], "durationExpr");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["op"], "max_of");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["lhs"]["type"], "durationExpr");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["lhs"]["op"], "range");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["rhs"]["type"], "numberLiteral");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["rhs"]["val"], "60");
    assert_eq!(dyn_ast["rangeExpr"]["rhs"]["rhs"]["duration"], true);

    // Fixed-format floats ('f') for /format_query and /parse_query
    for (input, expected) in [("1e-7", "0.0000001"), ("1e21", "1000000000000000000000")] {
        let e = zm_promql::parse_expr(input).unwrap();
        assert_eq!(format_expr(&e), expected);
        assert_eq!(translate_ast(&e)["val"], expected);
    }

    // Zero offset is omitted on vector/matrix selectors
    assert_eq!(
        format_expr(&zm_promql::parse_expr("m offset 0s").unwrap()),
        "m"
    );
    assert_eq!(
        format_expr(&zm_promql::parse_expr("m[5m] offset 0s").unwrap()),
        "m[5m]"
    );

    // Non-vector-vector binary expressions omit matching clause and emit matching: null
    for (expr_str, expected_fmt) in [
        ("1 + on() 2", "1 + 2"),
        ("1 + ignoring() group_left 2", "1 + 2"),
        ("a + on() 2", "a + 2"),
        ("a + ignoring() group_left 2", "a + 2"),
    ] {
        let e = zm_promql::parse_expr(expr_str).unwrap();
        assert_eq!(format_expr(&e), expected_fmt, "format {expr_str}");
        assert!(
            translate_ast(&e)["matching"].is_null(),
            "matching must be null for {expr_str}"
        );
    }

    // Parsed DurationExpr cases: m[range()], m[max_of(1m, step())], m[1m + step()], m offset (step())
    for (q, expected_fmt, expected_op) in [
        ("m[range()]", "m[range()]", "range"),
        ("m[max_of(1m, step())]", "m[max_of(1m, step())]", "max_of"),
        ("m[1m + step()]", "m[1m + step()]", "+"),
        ("m[1m - (2m - step())]", "m[1m - (2m - step())]", "-"),
        ("m offset (step())", "m offset step()", "step"),
        ("m offset (-step())", "m offset -step()", "-"),
        ("m offset (1m + step())", "m offset (1m + step())", "+"),
    ] {
        let parsed = zm_promql::parse_expr(q).unwrap();
        let formatted = format_expr(&parsed);
        assert_eq!(formatted, expected_fmt, "format {q}");
        let reparsed = zm_promql::parse_expr(&formatted)
            .unwrap_or_else(|e| panic!("reparse failed for {formatted:?}: {e}"));
        assert_eq!(format_expr(&reparsed), formatted, "idempotent {q}");
        let ast = translate_ast(&parsed);
        let dur = if ast["rangeExpr"].is_object() {
            &ast["rangeExpr"]
        } else {
            &ast["offsetExpr"]
        };
        assert_eq!(dur["type"], "durationExpr", "q={q}: {ast}");
        assert_eq!(dur["op"], expected_op, "q={q}: {ast}");
    }

    // AST matching: vector-vector gets one-to-one (many-to-many for set ops), vector-scalar gets null
    let vv = translate_ast(&zm_promql::parse_expr("up + up").unwrap());
    assert_eq!(vv["matching"]["card"], "one-to-one");
    let vset = translate_ast(&zm_promql::parse_expr("up or up").unwrap());
    assert_eq!(vset["matching"]["card"], "many-to-many");
    let vs = translate_ast(&zm_promql::parse_expr("up + 1").unwrap());
    assert!(vs["matching"].is_null());
}

#[test]
fn query_tracker_respects_zero_history_cap() {
    let tracker = Arc::new(parking_lot::Mutex::new(Tracker::default()));
    let limits = NodeResources {
        query_history: 0,
        slow_query_ms: 0,
        ..Default::default()
    };
    {
        let mut r = Running::new(tracker.clone(), "standalone", [1; 16], "instant", &limits);
        let _ = r.profile();
        r.status = Some(200);
        r.outcome = "finished";
    }
    let report = tracker.lock().report(None, &limits);
    assert_eq!(report["completedCount"], 1);
    assert_eq!(report["slowCount"], 1);
    assert_eq!(report["slow"].as_array().unwrap().len(), 0);
    assert_eq!(report["recent"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn http_api_v1_auth_decompression_bombs_and_endpoints() {
    let (_dir, app) = test_router(1);

    // Health and readiness probes require no auth
    let (code, _, _) = send(
        &app,
        Request::get("/-/healthy").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (code, _, _) = send(&app, Request::get("/-/ready").body(Body::empty()).unwrap()).await;
    assert_eq!(code, StatusCode::OK);

    // Missing auth -> 401; wrong scope -> 403
    let (code, _, _) = send(
        &app,
        Request::get("/api/v1/query?query=1")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    let (code, _, _) = send(
        &app,
        authed_req(Method::POST, "/api/v1/write", "read", Body::empty()),
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);

    // /api/v1/format_query and /api/v1/parse_query (GET + POST + invalid syntax)
    let (code, _, body) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/format_query?query=sum%28rate%28up%5B5m%5D%29%29",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["status"], "success");
    assert_eq!(doc["data"], "sum(rate(up[5m]))");

    let mut post_parse = authed_req(
        Method::POST,
        "/api/v1/parse_query",
        "read",
        Body::from("query=up%7Bjob%3D%22api%22%7D+%2B+1"),
    );
    post_parse.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    let (code, _, body) = send(&app, post_parse).await;
    assert_eq!(code, StatusCode::OK);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["status"], "success");
    assert_eq!(doc["data"]["type"], "binaryExpr");
    assert_eq!(doc["data"]["op"], "+");

    let (code, _, body) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/format_query?query=sum(",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["status"], "error");
    assert_eq!(doc["errorType"], "bad_data");

    // Snappy decompression bomb (> 1 MiB uncompressed limit) must be rejected with 413
    let huge_zeros = vec![0u8; 2 * 1024 * 1024];
    let snappy_bomb = snap::raw::Encoder::new().compress_vec(&huge_zeros).unwrap();
    assert!(snappy_bomb.len() < 256 * 1024);
    let mut bomb_req = authed_req(
        Method::POST,
        "/api/v1/write",
        "write",
        Body::from(snappy_bomb),
    );
    bomb_req.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-protobuf"),
    );
    bomb_req.headers_mut().insert(
        header::CONTENT_ENCODING,
        header::HeaderValue::from_static("snappy"),
    );
    let (code, _, _) = send(&app, bomb_req).await;
    assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);

    // Gzip decompression bomb on OTLP /v1/metrics (> 1 MiB uncompressed limit) must be rejected with 400
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(&huge_zeros).unwrap();
    let gzip_bomb = gz.finish().unwrap();
    assert!(gzip_bomb.len() < 16 * 1024);
    let mut otlp_bomb = authed_req(Method::POST, "/v1/metrics", "write", Body::from(gzip_bomb));
    otlp_bomb.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-protobuf"),
    );
    otlp_bomb.headers_mut().insert(
        header::CONTENT_ENCODING,
        header::HeaderValue::from_static("GZIP"),
    );
    let (code, _, _) = send(&app, otlp_bomb).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);

    // Valid Remote Write v1 with UTF-8 label name, then query via U__-escaped /label/{name}/values
    let ts = now_ms();
    let rw = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "http_probe".into(),
                },
                Label {
                    name: "my.label".into(),
                    value: "hello".into(),
                },
            ],
            samples: vec![Sample {
                value: 42.0,
                timestamp: ts,
                start_timestamp: 0,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&rw.encode_to_vec())
        .unwrap();
    let mut write_req = authed_req(
        Method::POST,
        "/api/v1/write",
        "write",
        Body::from(compressed),
    );
    write_req.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-protobuf"),
    );
    write_req.headers_mut().insert(
        header::CONTENT_ENCODING,
        header::HeaderValue::from_static("snappy"),
    );
    let (code, _, _) = send(&app, write_req).await;
    assert_eq!(code, StatusCode::NO_CONTENT);

    // Query U__-escaped label values with empty start/end/limit
    let (code, _, body) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/label/U__my_2e_label/values?start=&end=&limit=",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["data"], json!(["hello"]));

    // Valid OTLP HTTP request with uppercase Content-Encoding: GZIP
    let otlp_req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: "otlp_gauge".into(),
                    description: String::new(),
                    unit: String::new(),
                    metadata: vec![],
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![KeyValue {
                                key: "env".into(),
                                value: Some(AnyValue {
                                    value: Some(any_value::Value::StringValue("prod".into())),
                                }),
                                ..Default::default()
                            }],
                            start_time_unix_nano: 0,
                            time_unix_nano: (ts as u64) * 1_000_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(number_data_point::Value::AsDouble(7.5)),
                        }],
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&otlp_req.encode_to_vec()).unwrap();
    let mut otlp_http = authed_req(
        Method::POST,
        "/v1/metrics",
        "write",
        Body::from(gz.finish().unwrap()),
    );
    otlp_http.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-protobuf"),
    );
    otlp_http.headers_mut().insert(
        header::CONTENT_ENCODING,
        header::HeaderValue::from_static("GZIP"),
    );
    let (code, _, _) = send(&app, otlp_http).await;
    assert_eq!(code, StatusCode::OK);

    // Verify /api/v1/query returns the written sample and /api/v1/query_range rejects bad step
    let (code, _, body) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/query?query=http_probe",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["data"]["result"][0]["value"][1], "42");

    let (code, _, body) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/query_range?query=http_probe&start=100&end=200&step=0",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let doc: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(doc["status"], "error");
    assert_eq!(doc["errorType"], "bad_data");

    // Verify metadata with empty metric= and invalid limit_per_metric
    let (code, _, _) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/metadata?metric=",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let (code, _, _) = send(
        &app,
        authed_req(
            Method::GET,
            "/api/v1/metadata?limit_per_metric=abc",
            "read",
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);

    // Verify Remote Read rejects wrong Content-Type with 415
    let (code, _, _) = send(
        &app,
        authed_req(Method::POST, "/api/v1/read", "read", Body::from("bad")),
    )
    .await;
    assert_eq!(code, StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Verify /metrics renders valid Prometheus text for platform scope
    let (code, _, body) = send(
        &app,
        authed_req(Method::GET, "/metrics", "platform", Body::empty()),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let text = String::from_utf8(body).unwrap();
    assert!(text.contains("zerometrics_up 1"));
    assert!(text.contains("zerometrics_samples_inserted_total "));
}

fn authed_tenant_req(
    tenant: &str,
    method: Method,
    uri: &str,
    scope: &str,
    body: Body,
) -> Request<Body> {
    let token = make_jwt(tenant, scope, 1);
    Request::builder()
        .method(method)
        .uri(uri)
        .header("x-scope-orgid", tenant)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(body)
        .unwrap()
}

fn open_access(cfg_json: Value) -> (tempfile::TempDir, Arc<Access>) {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("test.issuer");
    std::fs::write(&key_path, TEST_HMAC_KEY).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let mut cfg_json = cfg_json;
    cfg_json["data_dir"] = json!(dir.path().join("data"));
    cfg_json["auth"] = json!({
        "issuer": "test-issuer",
        "audience": "zerometrics",
        "key_ref": key_path,
    });
    let cfg_path = dir.path().join("config.json");
    std::fs::write(&cfg_path, cfg_json.to_string()).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    cfg.validate().unwrap();
    cfg.platform.validate(&cfg.cluster_id, &cfg).unwrap();
    let access = Access::new(Backend::Local(Local::open(cfg).unwrap())).unwrap();
    (dir, access)
}

fn make_otlp_req(
    metric: &str,
    attrs: &[(&str, &str)],
    ts_ms: i64,
    val: f64,
) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: metric.into(),
                    description: String::new(),
                    unit: String::new(),
                    metadata: vec![],
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: attrs
                                .iter()
                                .map(|(k, v)| KeyValue {
                                    key: (*k).into(),
                                    value: Some(AnyValue {
                                        value: Some(any_value::Value::StringValue((*v).into())),
                                    }),
                                    ..Default::default()
                                })
                                .collect(),
                            start_time_unix_nano: 0,
                            time_unix_nano: (ts_ms as u64) * 1_000_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(number_data_point::Value::AsDouble(val)),
                        }],
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn grpc_frame(msg: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + msg.len());
    out.push(0);
    out.extend_from_slice(&(msg.len() as u32).to_be_bytes());
    out.extend_from_slice(msg);
    out
}

#[test]
fn prop_format_info_keys_matches_reference_json_byte_for_byte() {
    use crate::model::{self, Batch, Labels};
    use std::collections::{BTreeMap, BTreeSet};

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let alphabet = [
        "alpha",
        "beta",
        "job",
        "instance",
        "my.utf8.label",
        "quote\"here",
        "back\\slash",
        "ctrl\n\r\t\x00\x1fend",
        "区😀é",
        "long_clean_ascii_identifier_for_simd_fast_path_0123456789",
        "long_escaped_\"value\"_after_thirty_two_ascii_bytes_0123456789",
        "",
    ];

    zm_core::prop::check(
        "format_info_keys_json_parity",
        64,
        |r| {
            let kind = r.next_usize(3);
            let limit = [0, 1, 2, 5, 32][r.next_usize(5)];
            let n_series = r.next_usize(18);
            let mut series = Vec::with_capacity(n_series);
            for _ in 0..n_series {
                let n_lbls = r.next_usize(5);
                let mut pairs = Vec::with_capacity(n_lbls + 1);
                let m = alphabet[r.next_usize(alphabet.len() - 1)].to_string();
                pairs.push(("__name__".to_string(), m));
                for _ in 0..n_lbls {
                    let k = alphabet[r.next_usize(alphabet.len() - 1)].to_string();
                    let v = alphabet[r.next_usize(alphabet.len())].to_string();
                    if !k.is_empty() && k != "__name__" {
                        pairs.push((k, v));
                    }
                }
                series.push(pairs);
                if r.bool() && !series.is_empty() {
                    let base = &series[r.next_usize(series.len())];
                    if r.bool() && base.len() > 1 {
                        let cut = 1 + r.next_usize(base.len() - 1);
                        series.push(base[..cut].to_vec());
                    } else {
                        series.push(base.clone());
                    }
                }
            }
            let n_der = r.next_usize(4);
            let derived: Vec<String> = (0..n_der)
                .map(|_| alphabet[r.next_usize(alphabet.len() - 1)].to_string())
                .collect();
            let val_lbl = if r.bool() {
                "__name__".to_string()
            } else {
                alphabet[r.next_usize(alphabet.len() - 1)].to_string()
            };
            (kind, limit, series, derived, val_lbl)
        },
        |(kind, limit, series, derived, val_lbl)| {
            let mut out = Vec::new();
            if series.len() > 1 {
                out.push((
                    *kind,
                    *limit,
                    series[..series.len() / 2].to_vec(),
                    derived.clone(),
                    val_lbl.clone(),
                ));
            }
            if !derived.is_empty() {
                out.push((*kind, *limit, series.clone(), vec![], val_lbl.clone()));
            }
            if *limit != 0 {
                out.push((*kind, 0, series.clone(), derived.clone(), val_lbl.clone()));
            }
            out
        },
        |(kind_idx, limit, series, derived, val_lbl)| -> Result<(), String> {
            let mut batch = Batch::default();
            let mut key_refs = Vec::new();
            for pairs in series {
                let mut ls: Labels<'_> = pairs
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                if let Ok(id) = batch.key(&mut ls) {
                    key_refs.push(id);
                }
            }
            let raw_keys: Vec<&[u8]> = key_refs.iter().map(|&id| batch.key_bytes(id)).collect();
            let kind = match kind_idx {
                0 => api::Info::Series,
                1 => api::Info::Names,
                _ => api::Info::Values(val_lbl.clone()),
            };
            let resp = api::format_info_keys(
                &kind,
                *limit,
                derived.clone(),
                raw_keys.iter().copied(),
                None,
            )
            .map_err(|e| e.to_string())?;
            let actual = rt
                .block_on(to_bytes(resp.into_body(), 16 << 20))
                .map_err(|e| e.to_string())?
                .to_vec();

            let expected = match &kind {
                api::Info::Series => {
                    let mut set: BTreeSet<BTreeMap<String, String>> = BTreeSet::new();
                    for k in &raw_keys {
                        let m: BTreeMap<String, String> = model::labels(k)
                            .map(|(a, b)| (a.to_string(), b.to_string()))
                            .collect();
                        set.insert(m);
                    }
                    let data: Vec<_> = if *limit == 0 {
                        set.into_iter().collect()
                    } else {
                        set.into_iter().take(*limit).collect()
                    };
                    serde_json::to_vec(&OkEnv {
                        status: "success",
                        data,
                    })
                    .unwrap()
                }
                api::Info::Names => {
                    let mut set: BTreeSet<String> = BTreeSet::new();
                    for k in &raw_keys {
                        for (n, _) in model::labels(k) {
                            set.insert(n.to_string());
                        }
                    }
                    let data: Vec<_> = if *limit == 0 {
                        set.into_iter().collect()
                    } else {
                        set.into_iter().take(*limit).collect()
                    };
                    serde_json::to_vec(&OkEnv {
                        status: "success",
                        data,
                    })
                    .unwrap()
                }
                api::Info::Values(name) => {
                    let mut set: BTreeSet<String> = BTreeSet::new();
                    if name == model::NAME {
                        set.extend(derived.iter().cloned());
                    }
                    for k in &raw_keys {
                        let v = model::label(k, name);
                        if !v.is_empty() {
                            set.insert(v.to_string());
                        }
                    }
                    let data: Vec<_> = if *limit == 0 {
                        set.into_iter().collect()
                    } else {
                        set.into_iter().take(*limit).collect()
                    };
                    serde_json::to_vec(&OkEnv {
                        status: "success",
                        data,
                    })
                    .unwrap()
                }
            };
            if actual != expected {
                return Err(format!(
                    "JSON mismatch (kind={kind_idx}, limit={limit}):\nactual:   {}\nexpected: {}",
                    String::from_utf8_lossy(&actual),
                    String::from_utf8_lossy(&expected)
                ));
            }
            if *kind_idx == 0 {
                let mut uniq: BTreeSet<&[u8]> = raw_keys.iter().copied().collect();
                if uniq.len() > 1 {
                    let cap = uniq.len() - 1;
                    let _ = uniq.pop_first();
                    if api::format_info_keys(
                        &kind,
                        *limit,
                        std::iter::empty(),
                        raw_keys.iter().copied(),
                        Some(cap),
                    )
                    .is_ok()
                    {
                        return Err("expected series selection limit error".into());
                    }
                }
            }
            Ok(())
        },
    );

    // Also verify the >= 4096 parallel sort/encode path byte-for-byte with duplicates & escapes
    let mut big_batch = Batch::default();
    let mut big_ids = Vec::with_capacity(4200);
    for i in 0..4200usize {
        let idx = i % 4120; // inject 80 duplicates across chunk boundaries
        let m = format!("m_{}", idx % 17);
        let v = if idx % 97 == 0 {
            format!("q\"{idx}\\x\n区")
        } else {
            format!("val-{idx:05}")
        };
        let mut ls: Labels<'_> = [("__name__", m.as_str()), ("k", v.as_str())]
            .into_iter()
            .collect();
        big_ids.push(big_batch.key(&mut ls).unwrap());
    }
    let raw_big: Vec<&[u8]> = big_ids.iter().map(|&id| big_batch.key_bytes(id)).collect();
    let resp = api::format_info_keys(
        &api::Info::Series,
        0,
        std::iter::empty(),
        raw_big.iter().copied(),
        None,
    )
    .unwrap();
    let actual = rt.block_on(to_bytes(resp.into_body(), 32 << 20)).unwrap();
    let mut ref_set: BTreeSet<BTreeMap<String, String>> = BTreeSet::new();
    for k in &raw_big {
        ref_set.insert(
            model::labels(k)
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect(),
        );
    }
    let expected = serde_json::to_vec(&OkEnv {
        status: "success",
        data: ref_set.into_iter().collect::<Vec<_>>(),
    })
    .unwrap();
    assert_eq!(actual.as_ref(), expected.as_slice());
}

#[test]
fn prop_metadata_endpoints_enforce_admission_caps_and_cancel() {
    use tokio::sync::Notify;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (_dir, access) = open_access(json!({
        "cluster_id": "test-bug11",
        "max_request_mib": 1,
        "tenants": [
            {"id": "101", "name": "ok", "quotas": {"concurrent_queries": 2, "queued_queries": 2, "query_timeout_ms": 5000, "query_queue_timeout_ms": 200, "query_max_response_bytes": 65536}},
            {"id": "102", "name": "tiny-resp", "quotas": {"concurrent_queries": 2, "queued_queries": 2, "query_timeout_ms": 5000, "query_queue_timeout_ms": 200, "query_max_response_bytes": 20}},
            {"id": "103", "name": "short-timeout", "quotas": {"concurrent_queries": 2, "queued_queries": 2, "query_timeout_ms": 40, "query_queue_timeout_ms": 200}},
            {"id": "104", "name": "small-queue", "quotas": {"concurrent_queries": 1, "queued_queries": 1, "query_timeout_ms": 5000, "query_queue_timeout_ms": 500}},
            {"id": "105", "name": "cancel-me", "quotas": {"concurrent_queries": 2, "queued_queries": 2, "query_timeout_ms": 5000, "query_queue_timeout_ms": 500}}
        ]
    }));
    let real_app = access.routes(local_routes(), true);

    // Seed data + metadata into tenants 101 and 102
    rt.block_on(async {
        let ts = now_ms();
        let rw = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "meta_probe".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: "api-server-long-value".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: ts,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
            metadata: vec![crate::wire::MetricMetadata {
                kind: 2,
                metric_family_name: "meta_probe".into(),
                help: "long metadata description exceeding twenty bytes".into(),
                unit: "1".into(),
            }],
        };
        let body = snap::raw::Encoder::new()
            .compress_vec(&rw.encode_to_vec())
            .unwrap();
        for tid in ["101", "102"] {
            let mut req = authed_tenant_req(
                tid,
                Method::POST,
                "/api/v1/write",
                "write",
                Body::from(body.clone()),
            );
            req.headers_mut().insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/x-protobuf"),
            );
            req.headers_mut().insert(
                header::CONTENT_ENCODING,
                header::HeaderValue::from_static("snappy"),
            );
            let (st, _, _) = send(&real_app, req).await;
            assert_eq!(st, StatusCode::NO_CONTENT);
        }
    });

    let uris = [
        ("/api/v1/series?match[]=meta_probe", "series"),
        ("/api/v1/labels", "labels"),
        ("/api/v1/label/job/values", "label_values"),
        ("/api/v1/metadata", "metadata"),
    ];

    zm_core::prop::check(
        "metadata_admission_caps",
        24,
        |r| (r.next_usize(4), r.next_usize(4)),
        |&(ep, mode)| {
            let mut out = Vec::new();
            if ep > 0 {
                out.push((0, mode));
            }
            if mode > 0 {
                out.push((ep, 0));
            }
            out
        },
        |&(ep, mode)| -> Result<(), String> {
            let (uri, want_kind) = uris[ep];
            rt.block_on(async {
                match mode {
                    // Normal success + x-zerometrics-query-id
                    0 => {
                        let (st, hdrs, _) = send(
                            &real_app,
                            authed_tenant_req("101", Method::GET, uri, "read", Body::empty()),
                        )
                        .await;
                        if st != StatusCode::OK {
                            return Err(format!("{uri}: expected 200, got {st}"));
                        }
                        if !hdrs.contains_key("x-zerometrics-query-id") {
                            return Err(format!("{uri}: missing x-zerometrics-query-id"));
                        }
                    }
                    // query_max_response_bytes cap -> 429
                    1 => {
                        let (st, hdrs, _) = send(
                            &real_app,
                            authed_tenant_req("102", Method::GET, uri, "read", Body::empty()),
                        )
                        .await;
                        if st != StatusCode::TOO_MANY_REQUESTS {
                            return Err(format!(
                                "{uri}: expected 429 for tiny query_max_response_bytes, got {st}"
                            ));
                        }
                        if !hdrs.contains_key("x-zerometrics-query-id") {
                            return Err(format!("{uri}: missing x-zerometrics-query-id on 429"));
                        }
                    }
                    // query_timeout_ms = 40 -> 503 timeout on slow metadata execution
                    2 => {
                        let release = Arc::new(Notify::new());
                        let r1 = release.clone();
                        let slow = move |S(_w): S<queries::Execution>| {
                            let r = r1.clone();
                            async move {
                                r.notified().await;
                                success([(); 0])
                            }
                        };
                        let slow_app = access.routes(
                            Router::new()
                                .route("/api/v1/series", get(slow.clone()))
                                .route("/api/v1/labels", get(slow.clone()))
                                .route("/api/v1/label/{name}/values", get(slow.clone()))
                                .route("/api/v1/metadata", get(slow)),
                            false,
                        );
                        let (st, hdrs, body) = send(
                            &slow_app,
                            authed_tenant_req("103", Method::GET, uri, "read", Body::empty()),
                        )
                        .await;
                        release.notify_waiters();
                        let doc: Value =
                            serde_json::from_slice(&body).map_err(|e| e.to_string())?;
                        if st != StatusCode::SERVICE_UNAVAILABLE || doc["errorType"] != "timeout" {
                            return Err(format!("{uri}: expected 503 timeout, got {st} {doc}"));
                        }
                        if !hdrs.contains_key("x-zerometrics-query-id") {
                            return Err(format!(
                                "{uri}: missing x-zerometrics-query-id on timeout"
                            ));
                        }
                    }
                    // queued_queries cap (429) AND Running cancellation (503 canceled) through real dispatch middleware
                    _ => {
                        let mk_gated = || {
                            let entered = Arc::new(Notify::new());
                            let (rel_tx, rel_rx) = tokio::sync::watch::channel(false);
                            let (e1, r1) = (entered.clone(), rel_rx);
                            let gate = move |S(_w): S<queries::Execution>| {
                                let (e, mut r) = (e1.clone(), r1.clone());
                                async move {
                                    e.notify_one();
                                    let _ = r.wait_for(|&done| done).await;
                                    success([(); 0])
                                }
                            };
                            let router = access.routes(
                                Router::new()
                                    .route("/api/v1/series", get(gate.clone()))
                                    .route("/api/v1/labels", get(gate.clone()))
                                    .route("/api/v1/label/{name}/values", get(gate.clone()))
                                    .route("/api/v1/metadata", get(gate)),
                                false,
                            );
                            (router, entered, rel_tx)
                        };
                        // 1) Saturate lane.pending on tenant 104 (concurrent=1, queued=1 -> 2 pending permits)
                        let (gated, entered, rel_tx) = mk_gated();
                        let g1 = gated.clone();
                        let h1 = tokio::spawn(async move {
                            send(
                                &g1,
                                authed_tenant_req("104", Method::GET, uri, "read", Body::empty()),
                            )
                            .await
                        });
                        entered.notified().await;
                        let g2 = gated.clone();
                        let h2 = tokio::spawn(async move {
                            send(
                                &g2,
                                authed_tenant_req("104", Method::GET, uri, "read", Body::empty()),
                            )
                            .await
                        });
                        for _ in 0..40 {
                            let (_, _, qb) = send(
                                &real_app,
                                authed_tenant_req(
                                    "104",
                                    Method::GET,
                                    "/api/v1/status/queries",
                                    "operate",
                                    Body::empty(),
                                ),
                            )
                            .await;
                            let doc: Value = serde_json::from_slice(&qb).unwrap_or_default();
                            if doc["data"]["activeCount"].as_u64().unwrap_or(0) >= 2 {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        let (st3, hdrs3, _) = send(
                            &gated,
                            authed_tenant_req("104", Method::GET, uri, "read", Body::empty()),
                        )
                        .await;
                        let _ = rel_tx.send(true);
                        let _ = h1.await;
                        let _ = h2.await;
                        if st3 != StatusCode::TOO_MANY_REQUESTS
                            || !hdrs3.contains_key("x-zerometrics-query-id")
                        {
                            return Err(format!(
                                "{uri}: expected 429 on full lane.pending, got {st3}"
                            ));
                        }
                        // 2) Cancel live metadata request on tenant 105 via real /admin/queries/{id}/cancel
                        let (gated2, entered2, rel_tx2) = mk_gated();
                        let g3 = gated2.clone();
                        let h3 = tokio::spawn(async move {
                            send(
                                &g3,
                                authed_tenant_req("105", Method::GET, uri, "read", Body::empty()),
                            )
                            .await
                        });
                        entered2.notified().await;
                        let (st_q, _, qbody) = send(
                            &real_app,
                            authed_tenant_req(
                                "105",
                                Method::GET,
                                "/api/v1/status/queries",
                                "operate",
                                Body::empty(),
                            ),
                        )
                        .await;
                        if st_q != StatusCode::OK {
                            return Err(format!("status/queries failed: {st_q}"));
                        }
                        let qdoc: Value =
                            serde_json::from_slice(&qbody).map_err(|e| e.to_string())?;
                        let active = qdoc["data"]["active"]
                            .as_array()
                            .ok_or("missing active array")?;
                        let entry =
                            active
                                .iter()
                                .find(|v| v["kind"] == want_kind)
                                .ok_or_else(|| {
                                    format!("active query kind={want_kind} not found in {qdoc}")
                                })?;
                        let qid = entry["id"].as_str().ok_or("missing active query id")?;
                        let (st_c, _, _) = send(
                            &real_app,
                            authed_tenant_req(
                                "105",
                                Method::POST,
                                &format!("/api/v1/admin/queries/{qid}/cancel"),
                                "operate",
                                Body::empty(),
                            ),
                        )
                        .await;
                        if st_c != StatusCode::OK {
                            return Err(format!("cancel failed: {st_c}"));
                        }
                        let (st_res, hdrs_res, rbody) = h3.await.map_err(|e| e.to_string())?;
                        let _ = rel_tx2.send(true);
                        let rdoc: Value =
                            serde_json::from_slice(&rbody).map_err(|e| e.to_string())?;
                        if st_res != StatusCode::SERVICE_UNAVAILABLE
                            || rdoc["errorType"] != "canceled"
                        {
                            return Err(format!(
                                "{uri}: expected 503 canceled, got {st_res} {rdoc}"
                            ));
                        }
                        if !hdrs_res.contains_key("x-zerometrics-query-id") {
                            return Err(format!("{uri}: missing x-zerometrics-query-id on cancel"));
                        }
                    }
                }
                Ok(())
            })
        },
    );
}

#[test]
fn prop_otlp_grpc_rejects_unauth_before_body_decode() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (_dir, access) = open_access(json!({
        "cluster_id": "test-bug12a",
        "max_request_mib": 32,
        "tenants": [{"id": "101", "name": "alpha"}]
    }));

    zm_core::prop::check(
        "otlp_grpc_pre_decode_auth",
        48,
        |r| (r.bool(), r.next_usize(6), r.bool(), r.next_u32()),
        |&(with_pin, fail_mode, gzip, seed)| {
            let mut out = Vec::new();
            if gzip {
                out.push((with_pin, fail_mode, false, seed));
            }
            if with_pin && fail_mode < 4 {
                out.push((false, fail_mode, gzip, seed));
            }
            out
        },
        |&(with_pin, fail_mode, gzip, seed)| -> Result<(), String> {
            let expected_pin = vec![0xAA, 0xBB, (seed & 0xff) as u8, 0xCC];
            let pin = if with_pin || fail_mode >= 4 {
                Some(expected_pin)
            } else {
                None
            };
            let svc = otlp::service(access.clone(), pin);
            let polled = Arc::new(AtomicBool::new(false));
            let p_flag = polled.clone();
            let poison_stream = futures_util::stream::poll_fn(move |_| {
                p_flag.store(true, Relaxed);
                // Would yield a 30 MiB corrupt gzip frame header if ever polled!
                let mut junk = vec![1u8, 0x01, 0xe0, 0x00, 0x00];
                junk.extend_from_slice(&[0x1f, 0x8b, 0x08, 0xff, 0xff]);
                std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from(junk))))
            });
            let body = tonic::body::Body::new(Body::from_stream(poison_stream));
            let mut b = Request::builder()
                .method(Method::POST)
                .uri("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("te", "trailers");
            if gzip {
                b = b.header("grpc-encoding", "gzip");
            }
            match fail_mode {
                0 => {} // missing auth
                1 => {
                    b = b
                        .header("x-scope-orgid", "101")
                        .header(header::AUTHORIZATION, "Bearer invalid.jwt.token");
                }
                2 => {
                    let tok = make_jwt("101", "read", 1);
                    b = b
                        .header("x-scope-orgid", "101")
                        .header(header::AUTHORIZATION, format!("Bearer {tok}"));
                }
                3 => {
                    let tok = make_jwt("101", "write", 1);
                    b = b
                        .header("x-scope-orgid", "999")
                        .header(header::AUTHORIZATION, format!("Bearer {tok}"));
                }
                _ => {
                    // Valid JWT, but pinned mTLS missing/unverified peer cert (no TlsConnectInfo)
                    let tok = make_jwt("101", "write", 1);
                    b = b
                        .header("x-scope-orgid", "101")
                        .header(header::AUTHORIZATION, format!("Bearer {tok}"));
                }
            }
            let req = b.body(body).unwrap();
            let resp = rt
                .block_on(svc.oneshot(req))
                .map_err(|e| format!("{e:?}"))?;
            if polled.load(Relaxed) {
                return Err(format!(
                    "BUG #12a: body was polled/decoded before auth rejected (fail_mode={fail_mode}, gzip={gzip})"
                ));
            }
            let gstatus = resp
                .headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("0");
            if gstatus == "0" {
                return Err(format!(
                    "expected non-zero grpc-status for fail_mode={fail_mode}"
                ));
            }
            Ok(())
        },
    );

    // Positive check: valid JWT OTLP gRPC request succeeds and writes queryable data
    rt.block_on(async {
        let ts = now_ms();
        let req_pb = make_otlp_req("grpc_valid_probe", &[("env", "test")], ts, 99.5);
        let frame = grpc_frame(&req_pb.encode_to_vec());
        let tok = make_jwt("101", "write", 1);
        let req = Request::builder()
            .method(Method::POST)
            .uri("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header("x-scope-orgid", "101")
            .header(header::AUTHORIZATION, format!("Bearer {tok}"))
            .body(tonic::body::Body::new(Body::from(frame)))
            .unwrap();
        let resp = otlp::service(access.clone(), None)
            .oneshot(req)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let gs = resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok());
        assert!(
            gs.is_none() || gs == Some("0"),
            "unexpected grpc-status: {gs:?}"
        );
        let app = access.routes(local_routes(), true);
        let (st, _, qbody) = send(
            &app,
            authed_tenant_req(
                "101",
                Method::GET,
                "/api/v1/query?query=grpc_valid_probe",
                "read",
                Body::empty(),
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let doc: Value = serde_json::from_slice(&qbody).unwrap();
        assert_eq!(doc["data"]["result"][0]["value"][1], "99.5");
    });
}

#[test]
fn prop_otlp_http_and_grpc_ha_dedup_matches_remote_write() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (_dir, access) = open_access(json!({
        "cluster_id": "test-bug12b",
        "max_request_mib": 4,
        "tenants": [{
            "id": "101",
            "name": "ha-tenant",
            "ha": {
                "cluster_label": "group",
                "replica_label": "source",
                "failover_timeout": "60s",
                "max_clusters": 8192
            }
        }]
    }));
    let app = access.routes(local_routes(), true);
    let base_ts = now_ms() - 5_000;
    let seq = Arc::new(AtomicU64::new(0));

    zm_core::prop::check(
        "otlp_ha_dedup_parity",
        24,
        |r| {
            let active_proto = r.next_usize(3); // 0=RW, 1=OTLP HTTP, 2=OTLP gRPC
            let standby_proto = r.next_usize(3);
            let active_val = 1 + r.next_usize(500);
            let standby_val = 600 + r.next_usize(500);
            (active_proto, standby_proto, active_val, standby_val)
        },
        |&(ap, sp, av, sv)| {
            let mut out = Vec::new();
            if av > 1 {
                out.push((ap, sp, 1, sv));
            }
            if sv > 600 {
                out.push((ap, sp, av, 600));
            }
            out
        },
        |&(active_proto, standby_proto, active_val, standby_val)| -> Result<(), String> {
            let id = seq.fetch_add(1, Relaxed);
            let group = format!("grp_{id}");
            let metric = format!("ha_m_{id}");
            let ts = base_ts + (id as i64) * 10;

            let ingest = |proto: usize, replica: &str, val: f64| {
                let (app, access) = (app.clone(), access.clone());
                let (metric, group, replica) = (metric.clone(), group.clone(), replica.to_string());
                async move {
                    match proto {
                        0 => {
                            let rw = WriteRequest {
                                timeseries: vec![TimeSeries {
                                    labels: vec![
                                        Label {
                                            name: "__name__".into(),
                                            value: metric,
                                        },
                                        Label {
                                            name: "group".into(),
                                            value: group,
                                        },
                                        Label {
                                            name: "source".into(),
                                            value: replica,
                                        },
                                    ],
                                    samples: vec![Sample {
                                        value: val,
                                        timestamp: ts,
                                        start_timestamp: 0,
                                    }],
                                    ..Default::default()
                                }],
                                ..Default::default()
                            };
                            let comp = snap::raw::Encoder::new()
                                .compress_vec(&rw.encode_to_vec())
                                .unwrap();
                            let mut req = authed_tenant_req(
                                "101",
                                Method::POST,
                                "/api/v1/write",
                                "write",
                                Body::from(comp),
                            );
                            req.headers_mut().insert(
                                header::CONTENT_TYPE,
                                header::HeaderValue::from_static("application/x-protobuf"),
                            );
                            req.headers_mut().insert(
                                header::CONTENT_ENCODING,
                                header::HeaderValue::from_static("snappy"),
                            );
                            let (st, hdrs, _) = send(&app, req).await;
                            if st != StatusCode::NO_CONTENT {
                                return Err(format!("RW write failed: {st}"));
                            }
                            Ok(hdrs
                                .get("x-zerometrics-ha-dropped")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned))
                        }
                        1 => {
                            let pb = make_otlp_req(
                                &metric,
                                &[("group", &group), ("source", &replica)],
                                ts,
                                val,
                            );
                            let mut req = authed_tenant_req(
                                "101",
                                Method::POST,
                                "/v1/metrics",
                                "write",
                                Body::from(pb.encode_to_vec()),
                            );
                            req.headers_mut().insert(
                                header::CONTENT_TYPE,
                                header::HeaderValue::from_static("application/x-protobuf"),
                            );
                            let (st, _, _) = send(&app, req).await;
                            if st != StatusCode::OK {
                                return Err(format!("OTLP HTTP write failed: {st}"));
                            }
                            Ok(None)
                        }
                        _ => {
                            let pb = make_otlp_req(
                                &metric,
                                &[("group", &group), ("source", &replica)],
                                ts,
                                val,
                            );
                            let tok = make_jwt("101", "write", 1);
                            let req = Request::builder()
                                .method(Method::POST)
                                .uri("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .header("te", "trailers")
                                .header("x-scope-orgid", "101")
                                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                                .body(tonic::body::Body::new(Body::from(grpc_frame(&pb.encode_to_vec()))))
                                .unwrap();
                            let resp = otlp::service(access, None)
                                .oneshot(req)
                                .await
                                .map_err(|e| format!("{e:?}"))?;
                            if resp.status() != StatusCode::OK {
                                return Err(format!("OTLP gRPC write failed: {}", resp.status()));
                            }
                            Ok(None)
                        }
                    }
                }
            };

            rt.block_on(async {
                let d1 = ingest(active_proto, "rep-a", active_val as f64).await?;
                if d1.is_some() {
                    return Err(format!("active replica unexpectedly dropped: {d1:?}"));
                }
                let d2 = ingest(standby_proto, "rep-b", standby_val as f64).await?;
                if standby_proto == 0 && d2.as_deref() != Some("1") {
                    return Err(format!("RW standby missing x-zerometrics-ha-dropped=1: {d2:?}"));
                }
                let q = format!("/api/v1/query?query={metric}");
                let (st, _, body) = send(&app, authed_tenant_req("101", Method::GET, &q, "read", Body::empty())).await;
                if st != StatusCode::OK { return Err(format!("query failed: {st}")); }
                let doc: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
                let res = doc["data"]["result"].as_array().ok_or("missing result array")?;
                if res.len() != 1 {
                    return Err(format!("expected 1 deduplicated series (ap={active_proto}, sp={standby_proto}), got {res:?}"));
                }
                if res[0]["metric"].get("source").is_some() {
                    return Err(format!("replica label 'source' not stripped: {}", res[0]["metric"]));
                }
                if res[0]["metric"]["group"] != group {
                    return Err(format!("group label mismatch: {}", res[0]["metric"]));
                }
                let want_val = active_val.to_string();
                if res[0]["value"][1] != want_val.as_str() {
                    return Err(format!(
                        "standby value leaked! active={active_val} standby={standby_val} got={} (ap={active_proto}, sp={standby_proto})",
                        res[0]["value"][1]
                    ));
                }
                Ok(())
            })
        },
    );
}

#[test]
fn prop_pinned_mtls_and_bounded_http_survive_64_stalled_conns() {
    use std::process::Command;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::rustls::pki_types::ServerName;
    use tokio_rustls::rustls::{
        ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier,
    };
    use tokio_rustls::{TlsAcceptor, TlsConnector};

    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();

    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let run_ssl = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .output()
            .expect("openssl required");
        assert!(
            out.status.success(),
            "openssl failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let san = p.join("san.ext");
    std::fs::write(&san, "subjectAltName=DNS:localhost,IP:127.0.0.1\n").unwrap();
    let (ca_crt, ca_key) = (p.join("ca.crt"), p.join("ca.key"));
    // CA
    run_ssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_crt.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=test-ca",
    ]);
    // Server cert + good gateway cert + rogue client cert signed by same CA
    for name in ["server", "gateway", "rogue"] {
        let key = p.join(format!("{name}.key"));
        let csr = p.join(format!("{name}.csr"));
        let crt = p.join(format!("{name}.crt"));
        run_ssl(&[
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            key.to_str().unwrap(),
            "-out",
            csr.to_str().unwrap(),
            "-subj",
            &format!("/CN={name}"),
        ]);
        let mut args = vec![
            "x509",
            "-req",
            "-in",
            csr.to_str().unwrap(),
            "-CA",
            ca_crt.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            crt.to_str().unwrap(),
            "-days",
            "1",
        ];
        if name == "server" {
            args.extend(["-extfile", san.to_str().unwrap()]);
        }
        run_ssl(&args);
    }

    let ca_pem = std::fs::read(p.join("ca.crt")).unwrap();
    let srv_crt =
        rustls_pemfile::certs(&mut std::fs::read(p.join("server.crt")).unwrap().as_slice())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    let srv_key =
        rustls_pemfile::private_key(&mut std::fs::read(p.join("server.key")).unwrap().as_slice())
            .unwrap()
            .unwrap();
    let gw_crt =
        rustls_pemfile::certs(&mut std::fs::read(p.join("gateway.crt")).unwrap().as_slice())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    let gw_key =
        rustls_pemfile::private_key(&mut std::fs::read(p.join("gateway.key")).unwrap().as_slice())
            .unwrap()
            .unwrap();
    let rogue_crt =
        rustls_pemfile::certs(&mut std::fs::read(p.join("rogue.crt")).unwrap().as_slice())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    let rogue_key =
        rustls_pemfile::private_key(&mut std::fs::read(p.join("rogue.key")).unwrap().as_slice())
            .unwrap()
            .unwrap();
    let pin_der: Arc<[u8]> = gw_crt[0].as_ref().to_vec().into();

    let mut roots = RootCertStore::empty();
    for r in rustls_pemfile::certs(&mut ca_pem.as_slice()) {
        roots.add(r.unwrap()).unwrap();
    }
    let prov = tokio_rustls::rustls::crypto::CryptoProvider::get_default()
        .unwrap()
        .clone();
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), prov.clone())
            .build()
            .unwrap();
    let mut srv_cfg = ServerConfig::builder_with_provider(prov.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(srv_crt, srv_key)
        .unwrap();
    srv_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(srv_cfg));

    let good_client = TlsConnector::from(Arc::new(
        ClientConfig::builder_with_provider(prov.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(gw_crt, gw_key)
            .unwrap(),
    ));
    let rogue_client = TlsConnector::from(Arc::new(
        ClientConfig::builder_with_provider(prov)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(rogue_crt, rogue_key)
            .unwrap(),
    ));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let (mtls_addr, sat_addr, plain_addr, _handles) = rt.block_on(async {
        let app = || Router::new().route("/-/healthy", get(|| async { "healthy\n" }));
        let mtls_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mtls_addr = mtls_tcp.local_addr().unwrap();
        let pinned = transport::Pinned::from_acceptor(
            mtls_tcp,
            acceptor.clone(),
            pin_der.clone(),
            256,
            Duration::from_millis(350),
        )
        .unwrap();
        let h1 = tokio::spawn(async move {
            let _ = axum::serve(pinned, app()).await;
        });

        let sat_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sat_addr = sat_tcp.local_addr().unwrap();
        let sat_pinned =
            transport::Pinned::from_acceptor(sat_tcp, acceptor, pin_der, 4, Duration::from_secs(3))
                .unwrap();
        let h_sat = tokio::spawn(async move {
            let _ = axum::serve(sat_pinned, app()).await;
        });

        let plain_tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plain_addr = plain_tcp.local_addr().unwrap();
        let bounded = transport::BoundedListener::new(plain_tcp, 2048, Duration::from_millis(250));
        let h2 = tokio::spawn(async move {
            let _ = axum::serve(bounded, app()).await;
        });
        (mtls_addr, sat_addr, plain_addr, (h1, h_sat, h2))
    });

    // Bug #13 non-blocking accept proof: when all 4 handshake permits are saturated by stalled TCP
    // clients, excess connections MUST be accepted & closed immediately (< 300ms) instead of stalling accept() for 3s!
    rt.block_on(async {
        let mut sat_held = Vec::new();
        for _ in 0..4 {
            sat_held.push(TcpStream::connect(sat_addr).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        let mut overflow = TcpStream::connect(sat_addr).await.unwrap();
        let mut b = [0u8; 8];
        let closed = tokio::time::timeout(Duration::from_millis(400), overflow.read(&mut b)).await;
        assert!(
            matches!(closed, Ok(Ok(0)) | Ok(Err(_))),
            "Bug #13: saturated Pinned listener stalled accept() instead of dropping excess handshake immediately: {closed:?}"
        );
        drop(sat_held);
    });

    zm_core::prop::check(
        "pinned_mtls_slowloris_resilience",
        6,
        |r| (64 + r.next_usize(24), 2 + r.next_usize(4)),
        |&(stalled, legit)| {
            let mut out = Vec::new();
            if stalled > 64 {
                out.push((64, legit));
            }
            if legit > 2 {
                out.push((stalled, 2));
            }
            out
        },
        |&(stalled, legit)| -> Result<(), String> {
            rt.block_on(async {
                // Open 64+ stalled raw TCP connections against mTLS Pinned listener
                let mut held_tls = Vec::with_capacity(stalled);
                for _ in 0..stalled {
                    held_tls.push(TcpStream::connect(mtls_addr).await.map_err(|e| e.to_string())?);
                }
                // Open 64 stalled partial-header TCP connections against plaintext BoundedListener
                let mut held_plain = Vec::with_capacity(64);
                for _ in 0..64 {
                    let mut s = TcpStream::connect(plain_addr).await.map_err(|e| e.to_string())?;
                    s.write_all(b"GET /-/healthy HTTP/1.1\r\nHost: slow").await.map_err(|e| e.to_string())?;
                    held_plain.push(s);
                }
                // Legitimate pinned mTLS clients must NOT be starved by 64+ stalled connections!
                for _ in 0..legit {
                    let res = tokio::time::timeout(Duration::from_secs(2), async {
                        let s = TcpStream::connect(mtls_addr).await?;
                        let mut tls = good_client.connect(ServerName::try_from("localhost").unwrap(), s).await?;
                        tls.write_all(b"GET /-/healthy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await?;
                        let mut buf = Vec::new();
                        tls.read_to_end(&mut buf).await?;
                        Ok::<_, anyhow::Error>(String::from_utf8_lossy(&buf).into_owned())
                    }).await.map_err(|_| "legitimate mTLS client starved under 64+ stalled conns!")?
                    .map_err(|e| e.to_string())?;
                    if !res.contains("200 OK") || !res.contains("healthy") {
                        return Err(format!("unexpected mTLS response: {res:?}"));
                    }
                }
                // Wrong-cert client must be rejected by pin check (never receives 200 OK)
                let rogue_ok = tokio::time::timeout(Duration::from_secs(1), async {
                    let s = TcpStream::connect(mtls_addr).await?;
                    let mut tls = rogue_client.connect(ServerName::try_from("localhost").unwrap(), s).await?;
                    let _ = tls.write_all(b"GET /-/healthy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
                    let mut buf = Vec::new();
                    let _ = tls.read_to_end(&mut buf).await;
                    Ok::<_, anyhow::Error>(String::from_utf8_lossy(&buf).into_owned())
                }).await;
                if let Ok(Ok(resp)) = rogue_ok && resp.contains("200 OK") {
                    return Err(format!("unpinned rogue cert was accepted: {resp:?}"));
                }
                // Legitimate plaintext clients must NOT be starved either
                for _ in 0..legit {
                    let mut s = TcpStream::connect(plain_addr).await.map_err(|e| e.to_string())?;
                    s.write_all(b"GET /-/healthy HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.map_err(|e| e.to_string())?;
                    let mut buf = Vec::new();
                    s.read_to_end(&mut buf).await.map_err(|e| e.to_string())?;
                    let txt = String::from_utf8_lossy(&buf);
                    if !txt.contains("200 OK") || !txt.contains("healthy") {
                        return Err(format!("unexpected plaintext response: {txt:?}"));
                    }
                }
                // Verify GuardedIo closes stalled partial-header connection after header timeout (~250ms)
                let mut probe = [0u8; 16];
                let closed = tokio::time::timeout(Duration::from_secs(1), held_plain[0].read(&mut probe)).await;
                match closed {
                    Ok(Ok(0)) | Ok(Err(_)) => {}
                    other => return Err(format!("stalled plaintext conn did not time out cleanly: {other:?}")),
                }
                drop(held_tls);
                drop(held_plain);
                Ok(())
            })
        },
    );
    _handles.0.abort();
    _handles.1.abort();
    _handles.2.abort();
}

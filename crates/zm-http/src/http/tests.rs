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

    // Snappy decompression bomb (> 1 MiB uncompressed limit) must be rejected with 400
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
    assert_eq!(code, StatusCode::BAD_REQUEST);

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

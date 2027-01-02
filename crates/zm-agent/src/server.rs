//! Unified `zeroagent` HTTP/gRPC/TCP server wiring all diagnostic APIs, Embedded Zero-CDN UI,
//! 6 Push Ingestion protocols, hot reload (`/-/reload`), periodic pipeline flush, and graceful shutdown.

use crate::config::{AgentConfig, RelabelConfig};
use crate::http_util::now_ms;
use crate::ingest::{
    MAX_PUSH_BODY_BYTES, PushIngestHandle, graphite, influx, opentsdb, otlp, remote_write,
};
use crate::model::Label;
use crate::relabel::CompiledRelabelConfig;
use crate::reload::{AgentRuntime, handle_http_reload};
use crate::scrape::scheduler::TargetStatus;
use crate::sd::DiscoverySnapshot;
use crate::ui;
use anyhow::{Context, Result};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;

const MAX_RELABEL_DEBUG_BODY: usize = 1024 * 1024;
const TICK_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone)]
struct AppState {
    runtime: Arc<AgentRuntime>,
    push: PushIngestHandle,
}

/// Build the complete Axum HTTP [`Router`] for `zeroagent`.
pub fn build_router(runtime: Arc<AgentRuntime>) -> Router {
    let push = PushIngestHandle::new(runtime.pipeline_handle(), Arc::clone(runtime.stats()));
    let state = AppState { runtime, push };

    Router::new()
        // Zero-CDN embedded diagnostic Web UI
        .route("/", get(ui::index))
        .route("/ui", get(ui::index))
        .route("/ui/", get(ui::index))
        .route("/targets", get(ui::index))
        .route("/service-discovery", get(ui::index))
        .route("/relabel-debug", get(ui::index))
        // Health, readiness, hot reload, self-monitoring metrics
        .route("/-/healthy", get(healthy))
        .route("/-/ready", get(ready))
        .route("/-/reload", post(http_reload))
        .route("/metrics", get(metrics_handler))
        // Diagnostic JSON APIs
        .route("/api/v1/targets", get(api_targets))
        .route("/api/v1/service-discovery", get(api_service_discovery))
        .route("/api/v1/relabel/debug", post(api_relabel_debug))
        .route("/api/v1/status/remotewrite", get(api_status_remotewrite))
        .route("/api/v1/status/config", get(api_status_config))
        // Multi-protocol HTTP push ingestion
        .route("/api/v1/write", post(push_remote_write))
        .route("/v1/metrics", post(push_otlp_http))
        .route("/write", post(push_influx))
        .route("/api/v2/write", post(push_influx))
        .route("/api/put", post(push_opentsdb))
        .route("/api/v1/import/graphite", post(push_graphite))
        .layer(DefaultBodyLimit::max(MAX_PUSH_BODY_BYTES))
        .with_state(state)
}

async fn healthy() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ZeroAgent is Healthy.\n")
}

async fn ready(State(st): State<AppState>) -> (StatusCode, &'static str) {
    if st.runtime.is_ready() {
        (StatusCode::OK, "ZeroAgent is Ready.\n")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "ZeroAgent is Not Ready.\n")
    }
}

async fn http_reload(State(st): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    handle_http_reload(Arc::clone(&st.runtime), headers, body).await
}

async fn metrics_handler(State(st): State<AppState>) -> Response {
    let body = st.runtime.pipeline().render_metrics();
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

struct DroppedTargetsSeq<'a>(&'a DiscoverySnapshot);

impl Serialize for DroppedTargetsSeq<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.jobs.iter().flat_map(|j| j.dropped_targets.iter()))
    }
}

#[derive(Serialize)]
struct TargetsApiResponse<'a> {
    status: &'static str,
    #[serde(rename = "activeTargetsCount")]
    active_targets_count: usize,
    #[serde(rename = "droppedTargetsCount")]
    dropped_targets_count: usize,
    #[serde(rename = "activeTargets")]
    active_targets: &'a [TargetStatus],
    #[serde(rename = "droppedTargets")]
    dropped_targets: DroppedTargetsSeq<'a>,
}

async fn api_targets(State(st): State<AppState>) -> Response {
    let active = st.runtime.scheduler().statuses();
    let sd = st.runtime.discovery().snapshot_arc();
    let payload = TargetsApiResponse {
        status: "success",
        active_targets_count: active.len(),
        dropped_targets_count: sd.total_dropped,
        active_targets: &active,
        dropped_targets: DroppedTargetsSeq(&sd),
    };
    json_response(StatusCode::OK, &payload)
}

async fn api_service_discovery(State(st): State<AppState>) -> Response {
    let snap = st.runtime.discovery().snapshot_arc();
    json_response(StatusCode::OK, &*snap)
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum InputLabelsSpec {
    Map(BTreeMap<String, String>),
    List(Vec<Label>),
}

#[derive(Debug, Deserialize)]
struct RelabelDebugRequest {
    labels: InputLabelsSpec,
    #[serde(default)]
    relabel_configs: Option<Vec<RelabelConfig>>,
    #[serde(default)]
    relabel_configs_yaml: Option<String>,
    #[serde(default)]
    job_name: Option<String>,
    #[serde(default)]
    stage: Option<String>,
}

async fn api_relabel_debug(State(st): State<AppState>, body: Bytes) -> Response {
    if body.len() > MAX_RELABEL_DEBUG_BODY {
        return json_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &serde_json::json!({"status": "error", "error": "relabel debug request exceeds 1 MiB"}),
        );
    }
    let req: RelabelDebugRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &serde_json::json!({"status": "error", "error": format!("invalid JSON: {err}")}),
            );
        }
    };

    let rules: Vec<RelabelConfig> = if let Some(list) = req.relabel_configs {
        list
    } else if let Some(yaml) = req.relabel_configs_yaml {
        if yaml.trim().is_empty() {
            Vec::new()
        } else {
            match serde_yaml_ng::from_str::<Vec<RelabelConfig>>(&yaml) {
                Ok(parsed) => parsed,
                Err(err) => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        &serde_json::json!({"status": "error", "error": format!("invalid relabel YAML: {err}")}),
                    );
                }
            }
        }
    } else if let Some(job_name) = req.job_name {
        let cfg = st.runtime.config();
        let Some(job) = cfg.scrape_configs.iter().find(|j| j.job_name == job_name) else {
            return json_response(
                StatusCode::NOT_FOUND,
                &serde_json::json!({"status": "error", "error": format!("unknown job_name {job_name:?}")}),
            );
        };
        match req.stage.as_deref().unwrap_or("relabel") {
            "metric_relabel" | "metric_relabel_configs" => job.metric_relabel_configs.clone(),
            _ => job.relabel_configs.clone(),
        }
    } else {
        Vec::new()
    };

    let compiled = match CompiledRelabelConfig::compile(&rules) {
        Ok(c) => c,
        Err(err) => {
            return json_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                &serde_json::json!({"status": "error", "error": format!("invalid relabel rules: {err}")}),
            );
        }
    };

    let labels: Vec<Label> = match req.labels {
        InputLabelsSpec::Map(m) => m.into_iter().map(|(k, v)| Label::new(k, v)).collect(),
        InputLabelsSpec::List(v) => v,
    };

    let trace = compiled.apply_with_trace(labels);
    json_response(StatusCode::OK, &trace)
}

async fn api_status_remotewrite(State(st): State<AppState>) -> Response {
    let targets = st.runtime.pipeline().remotewrite_statuses();
    let payload = serde_json::json!({
        "status": "success",
        "targets": targets,
    });
    json_response(StatusCode::OK, &payload)
}

async fn api_status_config(State(st): State<AppState>) -> Response {
    let cfg = st.runtime.config();
    match cfg.sanitized_value() {
        Ok(sanitized) => {
            let payload = serde_json::json!({
                "status": "success",
                "config": sanitized,
                "reload": st.runtime.reload_status(),
            });
            json_response(StatusCode::OK, &payload)
        }
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({"status": "error", "error": err.to_string()}),
        ),
    }
}

async fn push_remote_write(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    remote_write::handle_remote_write(st.push.clone(), headers, body).await
}

async fn push_otlp_http(State(st): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    otlp::handle_otlp_http(st.push.clone(), headers, body).await
}

async fn push_influx(
    State(st): State<AppState>,
    query: Query<influx::InfluxQueryParams>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    influx::handle_influx_http(st.push.clone(), query, headers, body).await
}

async fn push_opentsdb(
    State(st): State<AppState>,
    query: RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    opentsdb::handle_opentsdb_http(st.push.clone(), query, headers, body).await
}

async fn push_graphite(State(st): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    graphite::handle_graphite_http(st.push.clone(), headers, body).await
}

fn json_response<T: serde::Serialize>(status: StatusCode, value: &T) -> Response {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    let mut resp = (status, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp
}

/// Running multi-protocol `zeroagent` server holding all active listeners and background tasks.
pub struct AgentServer {
    pub runtime: Arc<AgentRuntime>,
    pub http_addr: SocketAddr,
    pub grpc_addr: Option<SocketAddr>,
    pub graphite_addr: Option<SocketAddr>,
    pub opentsdb_addr: Option<SocketAddr>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl AgentServer {
    /// Bind and start HTTP (mandatory) plus optional OTLP/gRPC, Graphite TCP, and OpenTSDB TCP
    /// listeners alongside the periodic pipeline flush tick.
    pub async fn start(runtime: Arc<AgentRuntime>, cfg: &AgentConfig) -> Result<Self> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::new();

        // 1. Periodic dedup / stream_aggr flush loop.
        let tick_rt = Arc::clone(&runtime);
        let mut tick_rx = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(TICK_FLUSH_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = wait_shutdown(&mut tick_rx) => break,
                    _ = interval.tick() => {
                        tick_rt.pipeline().tick_flush(now_ms());
                    }
                }
            }
        }));

        // 2. HTTP server (UI + Diagnostics + Push + /metrics + /-/reload).
        let http_listener = TcpListener::bind(cfg.http_addr)
            .await
            .with_context(|| format!("failed to bind http_addr {}", cfg.http_addr))?;
        let http_addr = http_listener.local_addr()?;
        let router = build_router(Arc::clone(&runtime));
        let mut http_rx = shutdown_rx.clone();
        tasks.push(tokio::spawn(async move {
            let _ = axum::serve(http_listener, router)
                .with_graceful_shutdown(async move {
                    wait_shutdown(&mut http_rx).await;
                })
                .await;
        }));

        let push = PushIngestHandle::new(runtime.pipeline_handle(), Arc::clone(runtime.stats()));

        // 3. Optional OTLP/gRPC listener (`grpc_addr`).
        let grpc_addr = if let Some(addr) = cfg.grpc_addr {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind grpc_addr {addr}"))?;
            let bound = listener.local_addr()?;
            let incoming = TcpListenerStream::new(listener);
            let svc = otlp::OtlpGrpcCollector::new(push.clone()).into_service();
            let mut grpc_rx = shutdown_rx.clone();
            tasks.push(tokio::spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(svc)
                    .serve_with_incoming_shutdown(incoming, async move {
                        wait_shutdown(&mut grpc_rx).await;
                    })
                    .await;
            }));
            Some(bound)
        } else {
            None
        };

        // 4. Optional Graphite Plaintext TCP listener (`graphite_addr`).
        let graphite_addr = if let Some(addr) = cfg.graphite_addr {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind graphite_addr {addr}"))?;
            let bound = listener.local_addr()?;
            tasks.push(graphite::spawn_graphite_tcp(
                listener,
                push.clone(),
                shutdown_rx.clone(),
            ));
            Some(bound)
        } else {
            None
        };

        // 5. Optional OpenTSDB Telnet TCP listener (`opentsdb_addr`).
        let opentsdb_addr = if let Some(addr) = cfg.opentsdb_addr {
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("failed to bind opentsdb_addr {addr}"))?;
            let bound = listener.local_addr()?;
            tasks.push(opentsdb::spawn_opentsdb_tcp(
                listener,
                push,
                shutdown_rx.clone(),
            ));
            Some(bound)
        } else {
            None
        };

        Ok(Self {
            runtime,
            http_addr,
            grpc_addr,
            graphite_addr,
            opentsdb_addr,
            shutdown_tx,
            tasks,
        })
    }

    /// Gracefully stop all network listeners, SD providers, scrapers, and flush/drain all
    /// in-memory and `ZMSPOOL1` disk queues cleanly.
    pub async fn shutdown(self) {
        self.runtime.set_ready(false);
        let _ = self.shutdown_tx.send(true);
        for t in self.tasks {
            let _ = tokio::time::timeout(Duration::from_secs(3), t).await;
        }
        self.runtime.shutdown().await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        Compression, RelabelAction, RelabelConfig, RemoteWriteConfig, RemoteWriteProtocol,
        ScrapeConfig, StaticConfig, StreamAggrConfig, StreamAggrOutput,
    };
    use crate::model::{AgentBatch, Label, SeriesSample, is_stale_nan};
    use crate::remotewrite::{
        RemoteWriteOptions, compress_payload, decompress_payload, encode_rw_v2,
    };
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as AnyVal};
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data as MetricData,
        number_data_point::Value as NumVal,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use parking_lot::Mutex;
    use prost::Message as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::TcpStream;

    #[derive(Clone)]
    struct DownstreamState {
        status: Arc<AtomicUsize>,
        samples: Arc<Mutex<Vec<(String, f64)>>>,
        exemplars: Arc<Mutex<Vec<(String, String)>>>,
    }

    #[tokio::test]
    async fn full_zeroagent_e2e_scrape_all_pushes_aggr_outage_spool_recovery_ui_and_reload() {
        // 1. Mock OpenMetrics exporter with Exemplars + vanishing series -> STALE_NAN!
        let exp_phase = Arc::new(AtomicUsize::new(0));
        let exp_phase_c = Arc::clone(&exp_phase);
        let exporter = Router::new().route(
            "/metrics",
            get(move || {
                let p = exp_phase_c.load(Ordering::Acquire);
                async move {
                    let body = if p == 0 {
                        "# TYPE scraped_jobs_total counter\n\
                         scraped_jobs_total{pod=\"a\"} 10 # {trace_id=\"deadbeef01\"} 1.0\n\
                         scraped_jobs_total{pod=\"b\"} 5\n\
                         drop_me_metric 999\n\
                         # EOF\n"
                    } else {
                        "# TYPE scraped_jobs_total counter\n\
                         scraped_jobs_total{pod=\"a\"} 11\n\
                         # EOF\n"
                    };
                    (
                        StatusCode::OK,
                        [(
                            header::CONTENT_TYPE,
                            "application/openmetrics-text; version=1.0.0",
                        )],
                        body,
                    )
                }
            }),
        );
        let exp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exp_addr = exp_listener.local_addr().unwrap();
        let exp_srv = tokio::spawn(async move {
            let _ = axum::serve(exp_listener, exporter).await;
        });

        // 2. Downstream Remote Write v2 + Zstd receiver supporting simulated 503 outage!
        let ds = DownstreamState {
            status: Arc::new(AtomicUsize::new(204)),
            samples: Arc::new(Mutex::new(Vec::new())),
            exemplars: Arc::new(Mutex::new(Vec::new())),
        };
        let ds_c = ds.clone();
        let downstream = Router::new().route(
            "/api/v1/write",
            post(move |headers: HeaderMap, body: Bytes| {
                let st = ds_c.clone();
                async move {
                    let code = st.status.load(Ordering::Acquire) as u16;
                    if code != 204 {
                        return StatusCode::from_u16(code)
                            .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let ce = headers
                        .get(header::CONTENT_ENCODING)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    assert_eq!(ce, "zstd");
                    let raw = decompress_payload(&body, Compression::Zstd, 16 << 20).unwrap();
                    let req = zm_core::wire::WriteRequestV2::decode(raw.as_slice()).unwrap();
                    let syms = &req.symbols;
                    let mut s_guard = st.samples.lock();
                    let mut e_guard = st.exemplars.lock();
                    for ts in req.timeseries {
                        let mut name = String::new();
                        for pair in ts.labels_refs.as_chunks::<2>().0 {
                            if syms[pair[0] as usize] == "__name__" {
                                name = syms[pair[1] as usize].clone();
                            }
                        }
                        for sample in ts.samples {
                            s_guard.push((name.clone(), sample.value));
                        }
                        for ex in ts.exemplars {
                            for pair in ex.labels_refs.as_chunks::<2>().0 {
                                if syms[pair[0] as usize] == "trace_id" {
                                    e_guard.push((name.clone(), syms[pair[1] as usize].clone()));
                                }
                            }
                        }
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let ds_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ds_addr = ds_listener.local_addr().unwrap();
        let ds_srv = tokio::spawn(async move {
            let _ = axum::serve(ds_listener, downstream).await;
        });

        // 3. Start full real zeroagent server with HTTP, OTLP/gRPC, Graphite TCP, OpenTSDB TCP!
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("zeroagent.yaml");
        let spool_dir = dir.path().join("spool");

        let mut cfg = AgentConfig {
            http_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            grpc_addr: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
            graphite_addr: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
            opentsdb_addr: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
            spool_dir: spool_dir.clone(),
            log_level: Some("info".into()),
            admin_bearer_token: Some("e2e-admin-secret".into()),
            scrape_configs: vec![ScrapeConfig {
                job_name: "mock-exporter".into(),
                scrape_interval: Some(Duration::from_millis(120)),
                scrape_timeout: Some(Duration::from_millis(100)),
                static_configs: vec![StaticConfig {
                    targets: vec![exp_addr.to_string()],
                    labels: BTreeMap::new(),
                }],
                metric_relabel_configs: vec![RelabelConfig {
                    action: RelabelAction::DropMetrics,
                    regex: "drop_me_metric".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            stream_aggr: vec![StreamAggrConfig {
                match_expr: "aggr_input_metric".into(),
                interval: Duration::from_millis(300),
                by: vec!["env".into()],
                without: vec![],
                outputs: vec![StreamAggrOutput::SumSamples],
                drop_input: false,
                keep_metric_names: false,
            }],
            remote_write: vec![RemoteWriteConfig {
                url: format!("http://{ds_addr}/api/v1/write"),
                name: Some("primary".into()),
                protocol: RemoteWriteProtocol::V2,
                compression: Some(Compression::Zstd),
                flush_interval: Duration::from_millis(30),
                queues: 2,
                max_inmemory_blocks: 2,
                max_disk_usage: 16 * 1024 * 1024,
                ..Default::default()
            }],
            ..Default::default()
        };
        cfg.global.scrape_interval = Duration::from_millis(120);
        cfg.global.scrape_timeout = Duration::from_millis(100);
        std::fs::write(&cfg_path, serde_yaml_ng::to_string(&cfg).unwrap()).unwrap();

        let runtime = AgentRuntime::start_with_options(
            cfg.clone(),
            Some(cfg_path.clone()),
            RemoteWriteOptions {
                retry_min_backoff: Duration::from_millis(25),
                retry_max_backoff: Duration::from_millis(100),
                shutdown_grace: Duration::from_secs(2),
            },
        )
        .unwrap();
        let server = AgentServer::start(Arc::clone(&runtime), &cfg)
            .await
            .unwrap();
        let base_http = format!("http://{}", server.http_addr);
        let client = reqwest::Client::new();

        // 4. Verify UI strict SHA-256 CSP headers & diagnostic routes!
        let ui_resp = client
            .get(format!("{base_http}/relabel-debug"))
            .send()
            .await
            .unwrap();
        assert_eq!(ui_resp.status(), 200);
        let csp = ui_resp
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(csp.contains("script-src 'sha256-"));
        assert_eq!(
            ui_resp.headers().get(header::X_FRAME_OPTIONS).unwrap(),
            "DENY"
        );

        // Verify /api/v1/status/config redacts admin_bearer_token!
        let cfg_text = client
            .get(format!("{base_http}/api/v1/status/config"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!cfg_text.contains("e2e-admin-secret"));
        assert!(cfg_text.contains("<redacted>"));

        // Verify POST /api/v1/relabel/debug!
        let dbg_body = serde_json::json!({
            "labels": {"__name__": "up", "env": "staging"},
            "relabel_configs": [{"action": "replace", "source_labels": ["env"], "target_label": "tier", "replacement": "$1-tier"}]
        })
        .to_string();
        let dbg_txt = client
            .post(format!("{base_http}/api/v1/relabel/debug"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(dbg_body)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let dbg_resp: serde_json::Value = serde_json::from_str(&dbg_txt).unwrap();
        assert_eq!(dbg_resp["dropped"], false);
        assert_eq!(dbg_resp["steps"].as_array().unwrap().len(), 1);

        // 5. Push via ALL 6 protocols!
        // (a) Prometheus Remote Write v2 + Zstd
        let mut rw_b = AgentBatch::new();
        rw_b.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "push_rw_v2_metric")],
            value: 101.0,
            ts_ms: now_ms(),
            start_ts_ms: 0,
        });
        let rw_wire =
            compress_payload(&encode_rw_v2(&rw_b, true, true, true), Compression::Zstd).unwrap();
        let rw_res = client
            .post(format!("{base_http}/api/v1/write"))
            .header(
                header::CONTENT_TYPE,
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            )
            .header(header::CONTENT_ENCODING, "zstd")
            .body(rw_wire)
            .send()
            .await
            .unwrap();
        assert_eq!(rw_res.status(), 204);
        assert_eq!(
            rw_res
                .headers()
                .get("x-prometheus-remote-write-samples-written")
                .unwrap(),
            "1"
        );

        // (b) OTLP/gRPC live client
        let grpc_addr = server.grpc_addr.unwrap();
        let mut grpc_cli = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
            .await
            .unwrap();
        grpc_cli
            .export(ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(Resource {
                        attributes: vec![KeyValue {
                            key: "service.name".into(),
                            value: Some(AnyValue {
                                value: Some(AnyVal::StringValue("otlp-svc".into())),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    scope_metrics: vec![ScopeMetrics {
                        metrics: vec![Metric {
                            name: "push_otlp_grpc_metric".into(),
                            data: Some(MetricData::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: (now_ms() as u64) * 1_000_000,
                                    value: Some(NumVal::AsDouble(202.0)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            })
            .await
            .unwrap();

        // (c) OTLP/HTTP JSON
        let otlp_http_res = client
            .post(format!("{base_http}/v1/metrics"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(format!(
                r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"push_otlp_http_metric","gauge":{{"dataPoints":[{{"timeUnixNano":"{}","asDouble":303.0}}]}}}}]}}]}}]}}"#,
                (now_ms() as u64) * 1_000_000
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(otlp_http_res.status(), 200);

        // (d) InfluxDB Line Protocol (also feeds StreamAggr!)
        let influx_res = client
            .post(format!("{base_http}/api/v2/write?precision=ms"))
            .body(format!(
                "push_influx,host=h1 val=404 {}\naggr_input,env=prod metric=10 {}\naggr_input,env=prod metric=15 {}\n",
                now_ms(),
                now_ms(),
                now_ms()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(influx_res.status(), 204);

        // (e) Graphite TCP + HTTP
        let mut g_conn = TcpStream::connect(server.graphite_addr.unwrap())
            .await
            .unwrap();
        g_conn
            .write_all(b"push.graphite.tcp 505 1700000000\n")
            .await
            .unwrap();
        g_conn.shutdown().await.unwrap();

        let g_http = client
            .post(format!("{base_http}/api/v1/import/graphite"))
            .body("push.graphite.http 506 1700000000\n")
            .send()
            .await
            .unwrap();
        assert_eq!(g_http.status(), 204);

        // (f) OpenTSDB HTTP + TCP Telnet
        let otsdb_http = client
            .post(format!("{base_http}/api/put"))
            .body(r#"{"metric":"push_opentsdb_http","timestamp":1700000000,"value":606,"tags":{"env":"prod"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(otsdb_http.status(), 204);

        let mut o_conn = TcpStream::connect(server.opentsdb_addr.unwrap())
            .await
            .unwrap();
        o_conn
            .write_all(b"put push_opentsdb_tcp 1700000000 607 host=db1\n")
            .await
            .unwrap();
        o_conn.shutdown().await.unwrap();

        // Wait until scraped metrics + exemplars + ALL push metrics + stream_aggr output arrive downstream!
        let required_names = [
            "scraped_jobs_total",
            "up",
            "push_rw_v2_metric",
            "push_otlp_grpc_metric",
            "push_otlp_http_metric",
            "push_influx_val",
            "push.graphite.tcp",
            "push.graphite.http",
            "push_opentsdb_http",
            "push_opentsdb_tcp",
            "aggr_input_metric:sum_samples",
        ];
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                runtime.pipeline().flush_fanout();
                let ok_samples = {
                    let s = ds.samples.lock();
                    required_names
                        .iter()
                        .all(|req| s.iter().any(|(n, _)| n == req))
                };
                let ok_ex = ds
                    .exemplars
                    .lock()
                    .iter()
                    .any(|(_, tid)| tid == "deadbeef01");
                if ok_samples && ok_ex {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .expect("not all scrape/push/stream_aggr/exemplar metrics arrived downstream");

        // Ensure metric_relabel dropped `drop_me_metric`!
        assert!(!ds.samples.lock().iter().any(|(n, _)| n == "drop_me_metric"));

        // 6. Trigger series vanishing in exporter -> verify STALE_NAN arrives downstream!
        exp_phase.store(1, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let has_stale = ds
                    .samples
                    .lock()
                    .iter()
                    .any(|(n, v)| n == "scraped_jobs_total" && is_stale_nan(*v));
                if has_stale {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .expect("expected STALE_NAN for vanished series");

        // 7. Outage (503) -> ZMSPOOL1 disk spill -> recovery (204) zero-loss replay!
        ds.status.store(503, Ordering::Release);
        for i in 0..4 {
            let mut b = AgentBatch::new();
            b.samples.push(SeriesSample {
                labels: vec![Label::new("__name__", format!("outage_spooled_{i}"))],
                value: i as f64,
                ts_ms: now_ms(),
                start_ts_ms: 0,
            });
            runtime.pipeline().ingest(b);
            runtime.pipeline().flush_fanout();
        }
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let st = runtime.pipeline().remotewrite_statuses();
                if st[0].spool_pending_frames > 0 && st[0].retries > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("expected 503 outage to spill to ZMSPOOL1");

        // Recover downstream -> all 4 spooled outage metrics must arrive with ZERO loss!
        ds.status.store(204, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let all_replayed = {
                    let s = ds.samples.lock();
                    (0..4).all(|i| {
                        let want = format!("outage_spooled_{i}");
                        s.iter().any(|(n, _)| n == &want)
                    })
                };
                let drained =
                    runtime.pipeline().remotewrite_statuses()[0].spool_pending_frames == 0;
                if all_replayed && drained {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("expected zero-loss ZMSPOOL1 replay on recovery");

        // 8. Live POST /-/reload (auth check + live log_level update)!
        let unauth = client
            .post(format!("{base_http}/-/reload"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), 401);

        let auth_reload = client
            .post(format!("{base_http}/-/reload"))
            .header(header::AUTHORIZATION, "Bearer e2e-admin-secret")
            .body(r#"{"log_level":"debug"}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(auth_reload.status(), 200);
        assert_eq!(runtime.reload_status().active_log_level, "debug");

        // Check /api/v1/targets, /api/v1/service-discovery, /api/v1/status/remotewrite, /metrics
        assert_eq!(
            client
                .get(format!("{base_http}/api/v1/targets"))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        assert_eq!(
            client
                .get(format!("{base_http}/api/v1/service-discovery"))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        assert_eq!(
            client
                .get(format!("{base_http}/api/v1/status/remotewrite"))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        let metrics_txt = client
            .get(format!("{base_http}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(metrics_txt.contains("zeroagent_config_last_reload_successful 1\n"));
        assert!(metrics_txt.contains("zeroagent_scrapes_total"));

        server.shutdown().await;
        exp_srv.abort();
        ds_srv.abort();
    }
}

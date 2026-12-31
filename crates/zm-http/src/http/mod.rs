mod access;
mod api;
mod backup;
mod cluster;
mod control;
mod diagnostics;
mod otlp;
mod promql_api;
mod queries;
mod remote_read;
#[cfg(test)]
mod tests;
mod transport;
pub use access::{Access, Inlet};
pub use transport::standalone;
pub use transport::{gateway, serve_http};

pub struct ClusterHttp;

impl crate::cluster::HttpBridge for ClusterHttp {
    fn serve_storage<'a>(
        &'a self,
        web: tokio::net::TcpListener,
        app: Router,
        auth: &'a crate::tenant::Auth,
    ) -> crate::cluster::BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(serve_http(web, app, auth, std::future::pending()))
    }

    fn serve_gateway<'a>(
        &'a self,
        hub: Arc<crate::cluster::Hub>,
        web: tokio::net::TcpListener,
        grpc: Option<std::net::SocketAddr>,
        shutdown: crate::cluster::BoxFuture<'a, ()>,
    ) -> crate::cluster::BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(gateway(hub, web, grpc, shutdown))
    }
}

pub async fn run_cluster(
    args: crate::cluster::Args,
    opts: crate::cluster::Options,
    shutdown: impl std::future::Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    crate::cluster::run_with_http(args, opts, &ClusterHttp, shutdown).await
}

use crate::{
    ingest::remote::{self, Version},
    storage::{Database, Outcome, WriteError, now_ms},
};
use axum::{
    Extension as State, Json, Router,
    body::Bytes,
    extract::DefaultBodyLimit,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use std::{sync::Arc, time::Instant};
use tokio::sync::Semaphore;

#[derive(Clone)]
struct App<D = Database> {
    db: D,
    tracker: Arc<parking_lot::Mutex<queries::Tracker>>,
    range_cache: Arc<crate::query::RangeCache>,
    queries: Arc<Semaphore>,
    started: Instant,
}

fn local_routes() -> Router {
    Router::new()
        .route("/metrics", get(diagnostics::metrics))
        .route("/api/v1/write", post(write))
        .route("/api/v1/read", post(remote_read::local))
        .route("/v1/metrics", post(otlp::write))
        .route(queries::CANCEL_PATH, post(queries::cancel))
        .route("/api/v1/query", get(api::execute).post(api::execute))
        .route("/api/v1/query_range", get(api::execute).post(api::execute))
        .route(
            "/api/v1/format_query",
            get(promql_api::format_query).post(promql_api::format_query),
        )
        .route(
            "/api/v1/parse_query",
            get(promql_api::parse_query).post(promql_api::parse_query),
        )
        .route(
            "/api/v1/query_exemplars",
            get(api::exemplars).post(api::exemplars),
        )
        .route(
            "/api/v1/rules",
            get(|| async { success(serde_json::json!({"groups":[]})) }),
        )
        .route("/api/v1/series", get(api::series).post(api::series))
        .route("/api/v1/labels", get(api::names).post(api::names))
        .route(
            "/api/v1/label/{name}/values",
            get(api::values).post(api::values),
        )
        .route("/api/v1/metadata", get(api::metadata))
        .route("/api/v1/status/buildinfo", get(diagnostics::buildinfo))
        .route("/api/v1/status/tsdb", get(diagnostics::tsdb))
        .route("/api/v1/status/tiers", get(diagnostics::tiers))
        .route(
            "/api/v1/status/archive",
            get(|State(s): State<App>| async move { success(s.db.snapshot().archive_status()) }),
        )
        .route("/api/v1/status/queries", get(queries::status))
        .route("/api/v1/status/config", get(diagnostics::config))
        .route(
            "/api/v1/admin/tsdb/checkpoint",
            post(diagnostics::checkpoint),
        )
}

fn error(code: StatusCode, kind: &str, msg: impl std::fmt::Display) -> Response {
    (
        code,
        Json(serde_json::json!({"status":"error","errorType":kind,"error":msg.to_string()})),
    )
        .into_response()
}

fn success(data: impl serde::Serialize) -> Response {
    Json(serde_json::json!({"status":"success","data":data})).into_response()
}
fn storage_error(err: WriteError) -> Response {
    if matches!(err, WriteError::Quota) {
        return crate::tenant::auth::Denied::Quota.into_response();
    }
    tracing::warn!(error=%err,"storage write failed");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        "storage unavailable",
    )
        .into_response()
}
fn written_headers(response: &mut Response, r: &Outcome) {
    let headers = response.headers_mut();
    headers.insert("x-prometheus-remote-write-samples-written", r.floats.into());
    headers.insert(
        "x-prometheus-remote-write-histograms-written",
        r.histograms.into(),
    );
    headers.insert("x-prometheus-remote-write-exemplars-written", 0usize.into());
}

async fn write(State(app): State<Inlet>, headers: HeaderMap, body: Bytes) -> Response {
    let received = now_ms();
    let content = headers
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let version = match remote::version(content) {
        Ok(v) => v,
        Err(e) => return (StatusCode::UNSUPPORTED_MEDIA_TYPE, e.to_string()).into_response(),
    };
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|h| h.to_str().ok());
    if encoding.is_some_and(|e| !e.eq_ignore_ascii_case("snappy")) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Remote Write requires Snappy block compression",
        )
            .into_response();
    }
    let mut dropped = 0;
    let result = match remote::decode_sized(&body, version, app.max_body()) {
        Ok((batch, bytes)) => match app.ha(batch).await {
            Ok((batch, n)) => {
                dropped = n;
                if n > 0 && batch.is_empty() {
                    Ok(Outcome::default())
                } else {
                    crate::ingest::Destination::write_decoded(&app, batch, received, bytes).await
                }
            }
            Err(e) => Err(e),
        },
        Err(e) => {
            let mut response = (StatusCode::BAD_REQUEST, e.to_string()).into_response();
            if version == Version::V2 {
                written_headers(&mut response, &Outcome::default());
            }
            return response;
        }
    };
    let outcome = match result {
        Ok(r) => r,
        Err(e @ (WriteError::TooLarge | WriteError::MetadataTooLarge)) => {
            let mut response = (StatusCode::PAYLOAD_TOO_LARGE, e.to_string()).into_response();
            if version == Version::V2 {
                written_headers(&mut response, &Outcome::default());
            }
            return response;
        }
        Err(e) => return storage_error(e),
    };
    let mut response = if outcome.rejected > 0 {
        (
            StatusCode::BAD_REQUEST,
            format!(
                "{} samples rejected: {}",
                outcome.rejected,
                outcome.first_error.as_deref().unwrap_or("invalid sample")
            ),
        )
            .into_response()
    } else {
        StatusCode::NO_CONTENT.into_response()
    };
    if dropped > 0 {
        response
            .headers_mut()
            .insert("x-zerometrics-ha-dropped", dropped.into());
    }
    if version == Version::V2 {
        written_headers(&mut response, &outcome);
    }
    response
}

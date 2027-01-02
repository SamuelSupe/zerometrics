mod access;
mod api;
mod control;
mod diagnostics;
mod otlp;
mod promql_api;
mod queries;
pub mod reload;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_v08;
mod transport;
mod ui;
pub use access::{Access, Inlet};
pub use transport::{
    gateway, gateway_with_config_path, serve_http, standalone, standalone_with_config_path,
};

use crate::cluster::{Args, BoxFuture as BoxFut, Gateway, HttpBridge, Hub, Options, run_with_http};
use crate::config::Config;
use crate::ingest::remote::{self, Version};
use crate::storage::{Database, Outcome, Stats, WriteError, now_ms};
use crate::tenant::auth::{Action, Denied, Principal};
use crate::tenant::{Auth, NodeResources, TenantId};
use crate::{model, query::RangeCache};
use anyhow::{Context, Result, ensure};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, RawQuery};
use axum::http::{HeaderMap, HeaderValue, StatusCode as SC, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension as S, Json, Router};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use std::{fmt::Display, future::Future, net::SocketAddr, sync::Arc};
use tokio::net::TcpListener as Tcp;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::spawn_blocking;
use tokio::time::{Instant as TInstant, sleep, sleep_until, timeout, timeout_at};

const OFFLOAD_DECODE_BYTES: usize = 32 * 1024;
type Ex = queries::Execution;
type OptAddr = Option<SocketAddr>;
type Res<'a> = BoxFut<'a, Result<()>>;
type Done<'a> = BoxFut<'a, ()>;
type TrackerRef = Arc<Mutex<queries::Tracker>>;

macro_rules! routes { ($r:expr; $($p:expr => $h:expr),* $(,)?) => { $r$(.route($p, $h))* }; }
macro_rules! either {
    ($ty:ident $e:expr; $l:pat => $le:expr; $c:pat => $ce:expr) => {
        match $e {
            access::$ty::Local($l) => $le,
            access::$ty::Cluster($c) => $ce,
        }
    };
}
use {either, routes};

#[derive(Default)]
pub struct ClusterHttp {
    config_path: Option<std::path::PathBuf>,
}
impl HttpBridge for ClusterHttp {
    fn serve_storage<'a>(&'a self, w: Tcp, a: Router, u: &'a Auth) -> Res<'a> {
        Box::pin(serve_http(w, a, u, std::future::pending()))
    }
    fn serve_gateway<'a>(&'a self, h: Arc<Hub>, w: Tcp, g: OptAddr, s: Done<'a>) -> Res<'a> {
        let path = self.config_path.clone();
        Box::pin(gateway_with_config_path(h, w, g, path, s))
    }
}
pub async fn run_cluster(a: Args, o: Options, s: impl Future<Output = ()> + Send) -> Result<()> {
    let config_path = (!o.path.as_os_str().is_empty()).then(|| o.path.clone());
    let bridge = ClusterHttp { config_path };
    run_with_http(a, o, &bridge, s).await
}

#[derive(Serialize)]
struct OkEnv<T: Serialize> {
    status: &'static str,
    data: T,
}
#[derive(Serialize)]
struct ErrEnv<'a> {
    status: &'static str,
    #[serde(rename = "errorType")]
    error_type: &'a str,
    error: String,
}
fn success(data: impl Serialize) -> Response {
    Json(OkEnv {
        status: "success",
        data,
    })
    .into_response()
}
fn error(code: SC, error_type: &str, msg: impl Display) -> Response {
    let e = ErrEnv {
        status: "error",
        error_type,
        error: msg.to_string(),
    };
    (code, Json(e)).into_response()
}
fn bad(msg: impl Display) -> Response {
    error(SC::BAD_REQUEST, "bad_data", msg)
}
fn unavail(kind: &str, msg: impl Display) -> Response {
    error(SC::SERVICE_UNAVAILABLE, kind, msg)
}
fn hdr(h: &HeaderMap, k: header::HeaderName) -> Option<&str> {
    h.get(k)?.to_str().ok()
}
fn with_retry(mut r: Response) -> Response {
    r.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    r
}
fn decode_json_slices(xs: &[Vec<u8>]) -> std::result::Result<Vec<Value>, serde_json::Error> {
    xs.iter().map(|b| serde_json::from_slice(b)).collect()
}
async fn decode_body<T: Send + 'static>(
    b: Bytes,
    f: impl FnOnce(Bytes) -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    if b.len() > OFFLOAD_DECODE_BYTES {
        spawn_blocking(move || f(b)).await
    } else {
        Ok(f(b))
    }
}

fn local_routes() -> Router {
    let arch = |S(i): S<Inlet>| async move { success(i.db().snapshot().archive_status()) };
    routes!(api::query_routes();
        "/metrics" => get(diagnostics::metrics), "/api/v1/write" => post(write), "/v1/metrics" => post(otlp::write),
        "/api/v1/status/buildinfo" => get(diagnostics::buildinfo), "/api/v1/status/tsdb" => get(diagnostics::tsdb),
        "/api/v1/status/cardinality" => get(diagnostics::cardinality),
        "/api/v1/status/tiers" => get(diagnostics::tiers), "/api/v1/status/archive" => get(arch),
        "/api/v1/status/config" => get(diagnostics::config), "/api/v1/admin/tsdb/checkpoint" => post(diagnostics::checkpoint),
    )
}
fn storage_error(err: WriteError) -> Response {
    if matches!(err, WriteError::Quota) {
        return Denied::Quota.into_response();
    }
    tracing::warn!(error = %err, "storage write failed");
    with_retry((SC::SERVICE_UNAVAILABLE, "storage unavailable").into_response())
}
fn v2_headers(mut r: Response, o: &Outcome, v: Version) -> Response {
    if v == Version::V2 {
        let hs = r.headers_mut();
        hs.insert("x-prometheus-remote-write-samples-written", o.floats.into());
        let h = "x-prometheus-remote-write-histograms-written";
        hs.insert(h, o.histograms.into());
        hs.insert(
            "x-prometheus-remote-write-exemplars-written",
            o.exemplars_written.into(),
        );
    }
    r
}
fn parse_rw_compression(h: &HeaderMap) -> Result<remote::WireCompression, Response> {
    let mut vals = h.get_all(header::CONTENT_ENCODING).iter();
    let Some(first) = vals.next() else {
        return Ok(remote::WireCompression::Snappy);
    };
    let reject = || {
        (
            SC::UNSUPPORTED_MEDIA_TYPE,
            "Remote Write requires snappy or zstd compression",
        )
            .into_response()
    };
    if vals.next().is_some() {
        return Err(reject());
    }
    let enc = first.to_str().map(str::trim).unwrap_or("");
    if enc.eq_ignore_ascii_case("snappy") {
        Ok(remote::WireCompression::Snappy)
    } else if enc.eq_ignore_ascii_case("zstd") {
        Ok(remote::WireCompression::Zstd)
    } else {
        Err(reject())
    }
}
async fn write(S(app): S<Inlet>, h: HeaderMap, b: Bytes) -> Result<Response, Response> {
    let (ts, mt) = (now_ms(), SC::UNSUPPORTED_MEDIA_TYPE);
    let ct = hdr(&h, header::CONTENT_TYPE).unwrap_or("");
    let v = remote::version(ct).map_err(|e| (mt, e.to_string()).into_response())?;
    let comp = parse_rw_compression(&h)?;
    let max = app.max_body();
    let ex_mode = either!(Target &app.target;
        d => d.db.exemplar_config().mode;
        g => g.config.exemplars.mode
    );
    let job = decode_body(b, move |b| {
        remote::decode_with_exemplars_compressed(&b, v, comp, max, ex_mode)
    })
    .await;
    let dec = job.map_err(|e| storage_error(WriteError::Unavailable(e.to_string())))?;
    let v2e = |c, e: String| v2_headers((c, e).into_response(), &Outcome::default(), v);
    let decoded = match dec {
        Ok(d) => d,
        Err(e) => {
            if e.is::<remote::PayloadTooLarge>() {
                return Err(v2e(SC::PAYLOAD_TOO_LARGE, e.to_string()));
            }
            let msg = e.to_string();
            if ex_mode == crate::config::ExemplarMode::Reject
                && msg.contains("exemplars are rejected")
                && let access::Target::Local(d) = &app.target
            {
                d.db.record_rejected_exemplars(1);
            }
            return Err(v2e(SC::BAD_REQUEST, msg));
        }
    };
    if app.context().is_label_restricted()
        && !api::write_allowed_by_rbac(
            &decoded.batch,
            &decoded.exemplars,
            &app.context().label_filters,
        )
    {
        return Err(v2e(SC::FORBIDDEN, "write violates RBAC label scope".into()));
    }
    let (mut out, drop) = if decoded.batch.is_empty() {
        (Outcome::default(), 0)
    } else {
        app.write_ha(decoded.batch, ts, decoded.decoded_bytes)
            .await
            .map_err(|e| match e {
                WriteError::TooLarge | WriteError::MetadataTooLarge => {
                    v2e(SC::PAYLOAD_TOO_LARGE, e.to_string())
                }
                e => storage_error(e),
            })?
    };
    if let access::Target::Local(d) = &app.target {
        if decoded.exemplars_dropped > 0 {
            d.db.record_dropped_exemplars(decoded.exemplars_dropped);
        }
        if !decoded.exemplars.is_empty() {
            match d.db.record_exemplars_at(&decoded.exemplars, ts) {
                Ok(ex_out) => out.exemplars_written = ex_out.stored,
                Err(e) => return Err(v2e(SC::BAD_REQUEST, e.to_string())),
            }
        }
    }
    let mut r = if out.rejected > 0 {
        let why = out.first_error.as_deref().unwrap_or("invalid sample");
        let msg = format!("{} samples rejected: {why}", out.rejected);
        (SC::BAD_REQUEST, msg).into_response()
    } else {
        SC::NO_CONTENT.into_response()
    };
    if drop > 0 {
        r.headers_mut()
            .insert("x-zerometrics-ha-dropped", drop.into());
    }
    Ok(v2_headers(r, &out, v))
}

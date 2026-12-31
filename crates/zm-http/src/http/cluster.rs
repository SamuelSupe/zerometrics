use super::{
    api::{Cancel, Info, Params},
    *,
};
use crate::{
    cluster::{Gateway, wire::Scan},
    model,
};
use anyhow::Result;
use axum::extract::{Path, RawQuery};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

type Front = App<Arc<Gateway>>;
pub(super) fn routes(insert: bool) -> Router {
    let routes = Router::new()
        .route(
            "/metrics",
            get(|State(s): State<Front>| async move { s.db.prometheus() }),
        )
        .route(
            "/api/v1/status/cluster",
            get(|State(s): State<Front>| async move { success(s.db.status()) }),
        )
        .route("/api/v1/status/buildinfo", get(diagnostics::buildinfo));
    if insert {
        routes
            .route("/api/v1/write", post(write))
            .route("/v1/metrics", post(otlp::write))
    } else {
        routes
            .route("/api/v1/read", post(remote_read::cluster))
            .route(queries::CANCEL_PATH, post(queries::cancel))
            .route("/api/v1/query", get(execute).post(execute))
            .route("/api/v1/query_range", get(execute).post(execute))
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
            .route("/api/v1/series", get(series).post(series))
            .route("/api/v1/labels", get(names).post(names))
            .route("/api/v1/label/{name}/values", get(values).post(values))
            .route("/api/v1/metadata", get(metadata))
            .route("/api/v1/status/archive", get(archive))
            .route("/api/v1/status/queries", get(queries::status))
    }
}

fn unavailable(db: &Gateway, e: impl std::fmt::Display) -> Response {
    db.metrics().incomplete.fetch_add(1, Relaxed);
    tracing::warn!(error=%e,"incomplete cluster query");
    let mut r = error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "required data unavailable",
    );
    r.headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    r
}
async fn execute(
    State(app): State<Front>,
    State(q): State<crate::query::Query>,
    State(work): State<queries::Execution>,
) -> Response {
    let start = Instant::now();
    let stats = &app.db.stats;
    stats.queries.fetch_add(1, Relaxed);
    let response = match app
        .db
        .clone()
        .query(q, work.until, work.signal, work.permit)
        .await
    {
        Ok((status, body)) => api::response(status, body),
        Err(e)
            if matches!(
                e.downcast_ref::<crate::storage::object::ColdFailure>(),
                Some(crate::storage::object::ColdFailure::Quota)
            ) =>
        {
            crate::tenant::auth::Denied::Quota.into_response()
        }
        Err(e) if e.is::<crate::storage::SelectionLimit>() => {
            error(StatusCode::UNPROCESSABLE_ENTITY, "execution", e)
        }
        Err(e) => unavailable(&app.db, e),
    };
    stats
        .query_ns
        .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
    if !response.status().is_success() {
        stats.query_errors.fetch_add(1, Relaxed);
    }
    response
}

async fn series(State(a): State<Front>, RawQuery(q): RawQuery, b: Bytes) -> Response {
    info(a, Params::parse(q, b), Some(Info::Series)).await
}
async fn names(State(a): State<Front>, RawQuery(q): RawQuery, b: Bytes) -> Response {
    info(a, Params::parse(q, b), Some(Info::Names)).await
}
async fn values(
    State(a): State<Front>,
    Path(name): Path<String>,
    RawQuery(q): RawQuery,
    b: Bytes,
) -> Response {
    let name = match promql_api::normalize_label_name(&name) {
        Ok(n) => n,
        Err(e) => return error(StatusCode::BAD_REQUEST, "bad_data", e),
    };
    info(a, Params::parse(q, b), Some(Info::Values(name))).await
}
async fn metadata(State(a): State<Front>, RawQuery(q): RawQuery) -> Response {
    info(a, Params::parse(q, Bytes::new()), None).await
}
async fn info(app: Front, p: Params, kind: Option<Info>) -> Response {
    let make = || -> Result<_> {
        let Some(ref k) = kind else {
            let _ = promql_api::parse_metadata_limit(p.get("limit"), "limit")?;
            let _ =
                promql_api::parse_metadata_limit(p.get("limit_per_metric"), "limit_per_metric")?;
            return Ok((Scan::Metadata, 0));
        };
        let req = p.info_query(k)?;
        for s in &req.selectors {
            crate::query::parse_selector(s)?;
        }
        let scan = match k {
            Info::Series => Scan::Labels {
                selectors: req.selectors,
                lo: req.start,
                hi: req.end,
            },
            Info::Names => Scan::LabelNames {
                selectors: req.selectors,
                lo: req.start,
                hi: req.end,
            },
            Info::Values(name) => Scan::LabelValues {
                name: name.clone(),
                selectors: req.selectors,
                lo: req.start,
                hi: req.end,
            },
        };
        Ok((scan, req.limit))
    };
    let (spec, limit) = match make() {
        Ok(r) => r,
        Err(e) => return error(StatusCode::BAD_REQUEST, "bad_data", e),
    };
    let until = tokio::time::Instant::now() + Duration::from_secs(120);
    let cancel = Cancel(Arc::default());
    let work = async {
        let _permit = app.queries.acquire().await?;
        app.db.scan(spec, until, cancel.0.clone()).await
    };
    let data = match tokio::time::timeout_at(until, work).await {
        Ok(Ok(data)) => data,
        Ok(Err(e))
            if matches!(
                e.downcast_ref::<crate::storage::object::ColdFailure>(),
                Some(crate::storage::object::ColdFailure::Quota)
            ) =>
        {
            return crate::tenant::auth::Denied::Quota.into_response();
        }
        Ok(Err(e)) if e.is::<crate::storage::SelectionLimit>() => {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "execution", e);
        }
        Ok(Err(e)) => return unavailable(&app.db, e),
        Err(_) => return unavailable(&app.db, "metadata timed out"),
    };
    let Some(ref kind) = kind else {
        return match api::format_metadata(&p, &data.metadata) {
            Ok(r) => r,
            Err(e) => error(StatusCode::BAD_REQUEST, "bad_data", e),
        };
    };
    if matches!(kind, Info::Names | Info::Values(_)) {
        let take = if limit == 0 { usize::MAX } else { limit };
        let values: Vec<String> = data
            .derived
            .into_iter()
            .filter_map(|s| String::from_utf8(s).ok())
            .take(take)
            .collect();
        return success(values);
    }
    for row in &data.rows {
        if let Err(e) = model::check_key(&row.key) {
            return unavailable(&app.db, e);
        }
    }
    let derived = data
        .derived
        .into_iter()
        .filter_map(|s| String::from_utf8(s).ok());
    match api::format_info_keys(
        kind,
        limit,
        derived,
        data.rows.iter().map(|r| r.key.as_slice()),
        None,
    ) {
        Ok(r) => r,
        Err(e) => unavailable(&app.db, e),
    }
}

async fn archive(State(app): State<Front>) -> Response {
    let until = tokio::time::Instant::now() + Duration::from_secs(15);
    let cancel = Cancel(Arc::default());
    match app.db.scan(Scan::Archive, until, cancel.0.clone()).await {
        Ok(views) => {
            let shards = views
                .archives
                .iter()
                .map(|v| serde_json::from_slice::<serde_json::Value>(v))
                .collect::<std::result::Result<Vec<_>, _>>();
            match shards {
                Ok(shards) => success(serde_json::json!({"shards":shards})),
                Err(e) => unavailable(&app.db, e),
            }
        }
        Err(e) => unavailable(&app.db, e),
    }
}

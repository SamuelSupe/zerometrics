use super::*;
use crate::{
    model::{self, SeriesId},
    query::{self, Query},
    storage::Snapshot,
};
use anyhow::{Context, Result, ensure};
use axum::extract::{Path, RawQuery};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::Duration,
};

pub(super) struct Params(pub(super) Vec<(String, String)>);
impl Params {
    pub(super) fn parse(raw: Option<String>, body: Bytes) -> Self {
        Self(
            form_urlencoded::parse(&body)
                .chain(form_urlencoded::parse(
                    raw.as_deref().unwrap_or_default().as_bytes(),
                ))
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect(),
        )
    }
    pub(super) fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
    fn required(&self, name: &str) -> Result<&str> {
        self.get(name)
            .filter(|v| !v.is_empty())
            .with_context(|| format!("missing {name}"))
    }
    pub(super) fn limit(&self) -> Result<usize> {
        let Some(v) = self.get("limit").filter(|s| !s.is_empty()) else {
            return Ok(0);
        };
        let n: i64 = v
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid parameter \"limit\": {v:?}"))?;
        ensure!(
            n >= 0,
            "invalid parameter \"limit\": limit must be non-negative"
        );
        Ok(usize::try_from(n).unwrap_or(usize::MAX))
    }
    pub(super) fn at(&self, name: &str, default: i64) -> Result<i64> {
        match self.get(name).filter(|s| !s.is_empty()) {
            Some(v) => promql_api::parse_http_timestamp(v),
            None => Ok(default),
        }
    }
    pub(super) fn query(&self, range: bool, headers: &HeaderMap) -> Result<Query> {
        let mut options = BTreeMap::new();
        for name in [
            "start",
            "end",
            "time",
            "step",
            "timeout",
            "lookback_delta",
            "limit",
        ] {
            if let Some(v) = self.get(name) {
                options.insert(name, v);
            }
        }
        if let Some(v) = headers.get("x-prometheus-use-start-timestamps") {
            options.insert("start_header", v.to_str()?);
        }
        Query::from_http(
            self.get("query").unwrap_or(""),
            &options,
            range,
            now_ms(),
            self.get("stats").unwrap_or(""),
        )
    }
}

#[derive(Debug)]
enum MetadataQueryError {
    Canceled,
    Timeout,
}
impl std::fmt::Display for MetadataQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Canceled => "metadata query canceled",
            Self::Timeout => "metadata query timed out",
        })
    }
}
impl std::error::Error for MetadataQueryError {}
pub(super) struct Cancel(pub(super) Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

pub(super) async fn execute(
    State(app): State<App>,
    State(mut q): State<Query>,
    State(work): State<queries::Execution>,
) -> Response {
    let stats = app.db.stats();
    let start = Instant::now();
    stats.queries.fetch_add(1, Relaxed);
    let snapshot = app.db.snapshot();
    let signal = work.signal;
    let permit = work.permit;
    let until = work.until;
    q.timeout = until.saturating_duration_since(tokio::time::Instant::now());
    let response = if let Some(body) = app.range_cache.try_hit(&snapshot, &q, &signal) {
        q.profile.cache_hit.store(true, Relaxed);
        response(200, body)
    } else {
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            q.timeout = until.saturating_duration_since(tokio::time::Instant::now());
            app.range_cache.evaluate(snapshot, q, signal)
        })
        .await
        {
            Ok(Ok((code, body))) => response(code, body),
            Ok(Err(e)) => selection_error(e, StatusCode::INTERNAL_SERVER_ERROR, "internal"),
            Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e),
        }
    };
    stats
        .query_ns
        .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
    if !response.status().is_success() {
        stats.query_errors.fetch_add(1, Relaxed);
    }
    response
}
pub(super) fn response(code: u16, body: Bytes) -> Response {
    (
        StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

pub(super) enum Info {
    Series,
    Names,
    Values(String),
}

pub(super) struct InfoQuery {
    pub(super) selectors: Vec<String>,
    pub(super) start: i64,
    pub(super) end: i64,
    pub(super) limit: usize,
}

impl Params {
    pub(super) fn info_query(&self, kind: &Info) -> Result<InfoQuery> {
        let selectors: Vec<String> = self
            .0
            .iter()
            .filter(|(k, _)| k == "match[]")
            .map(|(_, v)| v.clone())
            .collect();
        ensure!(
            !matches!(kind, Info::Series) || !selectors.is_empty(),
            "no match[] parameter provided"
        );
        let start = self.at("start", i64::MIN)?;
        let end = self.at("end", i64::MAX)?;
        ensure!(end >= start, "end timestamp must not be before start time");
        let limit = self.limit()?;
        Ok(InfoQuery {
            selectors,
            start,
            end,
            limit,
        })
    }
}

pub(super) fn format_metadata<'a>(
    p: &Params,
    metadata: impl IntoIterator<Item = (&'a String, &'a model::Metadata)>,
) -> Result<Response> {
    let limit = match promql_api::parse_metadata_limit(p.get("limit"), "limit")? {
        None => usize::MAX,
        Some(n) if n < 0 => usize::MAX,
        Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
    };
    let _ = promql_api::parse_metadata_limit(p.get("limit_per_metric"), "limit_per_metric")?;
    let metric_filter = p.get("metric").filter(|s| !s.is_empty());
    Ok(success(
        metadata
            .into_iter()
            .filter(|(k, _)| metric_filter.is_none_or(|name| name == k.as_str()))
            .take(limit)
            .map(|(k, v)| (k, [v]))
            .collect::<BTreeMap<_, _>>(),
    ))
}

pub(super) fn format_info_keys<'a>(
    kind: &Info,
    limit: usize,
    derived_names: impl IntoIterator<Item = String>,
    keys: impl IntoIterator<Item = &'a [u8]>,
    max_series: Option<usize>,
) -> Result<Response> {
    let mut series = BTreeSet::new();
    let mut strings = BTreeSet::new();
    if matches!(kind, Info::Values(name) if name == model::NAME) {
        strings.extend(derived_names);
    }
    for key in keys {
        match kind {
            Info::Series => {
                series.insert(
                    model::labels(key)
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .collect::<BTreeMap<_, _>>(),
                );
                if let Some(max) = max_series {
                    ensure!(series.len() <= max, "series selection limit exceeded");
                }
            }
            Info::Names => {
                for (k, _) in model::labels(key) {
                    strings.insert(k.to_owned());
                }
            }
            Info::Values(name) => {
                let v = model::label(key, name);
                if !v.is_empty() {
                    strings.insert(v.to_owned());
                }
            }
        }
    }
    let take = if limit == 0 { usize::MAX } else { limit };
    if matches!(kind, Info::Series) {
        Ok(success(series.into_iter().take(take).collect::<Vec<_>>()))
    } else {
        Ok(success(strings.into_iter().take(take).collect::<Vec<_>>()))
    }
}

// Grafana probes both collections when opening Explore. Exemplar storage
// is disabled, but a malformed selector must still fail validation.
pub(super) async fn exemplars(RawQuery(raw): RawQuery, body: Bytes) -> Response {
    let p = Params::parse(raw, body);
    let check = || -> Result<()> {
        ensure!(
            p.at("start", i64::MIN)? <= p.at("end", i64::MAX)?,
            "end timestamp must not be before start timestamp"
        );
        query::validate_expr(p.required("query")?)
    };
    match check() {
        Ok(()) => success(serde_json::json!([])),
        Err(e) => error(StatusCode::BAD_REQUEST, "bad_data", e),
    }
}

pub(super) async fn series(
    State(app): State<App>,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    info(app, Params::parse(raw, body), Info::Series).await
}
pub(super) async fn names(
    State(app): State<App>,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    info(app, Params::parse(raw, body), Info::Names).await
}
pub(super) async fn values(
    State(app): State<App>,
    Path(name): Path<String>,
    RawQuery(raw): RawQuery,
    body: Bytes,
) -> Response {
    let name = match promql_api::normalize_label_name(&name) {
        Ok(n) => n,
        Err(e) => return error(StatusCode::BAD_REQUEST, "bad_data", e),
    };
    info(app, Params::parse(raw, body), Info::Values(name)).await
}
async fn info(app: App, p: Params, kind: Info) -> Response {
    let Ok(permit) = app.queries.acquire_owned().await else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "shutting down",
        );
    };
    let snapshot = app.db.snapshot();
    // Fast pure-in-memory path for /labels and /label/<name>/values (both unfiltered AND
    // match[]-filtered when non-blocking): skips spawn_blocking thread-hop, Vec<SeriesId>
    // materialization, BTreeSet construction, and serde_json::Value AST.
    if !matches!(kind, Info::Series) {
        let req = match p.info_query(&kind) {
            Ok(req) => req,
            Err(e) => return selection_error(e, StatusCode::BAD_REQUEST, "bad_data"),
        };
        let fast = if req.selectors.is_empty() {
            match &kind {
                Info::Values(name) => {
                    snapshot.try_fast_label_values_json(name, req.start, req.end, req.limit)
                }
                Info::Names => snapshot.try_fast_label_names_json(req.start, req.end, req.limit),
                Info::Series => Ok(None),
            }
        } else if !snapshot.has_rollups() {
            let compiled: Result<Vec<query::Selector>> = req
                .selectors
                .iter()
                .map(|s| query::compile_selector(s))
                .collect();
            let compiled = match compiled {
                Ok(c) => c,
                Err(e) => return selection_error(e, StatusCode::BAD_REQUEST, "bad_data"),
            };
            let sel_refs: Vec<(&[crate::catalog::Matcher], _)> = compiled
                .iter()
                .map(|sel| {
                    (sel.matchers.as_slice(), move |i: usize, v: &str| {
                        sel.matches(i, v)
                    })
                })
                .collect();
            match &kind {
                Info::Values(name) => snapshot.try_fast_label_values_matching_json(
                    name, &sel_refs, req.start, req.end, req.limit,
                ),
                Info::Names => snapshot
                    .try_fast_label_names_matching_json(&sel_refs, req.start, req.end, req.limit),
                Info::Series => Ok(None),
            }
        } else {
            Ok(None)
        };
        match fast {
            Ok(Some(body)) => {
                drop(permit);
                return response(200, Bytes::from(body));
            }
            Ok(None) => {}
            Err(e) => return selection_error(e, StatusCode::BAD_REQUEST, "bad_data"),
        }
    }
    let cancel = Cancel(Arc::default());
    let signal = cancel.0.clone();
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        select_info(snapshot, p, kind, &signal)
    })
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => selection_error(e, StatusCode::BAD_REQUEST, "bad_data"),
        Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e),
    }
}
fn select_info(
    snapshot: Snapshot,
    p: Params,
    kind: Info,
    cancelled: &AtomicBool,
) -> Result<Response> {
    let started = Instant::now();
    let check = || {
        ensure!(!cancelled.load(Relaxed), MetadataQueryError::Canceled);
        ensure!(
            started.elapsed() < Duration::from_secs(120),
            MetadataQueryError::Timeout
        );
        Ok(())
    };
    let req = p.info_query(&kind)?;
    let compiled: Vec<query::Selector> = req
        .selectors
        .iter()
        .map(|s| query::compile_selector(s))
        .collect::<Result<Vec<_>>>()?;
    let mut derived = BTreeSet::new();
    if snapshot.has_rollups() {
        for selector in &compiled {
            let extra = snapshot.derived(
                &selector.matchers,
                req.start,
                req.end,
                snapshot.config().query_memory_mib * 1024 * 1024,
                |i, v| selector.matches(i, v),
                check,
            )?;
            derived.extend(extra.into_iter().map(|(k, _)| k));
            ensure!(
                derived.len() <= snapshot.config().query_max_series,
                "too many derived series"
            );
        }
    }
    let sel_refs: Vec<(&[crate::catalog::Matcher], _)> = compiled
        .iter()
        .map(|sel| {
            (sel.matchers.as_slice(), move |i: usize, v: &str| {
                sel.matches(i, v)
            })
        })
        .collect();
    match &kind {
        Info::Values(name) => {
            let extra: Vec<Vec<u8>> = derived.into_iter().collect();
            let body = snapshot.label_values_matching_json(
                name, &sel_refs, req.start, req.end, req.limit, &extra, check,
            )?;
            return Ok(response(200, Bytes::from(body)));
        }
        Info::Names => {
            let extra: Vec<Vec<u8>> = derived.into_iter().collect();
            let body = snapshot.label_names_matching_json(
                &sel_refs, req.start, req.end, req.limit, &extra, check,
            )?;
            return Ok(response(200, Bytes::from(body)));
        }
        Info::Series => {
            if derived.is_empty()
                && let Some(body) = snapshot.try_series_matching_json(
                    &sel_refs,
                    req.start,
                    req.end,
                    req.limit,
                    snapshot.config().query_max_series,
                    check,
                )?
            {
                return Ok(response(200, Bytes::from(body)));
            }
        }
    }
    let mut ids: Vec<SeriesId> = vec![];
    for selector in &compiled {
        ids.extend(snapshot.try_matching(
            &selector.matchers,
            usize::MAX,
            |i, v| selector.matches(i, v),
            check,
        )?);
    }
    if !compiled.is_empty() {
        ids.sort_unstable();
        ids.dedup();
    }
    let mut present_keys: Vec<Vec<u8>> = derived.into_iter().collect();
    let max_series = snapshot.config().query_max_series;
    let mut present_ids: Vec<SeriesId> = Vec::new();
    for batch in ids.chunks(1024) {
        check()?;
        let present = snapshot.present(batch, req.start, req.end)?;
        present_ids.clear();
        for (&id, ok) in batch.iter().zip(present) {
            if ok {
                present_ids.push(id);
            }
        }
        if !present_ids.is_empty() {
            // Only decode keys for series actually present in [start, end].
            present_keys.extend(snapshot.keys(&present_ids));
            ensure!(
                present_keys.len() <= max_series + 1024 || snapshot.config().cluster_ha.is_some(),
                "series selection limit exceeded"
            );
        }
    }
    format_info_keys(
        &kind,
        req.limit,
        std::iter::empty(),
        present_keys.iter().map(Vec::as_slice),
        Some(max_series),
    )
}
pub(super) async fn metadata(State(app): State<App>, RawQuery(raw): RawQuery) -> Response {
    let p = Params::parse(raw, Bytes::new());
    let metadata = app.db.snapshot().metadata();
    match format_metadata(&p, &*metadata) {
        Ok(r) => r,
        Err(e) => error(StatusCode::BAD_REQUEST, "bad_data", e),
    }
}

pub(super) fn selection_error(
    error_value: anyhow::Error,
    status: StatusCode,
    kind: &str,
) -> Response {
    use crate::storage::{SelectionLimit, object::ColdFailure};
    if let Some(cold) = error_value.downcast_ref::<ColdFailure>() {
        return match cold {
            ColdFailure::Quota => error(StatusCode::TOO_MANY_REQUESTS, "execution", error_value),
            ColdFailure::Unavailable => {
                error(StatusCode::SERVICE_UNAVAILABLE, "unavailable", error_value)
            }
        };
    }
    if error_value.is::<SelectionLimit>() {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "execution", error_value);
    }
    if let Some(meta) = error_value.downcast_ref::<MetadataQueryError>() {
        return match meta {
            MetadataQueryError::Canceled => {
                error(StatusCode::SERVICE_UNAVAILABLE, "canceled", error_value)
            }
            MetadataQueryError::Timeout => {
                error(StatusCode::SERVICE_UNAVAILABLE, "timeout", error_value)
            }
        };
    }
    error(status, kind, error_value)
}

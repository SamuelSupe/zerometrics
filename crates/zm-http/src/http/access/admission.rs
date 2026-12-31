use super::*;
use crate::tenant::{NodeResources, auth::Grant};
use axum::body::{Body, HttpBody, to_bytes};
use serde_json::Value;

impl Access {
    pub fn local_queries(&self, grant: Grant, cancel: Option<&str>) -> Value {
        let limits = &self.platform().node_resources;
        let lane = self.lanes.lock().get(&grant.tenant).cloned();
        match lane.filter(|l| l.epoch == grant.auth_epoch) {
            Some(l) => l.tracker.lock().report(cancel, limits),
            None => queries::Tracker::default().report(cancel, limits),
        }
    }
}

impl Inlet {
    pub(in crate::http) fn limits(&self) -> &NodeResources {
        &self.access.platform().node_resources
    }
    fn node(&self) -> &str {
        match &self.access.backend {
            Backend::Cluster(h) => h.name(),
            Backend::Local(_) => "standalone",
        }
    }
    pub(in crate::http) async fn query_reports(
        &self,
        cancel: Option<&str>,
    ) -> Result<Vec<(String, Option<Value>)>, Denied> {
        let grant = self.context().grant;
        let target = cancel.and_then(|s| s.rsplit_once('.').map(|v| v.0));
        if target.is_none_or(|n| n == self.node()) {
            let mut reports = vec![(
                self.node().to_string(),
                Some(self.access.local_queries(grant, cancel)),
            )];
            if cancel.is_none()
                && let Backend::Cluster(h) = &self.access.backend
            {
                reports.extend(h.query_reports(grant, None).await?);
            }
            return Ok(reports);
        }
        match &self.access.backend {
            Backend::Cluster(h) => h.query_reports(grant, cancel).await,
            _ => Ok(vec![]),
        }
    }
}

async fn prepare(
    inlet: &Inlet,
    req: Request,
    kind: &str,
    live: &queries::Running,
    until: &mut tokio::time::Instant,
) -> Result<Request, Response> {
    if kind == "remote_read" {
        return Ok(req);
    }
    let (parts, body) = req.into_parts();
    let bytes = to_bytes(body, inlet.max_body()).await.map_err(|_| {
        error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "bad_data",
            "query body exceeds request limit",
        )
    })?;
    let p = api::Params::parse(parts.uri.query().map(str::to_owned), bytes);
    let q = p
        .query(kind == "range", &parts.headers)
        .map_err(|e| error(StatusCode::BAD_REQUEST, "bad_data", e))?;
    let (span, points) = q.extent();
    live.prepare(&q);
    let quota = &inlet.context().record.tenant.quotas;
    if quota.query_max_range_ms.is_some_and(|v| span > v)
        || quota.query_max_points.is_some_and(|v| points > v)
    {
        return Err(Denied::Quota.into_response());
    }
    *until = (*until).min(tokio::time::Instant::from_std(
        live.start + q.timeout.min(Duration::from_secs(120)),
    ));
    let mut req = Request::from_parts(parts, Body::empty());
    req.extensions_mut().insert(q);
    Ok(req)
}

pub(super) async fn dispatch(inlet: Inlet, req: Request, next: Next) -> Result<Response, Denied> {
    let kind = match req.uri().path() {
        "/api/v1/query" => "instant",
        "/api/v1/query_range" => "range",
        "/api/v1/read" => "remote_read",
        _ => return serve(&inlet, req, next, None).await,
    };
    let c = inlet.context();
    let limits = inlet.limits();
    let q = &c.record.tenant.quotas;
    let mut live = queries::Running::new(
        inlet.lane.tracker.clone(),
        inlet.node(),
        c.grant.request,
        kind,
        limits,
    );
    let max = limits
        .query_timeout_ms
        .min(q.query_timeout_ms.unwrap_or(u64::MAX))
        .min(c.grant.until.saturating_sub(now_ms()).max(0) as u64);
    let deadline = tokio::time::Instant::from_std(live.start + Duration::from_millis(max));
    let cancel = live.stop.clone();
    let work = async {
        let _tenant = inlet
            .lane
            .pending
            .try_acquire()
            .map_err(|_| Denied::Quota)?;
        let _node = inlet
            .access
            .pending
            .try_acquire()
            .map_err(|_| Denied::Quota)?;
        let mut until = deadline;
        let req = match prepare(&inlet, req, kind, &live, &mut until).await {
            Ok(req) => req,
            Err(r) => return Ok::<_, Denied>((r, false)),
        };
        match tokio::time::timeout_at(until, serve(&inlet, req, next, Some((&live, until)))).await {
            Ok(result) => result.map(|r| (r, false)),
            Err(_) => Ok((
                error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "timeout",
                    "query timed out",
                ),
                true,
            )),
        }
    };
    let (mut response, mut outcome) = tokio::select! {
        biased;
        _=cancel.wait()=>(error(StatusCode::SERVICE_UNAVAILABLE,"canceled","query canceled"),"canceled"),
        _=tokio::time::sleep_until(deadline)=>(error(StatusCode::SERVICE_UNAVAILABLE,"timeout","query timed out"),"timeout"),
        v=work=>match v{
            Ok((r,true))=>(r,"timeout"),
            Ok((r,false))=>(r,"finished"),
            Err(e)=>(e.into_response(),"error")
        }
    };
    let size = |response: &Response| {
        response.body().size_hint().exact().or_else(|| {
            response
                .headers()
                .get(header::CONTENT_LENGTH)?
                .to_str()
                .ok()?
                .parse()
                .ok()
        })
    };
    if response.status().is_success()
        && q.query_max_response_bytes
            .is_some_and(|limit| size(&response).is_none_or(|n| n > limit))
    {
        response = Denied::Quota.into_response();
    }
    if response.status() == StatusCode::TOO_MANY_REQUESTS {
        outcome = "rejected";
    } else if outcome == "finished" && !response.status().is_success() {
        outcome = "error";
    }
    live.status = Some(response.status().as_u16());
    live.outcome = outcome;
    live.bytes = size(&response).unwrap_or_default();
    if let Ok(id) = live.id.parse() {
        response.headers_mut().insert("x-zerometrics-query-id", id);
    }
    Ok(response)
}

//! Access is the only public protocol boundary.
use super::*;
use crate::cluster::wire::sha256;
use crate::ingest::Destination;
use crate::model::{Batch, Labels};
use crate::tenant::{
    Platform,
    auth::{Grant, TenantContext, Verifier},
    local::{Bound, Local},
    quota::{Candidate, Charge},
};
use axum::body::{HttpBody, to_bytes};
use axum::extract::{MatchedPath, Request, State as AxState};
use axum::middleware::{Next, from_fn_with_state};

type Reports = Vec<(String, Option<Value>)>;
type RunCtx<'a> = Option<(&'a queries::Running, TInstant, bool)>;
type WriteRes = Result<(Outcome, usize), WriteError>;
type PqlRes = Result<(Request, Duration), Response>;
type RespRes = Result<Response, Denied>;

pub(super) enum Backend {
    Local(Arc<Local>),
    Cluster(Arc<Hub>),
}
pub struct Access {
    pub(super) backend: Backend,
    pub(super) verifier: parking_lot::RwLock<Arc<Verifier>>,
    pub(super) node_resources: parking_lot::RwLock<NodeResources>,
    pub(super) reload: Arc<reload::ReloadState>,
    lanes: Mutex<BTreeMap<TenantId, Arc<Lane>>>,
    pending: Semaphore,
    meta_pending: Semaphore,
    pub(super) queries: Arc<Semaphore>,
    pub(super) meta_queries: Arc<Semaphore>,
    pub(super) started: Instant,
}
impl crate::cluster::LocalQueries for Access {
    fn local_queries(&self, g: Grant, c: Option<&str>) -> Value {
        Access::local_queries(self, g, c)
    }
}
pub(super) struct Lane {
    epoch: u64,
    pending: Semaphore,
    pub(super) tracker: TrackerRef,
    pub(super) cache: Arc<RangeCache>,
    stats: Arc<Stats>,
    slots: Arc<Semaphore>,
    c: [AtomicU64; 4], // [queued, limited, waiting, wait_ms]
}
#[derive(Clone)]
pub(super) enum Target {
    Local(Arc<Bound>),
    Cluster(Arc<Gateway>),
}
#[derive(Clone)]
pub struct Inlet {
    pub(super) target: Target,
    pub(super) lane: Arc<Lane>,
    pub(super) access: Arc<Access>,
}

fn map_denied(e: Denied) -> WriteError {
    if e == Denied::Quota {
        WriteError::Quota
    } else {
        WriteError::Unavailable(e.to_string())
    }
}
fn rem_ms(until: i64) -> u64 {
    until.saturating_sub(now_ms()).max(0) as u64
}
fn cap(v: Option<u64>, m: usize) -> usize {
    v.and_then(|n| n.try_into().ok()).map_or(m, |n| m.min(n))
}
fn try_sem(s: &Semaphore) -> Result<tokio::sync::SemaphorePermit<'_>, Denied> {
    s.try_acquire().map_err(|_| Denied::Quota)
}
async fn acq(s: &Arc<Semaphore>, lim: Duration) -> Result<OwnedSemaphorePermit, Denied> {
    let r = timeout(lim, s.clone().acquire_owned()).await;
    r.map_err(|_| Denied::Quota)?
        .map_err(|_| Denied::Unavailable)
}

impl Access {
    #[cfg(test)]
    pub(super) fn new(backend: Backend) -> Result<Arc<Self>> {
        Self::new_with_config_path(backend, None)
    }
    pub(super) fn new_with_config_path(
        backend: Backend,
        config_path: Option<std::path::PathBuf>,
    ) -> Result<Arc<Self>> {
        let (verifier, conc, nr) = either!(Backend &backend;
            n => (Verifier::new(&n.cfg.platform.auth)?, n.cfg.query_concurrency, n.cfg.platform.node_resources.clone());
            h => (h.deployment().verifier()?, h.config.query_concurrency, h.platform().node_resources.clone())
        );
        let q = nr.query_queue_capacity;
        let meta_conc = conc.max(8).saturating_mul(2);
        Ok(Arc::new(Self {
            backend,
            verifier: parking_lot::RwLock::new(Arc::new(verifier)),
            node_resources: parking_lot::RwLock::new(nr),
            reload: Arc::new(reload::ReloadState::new(config_path)),
            lanes: Default::default(),
            pending: Semaphore::new(q.saturating_add(conc)),
            meta_pending: Semaphore::new(q.saturating_add(meta_conc)),
            queries: Arc::new(Semaphore::new(conc)),
            meta_queries: Arc::new(Semaphore::new(meta_conc)),
            started: Instant::now(),
        }))
    }
    pub fn config(&self) -> &Config {
        either!(Backend &self.backend; n => &n.cfg; n => n.base())
    }
    pub fn live_config(&self) -> Config {
        either!(Backend &self.backend; n => n.live_config(); n => n.base().clone())
    }
    pub fn platform(&self) -> &Platform {
        either!(Backend &self.backend; n => &n.cfg.platform; n => n.platform())
    }
    pub fn limits(&self) -> NodeResources {
        self.node_resources.read().clone()
    }
    pub fn reload_state(&self) -> &Arc<reload::ReloadState> {
        &self.reload
    }
    pub fn authenticate(&self, h: &HeaderMap, action: Action) -> Result<Principal, Denied> {
        let v = self.verifier.read().clone();
        v.authenticate(h, action)
    }
    pub fn ready(&self) -> bool {
        either!(Backend &self.backend; n => n.ready(); n => n.ready())
    }
    pub fn local_queries(&self, g: Grant, cancel: Option<&str>) -> Value {
        let lim = self.limits();
        let l = self.lanes.lock().get(&g.tenant).cloned();
        match l.filter(|l| l.epoch == g.auth_epoch) {
            Some(l) => l.tracker.lock().report(cancel, &lim),
            None => queries::Tracker::default().report(cancel, &lim),
        }
    }
    fn lane(&self, ctx: &TenantContext) -> Result<Arc<Lane>, Denied> {
        let (mut lanes, g) = (self.lanes.lock(), ctx.grant);
        if let Some(l) = lanes.get(&g.tenant)
            && l.epoch >= g.auth_epoch
        {
            return if l.epoch == g.auth_epoch {
                Ok(l.clone())
            } else {
                Err(Denied::Forbidden)
            };
        }
        let (cfg, nr) = (self.live_config(), self.limits());
        let q = &ctx.record.tenant.quotas;
        let slots = cap(q.concurrent_queries, cfg.query_concurrency);
        let queued = cap(q.queued_queries, nr.query_queue_capacity);
        let m = cap(q.query_memory_mib, cfg.query_memory_mib);
        let mem = either!(Backend &self.backend; _ => m; _ => 0);
        let lane = Arc::new(Lane {
            epoch: g.auth_epoch,
            pending: Semaphore::new(queued.saturating_add(slots)),
            tracker: Default::default(),
            stats: Default::default(),
            c: Default::default(),
            slots: Arc::new(Semaphore::new(slots)),
            cache: Arc::new(RangeCache::new(mem)),
        });
        if let Some(old) = lanes.insert(g.tenant, lane.clone()) {
            old.tracker.lock().revoke();
        }
        self.rebalance(&lanes);
        Ok(lane)
    }
    pub(super) fn invalidate(&self, id: TenantId, epoch: u64) {
        let mut lanes = self.lanes.lock();
        if lanes.get(&id).is_some_and(|l| l.epoch < epoch)
            && let Some(old) = lanes.remove(&id)
        {
            old.tracker.lock().revoke();
        }
        self.rebalance(&lanes);
    }
    pub(super) fn rebalance_all(&self) {
        let lanes = self.lanes.lock();
        self.rebalance(&lanes);
    }
    fn rebalance(&self, lanes: &BTreeMap<TenantId, Arc<Lane>>) {
        if matches!(self.backend, Backend::Local(_)) {
            let share = RangeCache::limit(self.live_config().query_memory_mib) / lanes.len().max(1);
            lanes.values().for_each(|l| l.cache.resize(share));
        }
    }
    pub(super) fn usage(&self, id: TenantId) -> Value {
        let Some(l) = self.lanes.lock().get(&id).cloned() else {
            return json!({"queuedBytes": 0, "throttled": 0});
        };
        let (h, b, s) = l.cache.usage();
        json!({"queuedBytes": l.c[0].load(Relaxed), "throttled": l.c[1].load(Relaxed), "waitingQueries": l.c[2].load(Relaxed), "queueWaitMsTotal": l.c[3].load(Relaxed), "cacheBytes": b, "resultCacheHits": h, "resultCacheShifts": s})
    }
    async fn bind(self: &Arc<Self>, p: Principal) -> Result<Inlet, Denied> {
        let (target, lane) = match &self.backend {
            Backend::Local(n) => {
                let b = Arc::new(n.bind(p).await?);
                let l = self.lane(&b.context)?;
                (Target::Local(b), l)
            }
            Backend::Cluster(h) => {
                let c = h.resolve(p).await?;
                let l = self.lane(&c)?;
                (Target::Cluster(h.bind(c, l.stats.clone())), l)
            }
        };
        Ok(Inlet {
            target,
            lane,
            access: self.clone(),
        })
    }
    pub async fn writer(self: &Arc<Self>, h: &HeaderMap) -> Result<Inlet, Denied> {
        self.bind(self.authenticate(h, Action::Write)?).await
    }
    pub(super) fn routes(self: &Arc<Self>, data: Router, manage: bool) -> Router {
        let lim = DefaultBodyLimit::max(self.config().max_request_mib << 20);
        let auth = from_fn_with_state(self.clone(), authorize);
        let data = data
            .route("/-/reload", post(reload::handle_reload))
            .layer(lim)
            .route_layer(auth);
        let a = self.clone();
        let ready = move || async move {
            let unav = (SC::SERVICE_UNAVAILABLE, "service unavailable\n");
            if a.ready() { (SC::OK, "ready\n") } else { unav }
        };
        let base = routes!(Router::new();
            "/-/healthy" => get(|| async { "healthy\n" }),
            "/-/ready" => get(ready),
            "/" => get(ui::index),
            "/ui" => get(ui::index),
            "/ui/" => get(ui::index),
        );
        base.merge(data)
            .merge(control::routes(self.clone(), manage))
    }
}

impl Inlet {
    pub fn max_body(&self) -> usize {
        self.config().max_request_mib << 20
    }
    pub(super) fn db(&self) -> &Database {
        either!(Target &self.target; b => &b.db; _ => unreachable!())
    }
    pub(super) fn gw(&self) -> &Arc<Gateway> {
        either!(Target &self.target; _ => unreachable!(); g => g)
    }
    pub(super) fn context(&self) -> &TenantContext {
        either!(Target &self.target; b => &b.context; g => &g.context)
    }
    pub(super) fn limits(&self) -> NodeResources {
        self.access.limits()
    }
    fn node(&self) -> &str {
        either!(Backend &self.access.backend; _ => "standalone"; h => h.name())
    }
    pub(super) async fn query_reports(&self, cancel: Option<&str>) -> Result<Reports, Denied> {
        let g = self.context().grant;
        let tgt = cancel.and_then(|s| s.rsplit_once('.').map(|v| v.0));
        if tgt.is_none_or(|n| n == self.node()) {
            let r = self.access.local_queries(g, cancel);
            let mut out = vec![(self.node().into(), Some(r))];
            if cancel.is_none()
                && let Backend::Cluster(h) = &self.access.backend
            {
                out.extend(h.query_reports(g, None).await?);
            }
            return Ok(out);
        }
        either!(Backend &self.access.backend; _ => Ok(vec![]); h => h.query_reports(g, cancel).await)
    }
    async fn charge(&self, op: Charge) -> Result<(), Denied> {
        let c = self.context();
        let res = either!(Backend &self.access.backend; n => n.charge(c, op).await; n => n.charge(c, op).await);
        if res == Err(Denied::Quota) {
            self.lane.c[1].fetch_add(1, Relaxed);
        }
        res
    }
    pub(super) async fn ha(&self, mut batch: Batch) -> Result<(Batch, usize), WriteError> {
        let (Backend::Local(node), Some(pol)) =
            (&self.access.backend, &self.context().record.tenant.ha)
        else {
            return Ok((batch, 0));
        };
        let (cl, rl) = (&pol.cluster_label, &pol.replica_label);
        let (mut idx, mut cands, mut assign) = (hashbrown::HashMap::new(), Vec::new(), Vec::new());
        for pts in batch.points.chunk_by(|a, b| a.key == b.key) {
            let key = batch.key_bytes(pts[0].key);
            let (g, r) = (model::label(key, cl), model::label(key, rl));
            if g.is_empty() || r.is_empty() {
                assign.push(None);
                continue;
            }
            let i = *idx.entry((g, r)).or_insert_with(|| {
                let (group, replica) = (sha256(g.as_bytes()), sha256(r.as_bytes()));
                cands.push(Candidate {
                    group,
                    replica,
                    samples: 0,
                });
                cands.len() - 1
            });
            if i >= 65536 {
                return Err(WriteError::TooLarge);
            }
            cands[i].samples += pts.len() as u64;
            assign.push(Some(i));
        }
        drop(idx);
        if cands.is_empty() {
            return Ok((batch, 0));
        }
        let n = cands.len();
        let res = node.elect(self.context().grant, cands).await;
        let elected = res.map_err(map_denied)?;
        if elected.len() != n {
            return Err(WriteError::Unavailable(
                "incomplete collector election".into(),
            ));
        }
        let meta = std::mem::take(&mut batch.metadata);
        let (mut out, mut dropped, mut acc) = (Batch::default(), 0, BTreeSet::new());
        let big = |_| WriteError::TooLarge;
        for (pts, src) in batch.points.chunk_by(|a, b| a.key == b.key).zip(assign) {
            if src.is_some_and(|i| !elected[i]) {
                dropped += pts.len();
                continue;
            }
            let key = batch.key_bytes(pts[0].key);
            if !meta.is_empty() {
                acc.insert(model::label(key, model::NAME));
            }
            let new = if src.is_some() {
                let mut ls: Labels<'_> = model::labels(key).filter(|(k, _)| k != rl).collect();
                out.key(&mut ls)
            } else {
                out.canonical_key(key)
            }
            .map_err(big)?;
            for p in pts {
                out.push(new, batch.sample(p)).map_err(big)?;
            }
        }
        let keep = |(k, _): &(String, _)| dropped == 0 || acc.contains(k.as_str());
        out.metadata = meta.into_iter().filter(keep).collect();
        Ok((out, dropped))
    }
    pub(super) async fn write_ha(&self, b: Batch, ts: i64, bytes: usize) -> WriteRes {
        if self.context().is_label_restricted()
            && !api::batch_matches_rbac(&b, &self.context().label_filters)
        {
            return Err(WriteError::Unavailable(
                "write violates RBAC label scope".into(),
            ));
        }
        let (batch, dropped) = self.ha(b).await?;
        if dropped > 0 && batch.is_empty() {
            return Ok((Outcome::default(), dropped));
        }
        let q = &self.context().record.tenant.quotas;
        let charge = batch.byte_size().max(batch.journal_bound()) as u64;
        let cap_q = q.queued_bytes;
        let fits = |n: u64| {
            n.checked_add(charge)
                .filter(|s| cap_q.is_none_or(|m| *s <= m))
        };
        if self.lane.c[0].try_update(Relaxed, Relaxed, fits).is_err() {
            self.lane.c[1].fetch_add(1, Relaxed);
            return Err(WriteError::Quota);
        }
        let (g, mut res) = (self.context().grant, Reservation(None));
        let queue = Queue::Write(self.lane.clone(), charge);
        if [q.samples_per_second, q.decoded_bytes_per_second, cap_q]
            .iter()
            .any(Option::is_some)
        {
            if cap_q.is_some() {
                res.0 = Some(self.clone());
            }
            let op = Charge::Write {
                id: g.request,
                expires: g.until,
                queued: charge,
                samples: batch.len() as u64,
                decoded: bytes as u64,
            };
            self.charge(op).await.map_err(|e| {
                if e == Denied::Quota {
                    res.0 = None;
                }
                map_denied(e)
            })?;
        }
        let out = match &self.target {
            Target::Local(d) => {
                let o = d.db.write_at(batch, ts).await?;
                res.release().await;
                o
            }
            Target::Cluster(d) => {
                d.submit(batch, ts, async move {
                    res.release().await;
                    drop(queue);
                })
                .await?
            }
        };
        let cap = q.registered_series.is_some() || q.new_series_per_second.is_some();
        let active_lim = out.first_error.as_deref() == Some("active series limit reached");
        if cap && out.rejected > 0 && out.inserted + out.duplicate == 0 && active_lim {
            self.lane.c[1].fetch_add(1, Relaxed);
            return Err(WriteError::Quota);
        }
        Ok((out, dropped))
    }
}

enum Queue<'a> {
    Write(Arc<Lane>, u64),
    Waiting(&'a AtomicU64),
}
impl Drop for Queue<'_> {
    fn drop(&mut self) {
        match self {
            Self::Write(l, b) => l.c[0].fetch_sub(*b, Relaxed),
            Self::Waiting(c) => c.fetch_sub(1, Relaxed),
        };
    }
}
impl Destination for Inlet {
    fn config(&self) -> &Config {
        either!(Target &self.target; d => d.db.config(); d => &d.config)
    }
    fn exemplar_db(&self) -> Option<&Database> {
        if self.context().is_label_restricted() {
            return None;
        }
        match &self.target {
            Target::Local(d) => Some(&d.db),
            Target::Cluster(_) => None,
        }
    }
    async fn write_decoded(&self, b: Batch, ts: i64, bytes: usize) -> Result<Outcome, WriteError> {
        Ok(self.write_ha(b, ts, bytes).await?.0)
    }
}
struct Reservation(Option<Inlet>);
impl Reservation {
    async fn send(i: Inlet) {
        let id = i.context().grant.request;
        let _ = i.charge(Charge::Release { id }).await;
    }
    async fn release(&mut self) {
        if let Some(i) = self.0.take() {
            Self::send(i).await;
        }
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(i) = self.0.take()
            && let Ok(h) = tokio::runtime::Handle::try_current()
        {
            h.spawn(Self::send(i));
        }
    }
}

fn matched_path(req: &Request) -> &str {
    let p = req.extensions().get::<MatchedPath>();
    p.map_or(req.uri().path(), MatchedPath::as_str)
}
async fn authorize(AxState(a): AxState<Arc<Access>>, req: Request, next: Next) -> RespRes {
    let act = match matched_path(&req) {
        "/api/v1/write" | "/v1/metrics" => Action::Write,
        "/api/v1/status/cluster" | "/metrics" | "/-/reload" | "/api/v1/admin/cluster/scale" => {
            Action::Platform
        }
        "/api/v1/status/archive" => Action::Archive,
        "/api/v1/admin/tsdb/checkpoint"
        | queries::CANCEL_PATH
        | "/api/v1/status/queries"
        | "/api/v1/status/config"
        | "/api/v1/status/tiers"
        | "/api/v1/status/tsdb"
        | "/api/v1/status/cardinality" => Action::Operate,
        _ => Action::Read,
    };
    let principal = a.authenticate(req.headers(), act)?;
    // Label-scoped RBAC roles only govern series-level Read/Write paths; never permit
    // label-restricted principals to access tenant-wide or platform-wide diagnostic/admin routes.
    if principal.is_label_restricted() && !matches!(act, Action::Read | Action::Write) {
        return Err(Denied::Forbidden);
    }
    let inlet = a.bind(principal).await?;
    let (rev, rej) = either!(Target &inlet.target; b => (b.revocation.clone(), Denied::Forbidden); g => (g.read_revocation(), Denied::Unavailable));
    if let Some(mut r) = rev {
        tokio::select! { biased; _ = r.changed() => Err(rej), v = dispatch(inlet, req, next) => v }
    } else {
        dispatch(inlet, req, next).await
    }
}

async fn parse_promql(i: &Inlet, req: Request, rng: bool, live: &queries::Running) -> PqlRes {
    let (parts, body) = req.into_parts();
    let Ok(bytes) = to_bytes(body, i.max_body()).await else {
        let m = "query body exceeds request limit";
        return Err(error(SC::PAYLOAD_TOO_LARGE, "bad_data", m));
    };
    let p = api::Params::parse(parts.uri.query().map(str::to_owned), bytes);
    let mut q = p.query(rng, &parts.headers).map_err(bad)?;
    if i.context().is_label_restricted() {
        let scopes = api::to_rbac_scopes(&i.context().label_filters);
        // Validate syntax first so syntax errors remain HTTP 400 while RBAC denials return 403.
        zm_promql::parse_expr(&q.expr).map_err(bad)?;
        q.expr = zm_promql::rbac::enforce_promql_rbac(&q.expr, &scopes)
            .map_err(|e| error(SC::FORBIDDEN, "forbidden", e))?;
        q.rbac_scope_hash = api::rbac_scope_hash(&scopes);
    }
    let (span, pts) = q.extent();
    live.prepare(&q);
    let lim = &i.context().record.tenant.quotas;
    if lim.query_max_range_ms.is_some_and(|v| span > v)
        || lim.query_max_points.is_some_and(|v| pts > v)
    {
        return Err(Denied::Quota.into_response());
    }
    let cap = q.timeout.min(Duration::from_secs(120));
    let mut req = Request::from_parts(parts, Body::empty());
    req.extensions_mut().insert(q);
    Ok((req, cap))
}

fn is_meta_kind(kind: &str) -> bool {
    matches!(
        kind,
        "series" | "labels" | "label_values" | "metadata" | "exemplars"
    )
}

async fn dispatch(inlet: Inlet, req: Request, next: Next) -> RespRes {
    let kind = match matched_path(&req) {
        "/api/v1/query" => "instant",
        "/api/v1/query_range" => "range",
        "/api/v1/query_exemplars" => "exemplars",
        "/api/v1/read" => "remote_read",
        "/api/v1/series" => "series",
        "/api/v1/labels" => "labels",
        "/api/v1/metadata" => "metadata",
        p if p.starts_with("/api/v1/label/") && p.ends_with("/values") => "label_values",
        _ => return serve(&inlet, req, next, None).await,
    };
    let is_meta = is_meta_kind(kind);
    let (c, lim) = (inlet.context(), inlet.limits());
    let q = &c.record.tenant.quotas;
    let tr = inlet.lane.tracker.clone();
    let mut live = queries::Running::new(tr, inlet.node(), c.grant.request, kind, &lim);
    let qmax = q.query_timeout_ms.unwrap_or(u64::MAX);
    let max = lim.query_timeout_ms.min(qmax).min(rem_ms(c.grant.until));
    let deadline = TInstant::from_std(live.start + Duration::from_millis(max));
    let cancel = live.stop.clone();
    let work = async {
        let _t = try_sem(&inlet.lane.pending)?;
        let _n = try_sem(if is_meta {
            &inlet.access.meta_pending
        } else {
            &inlet.access.pending
        })?;
        let (mut req, mut until) = (req, deadline);
        if matches!(kind, "instant" | "range") {
            let (r, cap) = match parse_promql(&inlet, req, kind == "range", &live).await {
                Ok(v) => v,
                Err(r) => return Ok::<_, Denied>((r, false)),
            };
            (req, until) = (r, until.min(TInstant::from_std(live.start + cap)));
        }
        match timeout_at(
            until,
            serve(&inlet, req, next, Some((&live, until, is_meta))),
        )
        .await
        {
            Ok(res) => res.map(|r| (r, false)),
            Err(_) => Ok((unavail("timeout", "query timed out"), true)),
        }
    };
    let (mut resp, mut out) = tokio::select! {
        biased;
        _ = cancel.wait() => (unavail("canceled", "query canceled"), "canceled"),
        _ = sleep_until(deadline) => (unavail("timeout", "query timed out"), "timeout"),
        v = work => match v {
            Ok((r, true)) => (r, "timeout"),
            Ok((r, false)) => (r, "finished"),
            Err(e) => (e.into_response(), "error"),
        },
    };
    let cl = |r: &Response| hdr(r.headers(), header::CONTENT_LENGTH)?.parse().ok();
    let size = |r: &Response| r.body().size_hint().exact().or_else(|| cl(r));
    let max_b = q.query_max_response_bytes;
    if resp.status().is_success() && max_b.is_some_and(|m| size(&resp).is_none_or(|n| n > m)) {
        resp = Denied::Quota.into_response();
    }
    if resp.status() == SC::TOO_MANY_REQUESTS {
        out = "rejected";
    } else if out == "finished" && !resp.status().is_success() {
        out = "error";
    }
    (live.status, live.outcome, live.bytes) =
        (Some(resp.status().as_u16()), out, size(&resp).unwrap_or(0));
    if let Ok(id) = live.id.parse() {
        resp.headers_mut().insert("x-zerometrics-query-id", id);
    }
    Ok(resp)
}

async fn serve(i: &Inlet, mut req: Request, next: Next, run: RunCtx<'_>) -> RespRes {
    let (c, mut res, mut permit) = (i.context(), Reservation(None), None);
    let (g, q) = (c.grant, &c.record.tenant.quotas);
    let (id, expires) = (g.request, g.until);
    if g.action == Action::Read && (q.concurrent_queries.is_some() || q.meter_reads()) {
        let (lane, start) = (&i.lane, Instant::now());
        let lim = Duration::from_millis(q.query_queue_timeout_ms.unwrap_or(0).min(rem_ms(expires)));
        lane.c[2].fetch_add(1, Relaxed);
        let _w = Queue::Waiting(&lane.c[2]);
        let queued = q.concurrent_queries.is_some() && q.queued_queries.is_some();
        if queued {
            res.0 = Some(i.clone());
            i.charge(Charge::Queue { id, expires }).await?;
        }
        if q.concurrent_queries.is_some() {
            let p = acq(&lane.slots, lim).await.inspect_err(|e| {
                if *e == Denied::Quota {
                    lane.c[1].fetch_add(1, Relaxed);
                }
            })?;
            permit = Some(p);
        }
        loop {
            res.0 = Some(i.clone());
            match i.charge(Charge::Query { id, expires }).await {
                Err(Denied::Quota) => {
                    if !queued {
                        res.0 = None;
                    }
                    if start.elapsed() >= lim {
                        return Err(Denied::Quota);
                    }
                    let wait = Duration::from_millis(25).min(lim.saturating_sub(start.elapsed()));
                    sleep(wait).await;
                }
                r => {
                    r?;
                    break;
                }
            }
        }
        lane.c[3].fetch_add(start.elapsed().as_millis() as u64, Relaxed);
    }
    let ext = req.extensions_mut();
    if let Some((live, until, is_meta)) = run {
        let rem = until.saturating_duration_since(TInstant::now());
        let lim = q.query_queue_timeout_ms.map_or(rem, |v| {
            Duration::from_millis(v).saturating_sub(live.start.elapsed())
        });
        let sem = if is_meta {
            &i.access.meta_queries
        } else {
            &i.access.queries
        };
        let gp = acq(sem, lim).await?;
        let ver = either!(Target &i.target; b => b.db.snapshot().version(); gw => gw.version());
        live.execute(ver);
        let ex = queries::Execution(live.profile(), live.stop.flag.clone(), until, Arc::new(gp));
        ext.insert(ex);
    }
    ext.insert(Inlet::clone(i));
    let rem = Duration::from_millis(rem_ms(expires));
    let resp = timeout(rem, next.run(req)).await;
    let resp = resp.map_err(|_| Denied::Unavailable)?;
    res.release().await;
    drop(permit);
    if g.action != Action::Write {
        either!(Backend &i.access.backend; n => n.current(c).then_some(()).ok_or(Denied::Forbidden)?; n => n.current(c).await?);
    }
    Ok(resp)
}

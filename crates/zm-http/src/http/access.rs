//! Access is the only public protocol boundary. No database or cache is
//! selected until the caller, the canonical header and the directory agree.
use super::*;
use crate::{
    cluster::{Gateway, Hub},
    config::Config,
    ingest::Destination,
    model::Batch,
    storage::Stats,
    tenant::{
        Platform, TenantId,
        auth::{Action, Denied, Principal, TenantContext, Verifier},
        local::{Bound, Local},
        quota::Charge,
    },
};
use axum::{
    extract::Request,
    middleware::{Next, from_fn_with_state},
};
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};

mod admission;
mod ha;
use admission::dispatch;

pub(super) enum Backend {
    Local(Arc<Local>),
    Cluster(Arc<Hub>),
}
pub struct Access {
    pub(super) backend: Backend,
    pub(super) verifier: Verifier,
    lanes: Mutex<BTreeMap<TenantId, Arc<Lane>>>,
    pending: Semaphore,
    queries: Arc<Semaphore>,
    pub(super) started: Instant,
}

impl crate::cluster::LocalQueries for Access {
    fn local_queries(
        &self,
        grant: crate::tenant::auth::Grant,
        cancel: Option<&str>,
    ) -> serde_json::Value {
        Access::local_queries(self, grant, cancel)
    }
}
struct Lane {
    epoch: u64,
    pending: Semaphore,
    tracker: Arc<Mutex<queries::Tracker>>,
    cache: Arc<crate::query::RangeCache>,
    stats: Arc<Stats>,
    slots: Arc<Semaphore>,
    queued: AtomicU64,
    limited: AtomicU64,
    waiting: AtomicU64,
    wait_ms: AtomicU64,
}
#[derive(Clone)]
enum Target {
    Local(Arc<Bound>),
    Cluster(Arc<Gateway>),
}
#[derive(Clone)]
pub struct Inlet {
    target: Target,
    lane: Arc<Lane>,
    access: Arc<Access>,
}
impl Access {
    pub(super) fn new(backend: Backend) -> anyhow::Result<Arc<Self>> {
        let (authentication, concurrency) = match &backend {
            Backend::Local(n) => (&n.cfg.platform.auth, n.cfg.query_concurrency),
            Backend::Cluster(n) => (&n.platform().auth, n.config.query_concurrency),
        };
        let verifier = match &backend {
            Backend::Local(_) => Verifier::new(authentication)?,
            Backend::Cluster(h) => h.deployment().verifier()?,
        };
        let queue = match &backend {
            Backend::Local(n) => n.cfg.platform.node_resources.query_queue_capacity,
            Backend::Cluster(n) => n.platform().node_resources.query_queue_capacity,
        };
        Ok(Arc::new(Self {
            backend,
            pending: Semaphore::new(queue.saturating_add(concurrency)),
            verifier,
            lanes: Default::default(),
            queries: Arc::new(Semaphore::new(concurrency)),
            started: Instant::now(),
        }))
    }
    pub fn config(&self) -> &Config {
        match &self.backend {
            Backend::Local(n) => &n.cfg,
            Backend::Cluster(n) => n.base(),
        }
    }
    pub fn platform(&self) -> &Platform {
        match &self.backend {
            Backend::Local(n) => &n.cfg.platform,
            Backend::Cluster(n) => n.platform(),
        }
    }
    pub fn ready(&self) -> bool {
        match &self.backend {
            Backend::Local(n) => n.ready(),
            Backend::Cluster(n) => n.ready(),
        }
    }
    fn lane(&self, context: &TenantContext) -> Result<Arc<Lane>, Denied> {
        let mut lanes = self.lanes.lock();
        let grant = context.grant;
        if let Some(lane) = lanes.get(&grant.tenant)
            && lane.epoch >= grant.auth_epoch
        {
            // A stale bind finishing after a new epoch must not evict
            // the new tracker, cancel its work or resurrect its old cache.
            return if lane.epoch == grant.auth_epoch {
                Ok(lane.clone())
            } else {
                Err(Denied::Forbidden)
            };
        }
        let config = self.config();
        let q = &context.record.tenant.quotas;
        let slots = q
            .concurrent_queries
            .unwrap_or(config.query_concurrency as u64)
            .min(config.query_concurrency as u64);
        let slots_usize = usize::try_from(slots).unwrap_or(usize::MAX);
        let capacity = config.query_memory_mib.min(
            q.query_memory_mib
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(usize::MAX),
        );
        let queued_cap = self.platform().node_resources.query_queue_capacity.min(
            q.queued_queries
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(usize::MAX),
        );
        let lane = Arc::new(Lane {
            epoch: grant.auth_epoch,
            pending: Semaphore::new(queued_cap.saturating_add(slots_usize)),
            tracker: Default::default(),
            stats: Default::default(),
            queued: AtomicU64::new(0),
            limited: AtomicU64::new(0),
            waiting: AtomicU64::new(0),
            wait_ms: AtomicU64::new(0),
            slots: Arc::new(Semaphore::new(slots_usize)),
            cache: Arc::new(crate::query::RangeCache::new(capacity)),
        });
        if let Some(old) = lanes.insert(grant.tenant, lane.clone()) {
            old.tracker.lock().revoke();
        }
        self.rebalance_results(&lanes);
        Ok(lane)
    }
    pub(super) fn invalidate(&self, id: TenantId, epoch: u64) {
        let mut lanes = self.lanes.lock();
        if lanes.get(&id).is_some_and(|l| l.epoch < epoch)
            && let Some(old) = lanes.remove(&id)
        {
            old.tracker.lock().revoke();
        }
        self.rebalance_results(&lanes);
    }
    fn rebalance_results(&self, lanes: &BTreeMap<TenantId, Arc<Lane>>) {
        if matches!(self.backend, Backend::Local(_)) {
            let total = crate::query::RangeCache::limit(self.config().query_memory_mib);
            let share = total / lanes.len().max(1);
            for lane in lanes.values() {
                lane.cache.resize(share);
            }
        }
    }
    pub(super) fn usage(&self, id: TenantId) -> serde_json::Value {
        self.lanes.lock().get(&id).map_or_else(||serde_json::json!({"queuedBytes":0,"throttled":0}),|l|{
            let(hits,bytes,shifts)=l.cache.usage();
            serde_json::json!({"queuedBytes":l.queued.load(Relaxed),"throttled":l.limited.load(Relaxed),
                "waitingQueries":l.waiting.load(Relaxed),"queueWaitMsTotal":l.wait_ms.load(Relaxed),
                "cacheBytes":bytes,"resultCacheHits":hits,"resultCacheShifts":shifts})
        })
    }
    async fn bind(self: &Arc<Self>, p: Principal) -> Result<Inlet, Denied> {
        let (target, lane) = match &self.backend {
            Backend::Local(n) => {
                let b = n.bind(p).await?;
                let lane = self.lane(&b.context)?;
                (Target::Local(Arc::new(b)), lane)
            }
            Backend::Cluster(hub) => {
                let c = hub.resolve(p).await?;
                let lane = self.lane(&c)?;
                (Target::Cluster(hub.bind(c, lane.stats.clone())), lane)
            }
        };
        Ok(Inlet {
            target,
            lane,
            access: self.clone(),
        })
    }
    pub async fn writer(self: &Arc<Self>, headers: &HeaderMap) -> Result<Inlet, Denied> {
        self.bind(self.verifier.authenticate(headers, Action::Write)?)
            .await
    }
    pub(super) fn routes(self: &Arc<Self>, data: Router, manage: bool) -> Router {
        let data = data
            .layer(DefaultBodyLimit::max(self.config().max_request_mib << 20))
            .route_layer(from_fn_with_state(self.clone(), authorize));
        let access = self.clone();
        let mut router = Router::new()
            .route("/-/healthy", get(|| async { "healthy\n" }))
            .route(
                "/-/ready",
                get(move || async move {
                    if access.ready() {
                        (StatusCode::OK, "ready\n")
                    } else {
                        (StatusCode::SERVICE_UNAVAILABLE, "service unavailable\n")
                    }
                }),
            )
            .merge(data);
        if manage {
            router = router.merge(super::control::routes(self.clone()));
        } else {
            router = router.merge(super::control::ingress(self.clone()));
        }
        router
    }
}
impl Inlet {
    pub fn max_body(&self) -> usize {
        self.config().max_request_mib << 20
    }
    pub(super) fn context(&self) -> &TenantContext {
        match &self.target {
            Target::Local(b) => &b.context,
            Target::Cluster(g) => &g.context,
        }
    }
    fn app<D>(&self, db: D) -> App<D> {
        App {
            db,
            started: self.access.started,
            queries: self.access.queries.clone(),
            range_cache: self.lane.cache.clone(),
            tracker: self.lane.tracker.clone(),
        }
    }
    async fn check(&self) -> Result<(), Denied> {
        let c = self.context();
        match &self.access.backend {
            Backend::Local(n) => {
                if n.current(c) {
                    Ok(())
                } else {
                    Err(Denied::Forbidden)
                }
            }
            Backend::Cluster(n) => n.current(c).await,
        }
    }
    async fn charge(&self, op: Charge) -> Result<(), Denied> {
        let c = self.context();
        let result = match &self.access.backend {
            Backend::Local(n) => n.charge(c, op).await,
            Backend::Cluster(n) => n.charge(c, op).await,
        };
        if result == Err(Denied::Quota) {
            self.lane.limited.fetch_add(1, Relaxed);
        }
        result
    }
}
enum Queue<'a> {
    Write(Arc<Lane>, u64),
    Waiting(&'a AtomicU64),
}
impl Drop for Queue<'_> {
    fn drop(&mut self) {
        match self {
            Self::Write(lane, bytes) => lane.queued.fetch_sub(*bytes, Relaxed),
            Self::Waiting(count) => count.fetch_sub(1, Relaxed),
        };
    }
}
impl Destination for Inlet {
    fn config(&self) -> &Config {
        match &self.target {
            Target::Local(d) => d.db.config(),
            Target::Cluster(d) => &d.config,
        }
    }
    async fn write_decoded(
        &self,
        batch: Batch,
        received: i64,
        decoded_bytes: usize,
    ) -> Result<Outcome, WriteError> {
        let q = &self.context().record.tenant.quotas;
        let charge = batch.byte_size().max(batch.journal_bound()) as u64;
        if self
            .lane
            .queued
            .try_update(Relaxed, Relaxed, |n| {
                n.checked_add(charge)
                    .filter(|sum| q.queued_bytes.is_none_or(|max| *sum <= max))
            })
            .is_err()
        {
            self.lane.limited.fetch_add(1, Relaxed);
            return Err(WriteError::Quota);
        }
        let queue = Queue::Write(self.lane.clone(), charge);
        let grant = self.context().grant;
        let mut reservation = Reservation(None);
        if q.samples_per_second.is_some()
            || q.decoded_bytes_per_second.is_some()
            || q.queued_bytes.is_some()
        {
            if q.queued_bytes.is_some() {
                reservation.0 = Some(self.clone());
            }
            self.charge(Charge::Write {
                id: grant.request,
                expires: grant.until,
                queued: charge,
                samples: batch.len() as u64,
                decoded: decoded_bytes as u64,
            })
            .await
            .map_err(|e| {
                if e == Denied::Quota {
                    reservation.0 = None;
                    WriteError::Quota
                } else {
                    WriteError::Unavailable(e.to_string())
                }
            })?;
        }
        let out = match &self.target {
            Target::Local(d) => {
                let out = d.db.write_at(batch, received).await?;
                reservation.release().await;
                out
            }
            Target::Cluster(d) => {
                d.submit(batch, received, async move {
                    reservation.release().await;
                    drop(queue);
                })
                .await?
            }
        };
        if out.rejected > 0
            && out.inserted + out.duplicate == 0
            && out.first_error.as_deref() == Some("active series limit reached")
            && (q.registered_series.is_some() || q.new_series_per_second.is_some())
        {
            self.lane.limited.fetch_add(1, Relaxed);
            return Err(WriteError::Quota);
        }
        Ok(out)
    }
}

/// A cancelled HTTP future must return the reservation too. Missing releases
/// after process death expire at the grant deadline in the persistent ledger.
struct Reservation(Option<Inlet>);
impl Reservation {
    async fn release(&mut self) {
        if let Some(i) = self.0.as_ref() {
            let _ = i
                .charge(Charge::Release {
                    id: i.context().grant.request,
                })
                .await;
            self.0 = None;
        }
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(i) = self.0.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                let _ = i
                    .charge(Charge::Release {
                        id: i.context().grant.request,
                    })
                    .await;
            });
        }
    }
}
async fn authorize(
    axum::extract::State(access): axum::extract::State<Arc<Access>>,
    req: Request,
    next: Next,
) -> Result<Response, Denied> {
    let action = match req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or(req.uri().path(), |p| p.as_str())
    {
        "/api/v1/write" | "/v1/metrics" => Action::Write,
        "/api/v1/status/cluster" | "/metrics" => Action::Platform,
        "/api/v1/status/archive" => Action::Archive,
        "/api/v1/admin/tsdb/checkpoint"
        | queries::CANCEL_PATH
        | "/api/v1/status/queries"
        | "/api/v1/status/config"
        | "/api/v1/status/tiers"
        | "/api/v1/status/tsdb" => Action::Operate,
        _ => Action::Read,
    };
    let p = access.verifier.authenticate(req.headers(), action)?;
    let inlet = access.bind(p).await?;
    let (revocation, rejection) = match &inlet.target {
        Target::Local(b) => (b.revocation.clone(), Denied::Forbidden),
        // A gateway fence can also interrupt an unaffected tenant.
        // Ask it to retry against the replacement catalog.
        Target::Cluster(g) => (g.read_revocation(), Denied::Unavailable),
    };
    if let Some(mut revoked) = revocation {
        return tokio::select! {
            biased;
            _ = revoked.changed() => Err(rejection),
            response = dispatch(inlet, req, next) => response,
        };
    }
    dispatch(inlet, req, next).await
}

async fn serve(
    inlet: &Inlet,
    mut req: Request,
    next: Next,
    running: Option<(&queries::Running, tokio::time::Instant)>,
) -> Result<Response, Denied> {
    let c = inlet.context();
    let action = c.grant.action;
    tracing::debug!(tenant=%c.grant.tenant,request=?c.grant.request,subject=%c.principal.subject,?action,"admitted tenant request");
    let mut reservation = Reservation(None);
    let mut permit = None;
    let quotas = &c.record.tenant.quotas;
    if action == Action::Read && (quotas.concurrent_queries.is_some() || quotas.meter_reads()) {
        let lane = &inlet.lane;
        let start = Instant::now();
        let wait = quotas
            .query_queue_timeout_ms
            .unwrap_or(0)
            .min(c.grant.until.saturating_sub(now_ms()).max(0) as u64);
        let limit = Duration::from_millis(wait);
        lane.waiting.fetch_add(1, Relaxed);
        let _waiting = Queue::Waiting(&lane.waiting);
        let queued = quotas.concurrent_queries.is_some() && quotas.queued_queries.is_some();
        if queued {
            reservation.0 = Some(inlet.clone());
            inlet
                .charge(Charge::Queue {
                    id: c.grant.request,
                    expires: c.grant.until,
                })
                .await?;
        }
        if quotas.concurrent_queries.is_some() {
            permit = Some(
                tokio::time::timeout(limit, lane.slots.clone().acquire_owned())
                    .await
                    .map_err(|_| {
                        lane.limited.fetch_add(1, Relaxed);
                        Denied::Quota
                    })?
                    .map_err(|_| Denied::Unavailable)?,
            );
        }
        let op = Charge::Query {
            id: c.grant.request,
            expires: c.grant.until,
        };
        loop {
            // Cancellation can arrive after the directory commits but before
            // the acknowledgement reaches this gateway.
            reservation.0 = Some(inlet.clone());
            match inlet.charge(op).await {
                Err(Denied::Quota) => {
                    if !queued {
                        reservation.0 = None;
                    }
                    if start.elapsed() >= limit {
                        return Err(Denied::Quota);
                    }
                    tokio::time::sleep(
                        Duration::from_millis(25).min(limit.saturating_sub(start.elapsed())),
                    )
                    .await;
                }
                result => {
                    result?;
                    break;
                }
            }
        }
        lane.wait_ms
            .fetch_add(start.elapsed().as_millis() as u64, Relaxed);
    }
    if let Some((live, until)) = running {
        let started = live.start;
        let limit = quotas
            .query_queue_timeout_ms
            .map(|v| Duration::from_millis(v).saturating_sub(started.elapsed()))
            .unwrap_or_else(|| until.saturating_duration_since(tokio::time::Instant::now()));
        let permit = tokio::time::timeout(limit, inlet.access.queries.clone().acquire_owned())
            .await
            .map_err(|_| Denied::Quota)?
            .map_err(|_| Denied::Unavailable)?;
        live.execute(match &inlet.target {
            Target::Local(b) => b.db.snapshot().version(),
            Target::Cluster(g) => g.version(),
        });
        req.extensions_mut().insert(queries::Execution {
            profile: live.profile(),
            signal: live.stop.flag.clone(),
            until,
            permit: Arc::new(permit),
        });
    }
    match &inlet.target {
        Target::Local(b) => {
            req.extensions_mut().insert(inlet.app(b.db.clone()));
        }
        Target::Cluster(g) => {
            req.extensions_mut().insert(inlet.app(g.clone()));
        }
    }
    req.extensions_mut().insert(Inlet::clone(inlet));
    let remaining = c.grant.until.saturating_sub(now_ms()).max(0) as u64;
    let response = tokio::time::timeout(Duration::from_millis(remaining), next.run(req))
        .await
        .map_err(|_| Denied::Unavailable)?;
    reservation.release().await;
    drop(permit);
    if action != Action::Write {
        inlet.check().await?;
    }
    Ok(response)
}

//! Tenant administration, status, usage, and independent backup/restore.
use super::{
    access::{Access, Backend},
    *,
};
use crate::cluster::wire::Scan;
use crate::storage::object::transfer::{Bundle, Stage};
use crate::tenant::directory::{Audit, Revision};
use crate::tenant::{Record, State as Lifecycle, Tenant};
use axum::extract::{Query as QParams, State as Shared};
use serde::Deserialize;
use std::path::PathBuf;

type SharedA = Shared<Arc<Access>>;
type Reply<T = Response> = Result<T, CtrlErr>;
type RespRes = Result<Response, Denied>;

struct CtrlErr(Response);
impl CtrlErr {
    fn bad(e: impl Display) -> Self {
        Self(bad(e))
    }
    fn fail(e: anyhow::Error) -> Self {
        tracing::warn!(error = %e, "tenant backup operation incomplete");
        Self(Denied::Unavailable.into_response())
    }
}
impl From<Denied> for CtrlErr {
    fn from(d: Denied) -> Self {
        Self(d.into_response())
    }
}
impl IntoResponse for CtrlErr {
    fn into_response(self) -> Response {
        self.0
    }
}

pub(super) fn routes(a: Arc<Access>, manage: bool) -> Router {
    let mut r = Router::new().route("/api/v1/status/usage", get(usage));
    if manage {
        r = routes!(r; "/api/v1/status/tenant" => get(status), "/api/v1/status/deletion" => get(deletion));
        if matches!(a.backend, Backend::Local(_)) {
            r = routes!(r;
                "/api/v1/admin/tenant/backup" => post(backup), "/api/v1/admin/tenant/restore" => post(restore),
                "/api/v1/admin/tenant/{operation}" => post(change),
            );
        }
    }
    r.with_state(a)
}

fn unav<E>(_: E) -> Denied {
    Denied::Unavailable
}
fn valid_reason(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 1024
}
fn parse_json<T: serde::de::DeserializeOwned>(b: &[u8], msg: &str) -> Reply<T> {
    serde_json::from_slice(b).map_err(|_| CtrlErr::bad(msg))
}
struct AuditOp<'a>(
    &'a Access,
    &'a Principal,
    &'a str,
    Option<TenantId>,
    &'a str,
);
impl AuditOp<'_> {
    fn ev_g(&self, grantee: Option<String>, res: &str) -> Audit {
        let (p, operation, source, reason) = (self.1, self.2.into(), self.3, self.4.into());
        Audit {
            at: now_ms(),
            request: p.request,
            actor: p.subject.clone(),
            grantee,
            tenant: p.id,
            source,
            operation,
            reason,
            result: res.into(),
        }
    }
    fn ev(&self, res: &str) -> Audit {
        self.ev_g(None, res)
    }
    async fn log(&self, res: &str) -> Reply<()> {
        self.0.record_audit(self.ev(res)).await
    }
    async fn commit(&self, next: Record, res: &str) -> Result<(), Denied> {
        let audit = self.ev(res);
        self.0.commit(Revision { next, audit }).await
    }
    async fn run<T, E>(&self, tag: &str, r: Result<T, E>, f: fn(E) -> CtrlErr) -> Reply<T> {
        match r {
            Ok(v) => Ok(v),
            Err(e) => {
                self.log(tag).await?;
                Err(f(e))
            }
        }
    }
}

impl Access {
    fn local(&self) -> Result<&Arc<crate::tenant::local::Local>, Denied> {
        either!(Backend &self.backend; n => Ok(n); _ => Err(Denied::Forbidden))
    }
    async fn record(&self, id: TenantId) -> Result<Option<Record>, Denied> {
        either!(Backend &self.backend; n => Ok(n.record(id)); n => n.record(id).await)
    }
    async fn inspect(&self, h: &HeaderMap, act: Action) -> Result<(Principal, Record), Denied> {
        let p = self.authenticate(h, act)?;
        if p.is_label_restricted() {
            return Err(Denied::Forbidden);
        }
        let r = self.record(p.id).await?.ok_or(Denied::Forbidden)?;
        (p.epoch == r.auth_epoch)
            .then_some((p, r))
            .ok_or(Denied::Forbidden)
    }
    async fn record_audit(&self, a: Audit) -> Reply<()> {
        self.local()?.audit(a).await.map_err(CtrlErr::fail)
    }
    fn backup_root(&self) -> Result<PathBuf, Denied> {
        if let Some(p) = self.limits().backup_dir {
            return Ok(p);
        }
        either!(Backend &self.backend; n => Ok(n.cfg.data_dir.join("backups")); _ => Err(Denied::Unavailable))
    }
    pub async fn backup_retained(&self, id: TenantId) -> Result<bool> {
        let Ok(dir) = self.backup_root() else {
            return Ok(false);
        };
        spawn_blocking(move || Bundle::retained(&dir, id)).await?
    }
    async fn commit(&self, r: Revision) -> Result<(), Denied> {
        let (n, id, ep) = (self.local()?, r.next.id(), r.next.auth_epoch);
        if ep == 1 && !n.has_room() {
            return Err(Denied::Quota);
        }
        if r.next.purging()
            && let Ok(dir) = self.backup_root()
        {
            let _ = spawn_blocking(move || Stage::sweep(&dir, id)).await;
        }
        n.revise(r).await.map_err(|e| {
            tracing::warn!(tenant = %id, epoch = ep, error = %format_args!("{e:#}"), "tenant barrier incomplete");
            Denied::Unavailable
        })?;
        self.invalidate(id, ep);
        Ok(())
    }
    async fn source(&self, h: &HeaderMap, id: TenantId) -> Result<Principal, Denied> {
        let mut src = HeaderMap::new();
        let org = HeaderValue::from_str(&id.to_string()).map_err(|_| Denied::Forbidden)?;
        src.insert("x-scope-orgid", org);
        let ps = "authorization:authorization,subject:x-zm-subject,scope:x-zm-scope,auth-epoch:x-zm-auth-epoch,expiry:x-zm-expiry";
        for (f, t) in ps.split(',').filter_map(|kv| kv.split_once(':')) {
            if let Ok(tn) = header::HeaderName::from_bytes(t.as_bytes()) {
                for v in h.get_all(format!("x-zm-source-{f}")) {
                    src.append(tn.clone(), v.clone());
                }
            }
        }
        Ok(self.inspect(&src, Action::Export).await?.0)
    }
}

async fn status(Shared(a): SharedA, h: HeaderMap) -> RespRes {
    let (p, r) = a.inspect(&h, Action::Operate).await?;
    Ok(success(either!(Backend &a.backend;
        n => json!({"record": r, "audit": n.history(p.id)});
        n => json!({"record": r, "generation": n.deployment().generation, "configuration_digest": crate::cluster::snapshot::name(&n.deployment().digest)})
    )))
}
async fn deletion(Shared(a): SharedA, h: HeaderMap) -> RespRes {
    let (p, r) = a.inspect(&h, Action::Delete).await?;
    let mut s = either!(Backend &a.backend; n => n.deletion(&r); n => n.deletion(&p, &r).await?);
    if s.logical_inaccessible {
        let b = match a.backup_retained(p.id).await {
            Ok(false) => None,
            Ok(true) => Some("independent_tenant_backup"),
            Err(_) => Some("backup_verification_pending"),
        };
        if let Some(k) = b {
            s.blockers.insert(k.into());
        }
    }
    either!(Backend &a.backend; _ => s.finish(&r); _ => s.physical_complete = r.purging() && s.blockers.is_empty());
    Ok(success(s))
}

#[derive(Deserialize)]
struct UsageOpts {
    #[serde(default)]
    local: bool,
}
async fn usage(Shared(a): SharedA, h: HeaderMap, QParams(o): QParams<UsageOpts>) -> RespRes {
    let (p, r) = a.inspect(&h, Action::Operate).await?;
    let ledger = either!(Backend &a.backend; n => n.usage(p.id); n => n.usage(&p, &r).await?);
    let mut d = a.usage(p.id);
    (d["ledger"], d["quotas"]) = (json!(ledger), json!(r.tenant.quotas));
    if let Backend::Cluster(n) = &a.backend {
        let g = n.deployment().generation;
        (d["ledgerScope"], d["gateway"], d["generation"]) =
            (json!("gateway"), json!(n.name()), json!(g));
    }
    let ins = matches!(&a.backend, Backend::Cluster(n) if n.name().starts_with("insert-"));
    if o.local || !r.tenant.state.readable() || ins {
        return Ok(success(d));
    }
    let shards = match &a.backend {
        Backend::Local(n) => {
            let b = n.bind(p).await?;
            let j = spawn_blocking(move || b.db.snapshot().storage_usage()).await;
            vec![j.map_err(unav)?.map_err(unav)?]
        }
        Backend::Cluster(n) => {
            let gw = n.bind(n.resolve(p).await?, Default::default());
            let dl = TInstant::now() + Duration::from_secs(15);
            let sc = gw.scan(Scan::Usage, dl, Arc::default()).await;
            let v = sc.map_err(unav)?;
            n.current(&gw.context).await?;
            decode_json_slices(&v.archives).map_err(unav)?
        }
    };
    d["shards"] = json!(shards);
    Ok(success(d))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    reason: String,
    tenant: Option<Tenant>,
    effective_at_ms: Option<i64>,
    subject: Option<String>,
    expires_at_ms: Option<i64>,
}
fn revision(a: &Access, p: Principal, o: Option<&Record>, op: &str, b: Change) -> Result<Revision> {
    let (at, nr) = (now_ms(), a.limits());
    let next = if matches!(op, "create" | "update") {
        let spec = b.tenant.context("tenant definition is required")?;
        ensure!(spec.id == p.id, "wrong target tenant");
        let rec = a.platform().record(spec, a.config())?;
        if let Some(old) = o {
            let eff = b
                .effective_at_ms
                .map_or_else(|| old.tier_boundary(&rec, at), Ok)?;
            ensure!(eff <= at, "policy boundary is in the future");
            old.revise(rec, eff)?
        } else {
            rec
        }
    } else {
        let old = o.context("unknown tenant")?;
        let st = match op {
            "activate" => Lifecycle::Active,
            "read-only" => Lifecycle::ReadOnly,
            "freeze" | "cancel-delete" => Lifecycle::Frozen,
            "delete" => Lifecycle::PendingDeletion,
            "purge" => Lifecycle::Purged,
            "revoke" | "grant-read" | "revoke-read" => old.tenant.state,
            _ => anyhow::bail!("unknown operation"),
        };
        let pend = old.tenant.state == Lifecycle::PendingDeletion;
        ensure!(op != "cancel-delete" || pend, "no pending deletion");
        ensure!(op != "freeze" || !pend, "use cancel-delete");
        let mut next = old.transition(st, at, nr.deletion_grace.as_millis() as i64)?;
        if op == "revoke" {
            next.auth_epoch += 1;
            next.temporary_reads.clear();
        } else if matches!(op, "grant-read" | "revoke-read") {
            let sub = b.subject.as_ref().context("missing grant subject")?;
            let ok = st.readable()
                && !sub.trim().is_empty()
                && sub.len() <= 256
                && !sub.chars().any(char::is_control);
            ensure!(ok, "invalid temporary read grant");
            next.temporary_reads.retain(|_, u| *u > at);
            if op == "grant-read" {
                let lim = at.saturating_add(nr.max_temporary_read.as_millis() as i64);
                let u = b.expires_at_ms.unwrap_or(0);
                ensure!(at < u && u <= lim, "invalid temporary read expiry");
                next.temporary_reads.insert(sub.clone(), u);
            } else {
                next.temporary_reads.remove(sub);
            }
            next.auth_epoch += 1;
        }
        next
    };
    let audit = AuditOp(a, &p, op, None, &b.reason).ev_g(b.subject, "committed");
    let r = Revision { next, audit };
    r.check(o)?;
    Ok(r)
}

async fn change(Shared(a): SharedA, Path(op): Path<String>, h: HeaderMap, b: Bytes) -> Reply {
    let act = match op.as_str() {
        "create" | "update" | "revoke" => Action::Platform,
        "delete" | "cancel-delete" | "purge" => Action::Delete,
        "grant-read" | "revoke-read" => Action::Grant,
        _ => Action::Operate,
    };
    let p = a.authenticate(&h, act)?;
    if p.is_label_restricted() {
        return Err(Denied::Forbidden.into());
    }
    let old = a.record(p.id).await?;
    let ep = old.as_ref().map(|r| r.auth_epoch);
    let want = if op == "create" { None } else { Some(p.epoch) };
    if ep != want || (op == "create" && p.epoch != 0) {
        return Err(Denied::Forbidden.into());
    }
    let body = parse_json(&b, "invalid change request")?;
    let r = revision(&a, p, old.as_ref(), &op, body).map_err(CtrlErr::bad)?;
    let rec = r.next.clone();
    a.commit(r).await?;
    Ok(success(rec))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Backup {
    reason: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Restore {
    source_tenant: TenantId,
    backup_id: String,
    tenant: Tenant,
    reason: String,
}

async fn backup(Shared(a): SharedA, h: HeaderMap, b: Bytes) -> Reply {
    let p = a.authenticate(&h, Action::Export)?;
    if p.is_label_restricted() {
        return Err(Denied::Forbidden.into());
    }
    let Backup { reason } = parse_json(&b, "invalid backup request")?;
    if !valid_reason(&reason) {
        return Err(CtrlErr::bad("a reason is required"));
    }
    let (root, n) = (a.backup_root()?, a.local()?);
    let rec = n.record(p.id).ok_or(Denied::Forbidden)?;
    let ctx = p.clone().bind(&n.cfg.cluster_id, rec)?;
    let op = AuditOp(&a, &p, "backup", None, &reason);
    op.log("started").await?;
    let res = n.backup(ctx, root).await;
    op.log(["failed", "verified"][res.is_ok() as usize]).await?;
    let id = res.map_err(CtrlErr::fail)?;
    let v = json!({"backup_id": id, "tenant": p.id, "independent": true});
    Ok(success(v))
}

async fn restore(Shared(a): SharedA, h: HeaderMap, b: Bytes) -> Reply {
    let p = a.authenticate(&h, Action::Restore)?;
    if p.is_label_restricted() {
        return Err(Denied::Forbidden.into());
    }
    let req: Restore = parse_json(&b, "invalid restore request")?;
    if !valid_reason(&req.reason) || req.tenant.id != p.id || req.source_tenant == p.id {
        return Err(CtrlErr::bad("invalid target or reason"));
    }
    let old = a.record(p.id).await?;
    let ok = old.as_ref().map_or(p.epoch == 0, |r| {
        r.restoring.is_some() && [0, r.auth_epoch].contains(&p.epoch)
    });
    if !ok {
        return Err(Denied::Forbidden.into());
    }
    let op = AuditOp(&a, &p, "restore", Some(req.source_tenant), &req.reason);
    let r = a.source(&h, req.source_tenant).await;
    let src = op.run("denied", r, CtrlErr::from).await?;
    let (until, root, sid) = (src.until.min(p.until), a.backup_root()?, src.id);
    let mut opened = AuditOp(&a, &src, "restore-source", Some(p.id), &req.reason).ev("authorized");
    opened.request = p.request;
    a.record_audit(opened).await?;
    let job = spawn_blocking(move || Bundle::open(&root, &req.backup_id, sid)).await;
    let r = job.map_err(unav)?;
    let bundle = op.run("invalid_backup", r, CtrlErr::fail).await?;
    let reserve = (|| -> Result<Record> {
        let new = req.tenant.id == p.id
            && req.tenant.id != src.id
            && req.tenant.state == Lifecycle::Active;
        ensure!(new, "restore requires a new target tenant");
        let same = req.tenant.policy == bundle.record().tenant.policy;
        ensure!(same, "restore requires matching source policy");
        let mut t = a.platform().record(req.tenant, a.config())?;
        let br = bundle.record();
        (t.tenant.state, t.restoring, t.effective_at) =
            (Lifecycle::Creating, Some(bundle.digest), br.effective_at);
        t.tier_since.clone_from(&br.tier_since);
        Ok(t)
    })();
    let target = op.run("invalid_target", reserve, CtrlErr::bad).await?;
    if let Some(ex) = old {
        if ex != target {
            return Err(Denied::Forbidden.into());
        }
    } else {
        op.commit(target.clone(), "reserved").await?;
    }
    let (t, s) = (target.clone(), src.clone());
    let res = a.local()?.restore(bundle, t, s, until).await;
    op.run("failed", res, CtrlErr::fail).await?;
    let sr = a.record(src.id).await?;
    if now_ms() >= until || sr.is_none_or(|r| r.auth_epoch != src.epoch) {
        op.log("revoked").await?;
        return Err(Denied::Forbidden.into());
    }
    let mut next = target;
    (next.restoring, next.tenant.state, next.auth_epoch) =
        (None, Lifecycle::Active, next.auth_epoch + 1);
    op.commit(next.clone(), "verified").await?;
    Ok(success(next))
}

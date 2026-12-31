//! Tenant administration is separate from protocol handlers. A frozen
//! tenant can still be inspected or unfrozen without opening its dictionary.
use super::{
    access::{Access, Backend},
    *,
};
use crate::tenant::{
    Record, State as Lifecycle, Tenant, TenantId,
    auth::{Action, Denied, Principal},
    directory::{Audit, Revision},
};
use anyhow::{Result, ensure};
use axum::extract::{Path, State as Shared};
use serde::Deserialize;
use serde_json::json;

pub(super) fn ingress(a: Arc<Access>) -> Router {
    Router::new()
        .route("/api/v1/status/usage", get(usage))
        .with_state(a)
}

pub(super) fn routes(a: Arc<Access>) -> Router {
    let admin = matches!(a.backend, Backend::Local(_));
    let router = Router::new()
        .route("/api/v1/status/tenant", get(status))
        .route("/api/v1/status/usage", get(usage))
        .route("/api/v1/status/deletion", get(deletion));
    if !admin {
        return router.with_state(a);
    }
    router
        .route("/api/v1/admin/tenant/backup", post(super::backup::backup))
        .route("/api/v1/admin/tenant/restore", post(super::backup::restore))
        .route("/api/v1/admin/tenant/{operation}", post(change))
        .with_state(a)
}
impl Access {
    pub(super) async fn record(&self, id: TenantId) -> Result<Option<Record>, Denied> {
        match &self.backend {
            Backend::Local(n) => Ok(n.record(id)),
            Backend::Cluster(n) => n.record(id).await,
        }
    }
    pub(super) async fn inspect(
        &self,
        h: &HeaderMap,
        action: Action,
    ) -> Result<(Principal, Record), Denied> {
        let p = self.verifier.authenticate(h, action)?;
        let r = self.record(p.id).await?.ok_or(Denied::Forbidden)?;
        if p.epoch != r.auth_epoch {
            return Err(Denied::Forbidden);
        }
        Ok((p, r))
    }
    pub(super) async fn commit(&self, r: Revision) -> Result<(), Denied> {
        let id = r.next.id();
        let epoch = r.next.auth_epoch;
        if r.next.auth_epoch == 1 {
            let room = match &self.backend {
                Backend::Local(n) => n.has_room(),
                Backend::Cluster(_) => return Err(Denied::Forbidden),
            };
            if !room {
                return Err(Denied::Quota);
            }
        }
        if r.next.purging()
            && let Ok(dir) = self.backup_root()
        {
            // Leave completed backups intact. A failed sweep remains visible
            // as a blocker when the operator checks physical clearance.
            let _ = tokio::task::spawn_blocking(move || {
                crate::storage::object::transfer::Stage::sweep(&dir, id)
            })
            .await;
        }
        let result = match &self.backend {
            Backend::Local(n) => n.revise(r).await,
            Backend::Cluster(_) => return Err(Denied::Forbidden),
        };
        result.map_err(|e| {
            tracing::warn!(tenant=%id,epoch,error=%format_args!("{e:#}"),"tenant barrier incomplete");
            Denied::Unavailable
        })?;
        self.invalidate(id, epoch);
        Ok(())
    }
}
async fn status(Shared(a): Shared<Arc<Access>>, headers: HeaderMap) -> Result<Response, Denied> {
    let (p, record) = a.inspect(&headers, Action::Operate).await?;
    let audit = match &a.backend {
        Backend::Local(n) => n.history(p.id),
        Backend::Cluster(n) => {
            return Ok(success(json!({"record":record,
        "generation":n.deployment().generation,"configuration_digest":crate::cluster::snapshot::name(&n.deployment().digest)})));
        }
    };
    Ok(success(json!({"record":record,"audit":audit})))
}
async fn deletion(Shared(a): Shared<Arc<Access>>, headers: HeaderMap) -> Result<Response, Denied> {
    let (p, r) = a.inspect(&headers, Action::Delete).await?;
    let mut status = match &a.backend {
        Backend::Local(n) => n.deletion(&r),
        Backend::Cluster(n) => n.deletion(&p, &r).await?,
    };
    if status.logical_inaccessible {
        match a.backup_retained(p.id).await {
            Ok(false) => {}
            Ok(true) => {
                status.blockers.insert("independent_tenant_backup".into());
            }
            _ => {
                status.blockers.insert("backup_verification_pending".into());
            }
        }
    }
    if matches!(&a.backend, Backend::Cluster(_)) {
        // The signed tombstone is immutable. Physical completion is a
        // fresh observation from all volumes, never another config edit.
        status.physical_complete = r.purging() && status.blockers.is_empty();
    } else {
        status.finish(&r);
    }
    Ok(success(status))
}
#[derive(Deserialize)]
struct UsageOptions {
    #[serde(default)]
    local: bool,
}

async fn usage(
    Shared(a): Shared<Arc<Access>>,
    headers: HeaderMap,
    axum::extract::Query(opts): axum::extract::Query<UsageOptions>,
) -> Result<Response, Denied> {
    let (p, r) = a.inspect(&headers, Action::Operate).await?;
    let ledger = match &a.backend {
        Backend::Local(n) => n.usage(p.id),
        Backend::Cluster(n) => n.usage(&p, &r).await?,
    };
    let mut data = a.usage(p.id);
    data["ledger"] = json!(ledger);
    if let Backend::Cluster(n) = &a.backend {
        data["ledgerScope"] = json!("gateway");
        data["gateway"] = json!(n.name());
        data["generation"] = json!(n.deployment().generation);
    }
    data["quotas"] = json!(r.tenant.quotas);
    // Local accounting remains available while storage scans are
    // stalled. Insert identities never acquire storage read tickets.
    if opts.local || matches!(&a.backend, Backend::Cluster(n) if n.name().starts_with("insert-")) {
        return Ok(success(data));
    }
    if r.tenant.state.readable() {
        let shards = match &a.backend {
            Backend::Local(n) => {
                let b = n.bind(p.clone()).await?;
                vec![
                    tokio::task::spawn_blocking(move || b.db.snapshot().storage_usage())
                        .await
                        .map_err(|_| Denied::Unavailable)?
                        .map_err(|_| Denied::Unavailable)?,
                ]
            }
            Backend::Cluster(n) => {
                let ctx = n.resolve(p.clone()).await?;
                let gw = n.bind(ctx, Default::default());
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
                let views = gw
                    .scan(crate::cluster::wire::Scan::Usage, deadline, Arc::default())
                    .await
                    .map_err(|_| Denied::Unavailable)?;
                n.current(&gw.context).await?;
                views
                    .archives
                    .iter()
                    .map(|v| serde_json::from_slice(v))
                    .collect::<Result<Vec<serde_json::Value>, _>>()
                    .map_err(|_| Denied::Unavailable)?
            }
        };
        data["shards"] = json!(shards);
    }
    Ok(success(data))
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
fn revision(
    a: &Access,
    p: Principal,
    old: Option<&Record>,
    op: &str,
    body: Change,
) -> Result<Revision> {
    let at = now_ms();
    let next = if matches!(op, "create" | "update") {
        let spec = body
            .tenant
            .ok_or_else(|| anyhow::anyhow!("tenant definition is required"))?;
        ensure!(spec.id == p.id, "wrong target tenant");
        let record = a.platform().record(spec, a.config())?;
        if let Some(old) = old {
            // Existing windows keep their original alignment. Adding two
            // non-divisible intervals needs their shared UTC boundary.
            let boundary = if let Some(value) = body.effective_at_ms {
                value
            } else {
                old.tier_boundary(&record, at)?
            };
            ensure!(boundary <= at, "policy boundary is in the future");
            old.revise(record, boundary)?
        } else {
            record
        }
    } else {
        let old = old.ok_or_else(|| anyhow::anyhow!("unknown tenant"))?;
        let state = match op {
            "activate" => Lifecycle::Active,
            "read-only" => Lifecycle::ReadOnly,
            "freeze" | "cancel-delete" => Lifecycle::Frozen,
            "delete" => Lifecycle::PendingDeletion,
            "purge" => Lifecycle::Purged,
            "revoke" | "grant-read" | "revoke-read" => old.tenant.state,
            _ => anyhow::bail!("unknown operation"),
        };
        ensure!(
            op != "cancel-delete" || old.tenant.state == Lifecycle::PendingDeletion,
            "no pending deletion"
        );
        ensure!(
            op != "freeze" || old.tenant.state != Lifecycle::PendingDeletion,
            "use cancel-delete"
        );
        let mut next = old.transition(
            state,
            at,
            a.platform().node_resources.deletion_grace.as_millis() as i64,
        )?;
        if op == "revoke" {
            next.auth_epoch += 1;
            next.temporary_reads.clear();
        } else if matches!(op, "grant-read" | "revoke-read") {
            let subject = body
                .subject
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("missing grant subject"))?;
            ensure!(
                state.readable()
                    && !subject.trim().is_empty()
                    && subject.len() <= 256
                    && !subject.chars().any(char::is_control),
                "invalid temporary read grant"
            );
            next.temporary_reads.retain(|_, until| *until > at);
            if op == "grant-read" {
                let limit = at.saturating_add(
                    a.platform().node_resources.max_temporary_read.as_millis() as i64,
                );
                let until = body.expires_at_ms.unwrap_or_default();
                ensure!(
                    at < until && until <= limit,
                    "invalid temporary read expiry"
                );
                next.temporary_reads.insert(subject.clone(), until);
            } else {
                next.temporary_reads.remove(subject);
            }
            next.auth_epoch += 1;
        }
        next
    };
    let audit = Audit {
        at,
        request: p.request,
        actor: p.subject,
        grantee: body.subject,
        tenant: p.id,
        source: None,
        operation: op.to_owned(),
        reason: body.reason,
        result: "committed".into(),
    };
    let r = Revision { next, audit };
    r.check(old)?;
    Ok(r)
}
async fn change(
    Shared(a): Shared<Arc<Access>>,
    Path(op): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> Result<Response, Denied> {
    let action = match op.as_str() {
        "create" | "update" | "revoke" => Action::Platform,
        "delete" | "cancel-delete" | "purge" => Action::Delete,
        "grant-read" | "revoke-read" => Action::Grant,
        _ => Action::Operate,
    };
    let p = a.verifier.authenticate(&h, action)?;
    let old = a.record(p.id).await?;
    if op == "create" {
        if p.epoch != 0 || old.is_some() {
            return Err(Denied::Forbidden);
        }
    } else if old.as_ref().is_none_or(|r| r.auth_epoch != p.epoch) {
        return Err(Denied::Forbidden);
    }
    let Ok(body) = serde_json::from_slice::<Change>(&body) else {
        return Ok(error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "invalid change request",
        ));
    };
    let result = revision(&a, p, old.as_ref(), &op, body);
    let r = match result {
        Ok(v) => v,
        Err(e) => return Ok(error(StatusCode::BAD_REQUEST, "bad_data", e)),
    };
    let record = r.next.clone();
    a.commit(r).await?;
    Ok(success(record))
}

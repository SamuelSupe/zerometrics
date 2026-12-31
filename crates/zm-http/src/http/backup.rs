//! Independent backup and restore each need an explicit authorization. A
//! target administrator cannot use its own token to open somebody else's data.
use super::{
    access::{Access, Backend},
    *,
};
use crate::{
    storage::object::transfer::Bundle,
    tenant::{
        Record, State as Lifecycle, Tenant, TenantId,
        auth::{Action, Denied, Principal},
        directory::{Audit, Revision},
    },
};
use anyhow::{Result, ensure};
use axum::extract::State as Shared;
use serde::Deserialize;
use std::path::PathBuf;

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
fn audit(
    p: &Principal,
    operation: &str,
    source: Option<TenantId>,
    reason: &str,
    result: &str,
) -> Audit {
    Audit {
        at: now_ms(),
        request: p.request,
        actor: p.subject.clone(),
        grantee: None,
        tenant: p.id,
        source,
        operation: operation.into(),
        reason: reason.into(),
        result: result.into(),
    }
}
fn failure(e: anyhow::Error) -> Denied {
    tracing::warn!(error=%e,"tenant backup operation incomplete");
    Denied::Unavailable
}
impl Access {
    pub(super) async fn record_audit(&self, a: Audit) -> Result<(), Denied> {
        match &self.backend {
            Backend::Local(n) => n.audit(a).await,
            Backend::Cluster(_) => return Err(Denied::Forbidden),
        }
        .map_err(failure)
    }
    pub(super) fn backup_root(&self) -> Result<PathBuf, Denied> {
        if let Some(path) = &self.platform().node_resources.backup_dir {
            return Ok(path.clone());
        }
        match &self.backend {
            Backend::Local(n) => Ok(n.cfg.data_dir.join("backups")),
            Backend::Cluster(_) => Err(Denied::Unavailable),
        }
    }
    pub async fn backup_retained(&self, id: TenantId) -> Result<bool> {
        let Ok(dir) = self.backup_root() else {
            // A select gateway without a backup_dir cannot create bundles.
            return Ok(false);
        };
        tokio::task::spawn_blocking(move || Bundle::retained(&dir, id)).await?
    }
    async fn source(&self, h: &HeaderMap, id: TenantId) -> Result<Principal, Denied> {
        let mut source = HeaderMap::new();
        let org_id =
            header::HeaderValue::from_str(&id.to_string()).map_err(|_| Denied::Forbidden)?;
        source.insert("x-scope-orgid", org_id);
        for (from, to) in [
            ("x-zm-source-authorization", "authorization"),
            ("x-zm-source-subject", "x-zm-subject"),
            ("x-zm-source-scope", "x-zm-scope"),
            ("x-zm-source-auth-epoch", "x-zm-auth-epoch"),
            ("x-zm-source-expiry", "x-zm-expiry"),
        ] {
            for value in h.get_all(from) {
                source.append(to, value.clone());
            }
        }
        let (p, _) = self.inspect(&source, Action::Export).await?;
        Ok(p)
    }
}
fn valid_reason(reason: &str) -> bool {
    !reason.trim().is_empty() && reason.len() <= 1024
}

pub(super) async fn backup(
    Shared(a): Shared<Arc<Access>>,
    h: HeaderMap,
    body: Bytes,
) -> Result<Response, Denied> {
    let p = a.verifier.authenticate(&h, Action::Export)?;
    let Ok(Backup { reason }) = serde_json::from_slice(&body) else {
        return Ok(error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "invalid backup request",
        ));
    };
    if !valid_reason(&reason) {
        return Ok(error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "a reason is required",
        ));
    }
    let root = a.backup_root()?;
    let ctx = match &a.backend {
        Backend::Local(n) => p
            .clone()
            .bind(&n.cfg.cluster_id, n.record(p.id).ok_or(Denied::Forbidden)?)?,
        Backend::Cluster(n) => n.resolve(p.clone()).await?,
    };
    a.record_audit(audit(&p, "backup", None, &reason, "started"))
        .await?;
    let result = match &a.backend {
        Backend::Local(n) => n.backup(ctx, root).await,
        Backend::Cluster(_) => return Err(Denied::Forbidden),
    };
    a.record_audit(audit(
        &p,
        "backup",
        None,
        &reason,
        if result.is_ok() { "verified" } else { "failed" },
    ))
    .await?;
    Ok(success(
        serde_json::json!({"backup_id":result.map_err(failure)?,"tenant":p.id,"independent":true}),
    ))
}

fn reserve(
    a: &Access,
    p: &Principal,
    source: &Principal,
    bundle: &Bundle,
    spec: Tenant,
) -> Result<Record> {
    ensure!(
        spec.id == p.id && spec.id != source.id && spec.state == Lifecycle::Active,
        "restore requires a new target tenant"
    );
    ensure!(
        spec.policy == bundle.record().tenant.policy,
        "restore requires matching source policy"
    );
    let mut target = a.platform().record(spec, a.config())?;
    target.tenant.state = Lifecycle::Creating;
    target.restoring = Some(bundle.digest);
    target.tier_since.clone_from(&bundle.record().tier_since);
    target.effective_at = bundle.record().effective_at;
    Ok(target)
}

pub(super) async fn restore(
    Shared(a): Shared<Arc<Access>>,
    h: HeaderMap,
    body: Bytes,
) -> Result<Response, Denied> {
    let p = a.verifier.authenticate(&h, Action::Restore)?;
    let Ok(req) = serde_json::from_slice::<Restore>(&body) else {
        return Ok(error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "invalid restore request",
        ));
    };
    if !valid_reason(&req.reason) || req.tenant.id != p.id || req.source_tenant == p.id {
        return Ok(error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            "invalid target or reason",
        ));
    }
    let old = a.record(p.id).await?;
    if (old.is_none() && p.epoch != 0)
        || old
            .as_ref()
            .is_some_and(|r| r.restoring.is_none() || ![0, r.auth_epoch].contains(&p.epoch))
    {
        return Err(Denied::Forbidden);
    }
    let event = |result| audit(&p, "restore", Some(req.source_tenant), &req.reason, result);
    let source = match a.source(&h, req.source_tenant).await {
        Ok(source) => source,
        Err(e) => {
            a.record_audit(event("denied")).await?;
            return Err(e);
        }
    };
    let until = source.until.min(p.until);
    let root = a.backup_root()?;
    let source_id = source.id;
    let mut opened = audit(
        &source,
        "restore-source",
        Some(p.id),
        &req.reason,
        "authorized",
    );
    opened.request = p.request;
    a.record_audit(opened).await?;
    let bundle =
        tokio::task::spawn_blocking(move || Bundle::open(&root, &req.backup_id, source_id))
            .await
            .map_err(|_| Denied::Unavailable)?;
    let bundle = match bundle {
        Ok(b) => b,
        Err(e) => {
            a.record_audit(event("invalid_backup")).await?;
            return Err(failure(e));
        }
    };
    let target = match reserve(&a, &p, &source, &bundle, req.tenant) {
        Ok(r) => r,
        Err(e) => {
            a.record_audit(event("invalid_target")).await?;
            return Ok(error(StatusCode::BAD_REQUEST, "bad_data", e));
        }
    };
    if let Some(existing) = old {
        if existing != target {
            return Err(Denied::Forbidden);
        }
    } else {
        a.commit(Revision {
            next: target.clone(),
            audit: event("reserved"),
        })
        .await?;
    }
    let result = match &a.backend {
        Backend::Local(n) => {
            n.restore(bundle, target.clone(), source.clone(), until)
                .await
        }
        Backend::Cluster(_) => return Err(Denied::Forbidden),
    };
    if let Err(e) = result {
        a.record_audit(event("failed")).await?;
        return Err(failure(e));
    }
    if now_ms() >= until
        || a.record(source.id)
            .await?
            .is_none_or(|r| r.auth_epoch != source.epoch)
    {
        a.record_audit(event("revoked")).await?;
        return Err(Denied::Forbidden);
    }
    let mut next = target;
    next.restoring = None;
    next.tenant.state = Lifecycle::Active;
    next.auth_epoch += 1;
    a.commit(Revision {
        next: next.clone(),
        audit: event("verified"),
    })
    .await?;
    Ok(success(next))
}

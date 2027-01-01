use super::{Auth, AuthMode, Record, State, TenantId};
use crate::storage::now_ms;
use anyhow::{Result, ensure};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::{fmt, sync::Arc};

macro_rules! auth_defs {
    {
        actions { $($av:ident => $as:literal),+ $(,)? }
        denied { $($dv:ident => ($st:ident, $gc:ident, $msg:literal)),+ $(,)? }
        structs { $($(#[$m:meta])* $vis:vis struct $sn:ident { $($fv:vis $f:ident : $t:ty),+ $(,)? })+ }
    } => {
        #[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
        #[serde(rename_all = "snake_case")]
        pub enum Action { $($av,)+ }
        impl Action { fn scope(self) -> &'static str { match self { $(Self::$av => $as,)+ } } }
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Denied { $($dv,)+ }
        impl Denied {
            fn meta(self) -> (StatusCode, tonic::Code, &'static str) {
                match self { $(Self::$dv => (StatusCode::$st, tonic::Code::$gc, $msg),)+ }
            }
        }
        $($(#[$m])* $vis struct $sn { $($fv $f: $t,)+ })+
    };
}
auth_defs! {
    actions { Read => "read", Write => "write", Operate => "operate", Archive => "archive", Platform => "platform", Delete => "delete", Restore => "restore", Export => "export", Grant => "grant" }
    denied {
        Identity => (UNAUTHORIZED, Unauthenticated, "authentication required"),
        Format => (BAD_REQUEST, InvalidArgument, "one canonical X-Scope-OrgID is required"),
        Forbidden => (FORBIDDEN, PermissionDenied, "access denied"),
        Quota => (TOO_MANY_REQUESTS, ResourceExhausted, "tenant quota exhausted"),
        Unavailable => (SERVICE_UNAVAILABLE, Unavailable, "tenant service unavailable"),
    }
    structs {
        #[derive(Deserialize)]
        pub struct Claims { pub sub: String, tenant: TenantId, pub scope: String, pub auth_epoch: u64, exp: u64 }
        #[derive(Clone, Debug)]
        pub struct Principal { pub id: TenantId, pub subject: String, pub delegated: bool, pub epoch: u64, pub action: Action, pub until: i64, pub request: [u8; 16] }
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub struct Grant {
            pub ingress: u64, pub actor: [u8; 32], pub delegate: Option<[u8; 32]>, pub tenant: TenantId,
            pub auth_epoch: u64, pub policy_version: u64, pub dictionary: u64, pub request: [u8; 16], pub until: i64, pub action: Action,
        }
        #[derive(Clone, Debug)]
        pub struct TenantContext { pub cluster: Arc<str>, pub principal: Principal, pub record: Arc<Record>, pub grant: Grant }
        #[derive(Default)]
        pub struct Verifier { jwt: Option<(DecodingKey, Validation)>, tenant_keys: BTreeMap<TenantId, DecodingKey>, revoked: BTreeSet<(Option<TenantId>, [u8; 32])> }
    }
}

impl Denied {
    fn retryable(self) -> bool {
        matches!(self, Self::Quota | Self::Unavailable)
    }
    pub fn status(self) -> StatusCode {
        self.meta().0
    }
    pub fn grpc(self) -> tonic::Status {
        let (_, code, msg) = self.meta();
        let mut s = tonic::Status::new(code, msg);
        if self.retryable() {
            let one = tonic::metadata::MetadataValue::from_static("1");
            s.metadata_mut().insert("retry-after", one);
        }
        s
    }
}
impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.meta().2)
    }
}
impl std::error::Error for Denied {}
impl IntoResponse for Denied {
    fn into_response(self) -> Response {
        let kind = if self == Self::Quota {
            "quota"
        } else {
            "unavailable"
        };
        let body = serde_json::json!({"status":"error","errorType":kind,"error":self.to_string()});
        let mut r = (self.status(), axum::Json(body)).into_response();
        if self.retryable() {
            r.headers_mut().insert("retry-after", "1".parse().unwrap());
        }
        r
    }
}

impl Grant {
    pub fn permits(&self, r: &Record, action: Action) -> bool {
        let del = self.delegate.is_none_or(|d| {
            let ok = |(a, &u): (&String, &i64)| {
                u >= self.until && crate::codec::sha256(a.as_bytes()) == d
            };
            action == Action::Read && r.temporary_reads.iter().any(ok)
        });
        let st = match action {
            Action::Read => r.tenant.state.readable(),
            Action::Write => r.tenant.state.writable(),
            _ => true,
        };
        let ids = self.tenant == r.id() && self.auth_epoch == r.auth_epoch && self.action == action;
        ids && self.policy_version == r.policy_version
            && self.dictionary == r.dictionary
            && del
            && st
    }
    pub fn fresh(&self, now: i64) -> bool {
        self.until > now && self.until <= now.saturating_add(125_000)
    }
}
impl Principal {
    pub fn bind(self, cluster: &str, r: Record) -> Result<TenantContext, Denied> {
        let until = if self.delegated {
            self.until.min(
                *r.temporary_reads
                    .get(&self.subject)
                    .ok_or(Denied::Forbidden)?,
            )
        } else {
            self.until
        };
        let actor = crate::codec::sha256(self.subject.as_bytes());
        let delegate = self.delegated.then_some(actor);
        let grant = Grant {
            ingress: 0,
            actor,
            delegate,
            tenant: self.id,
            auth_epoch: self.epoch,
            policy_version: r.policy_version,
            dictionary: r.dictionary,
            request: self.request,
            until,
            action: self.action,
        };
        let export_frozen = self.action == Action::Export && r.tenant.state == State::Frozen;
        let ok = (r.tenant.state.readable() || export_frozen) && grant.permits(&r, self.action);
        if !ok || !grant.fresh(now_ms()) {
            return Err(Denied::Forbidden);
        }
        let (cluster, record) = (cluster.into(), Arc::new(r));
        Ok(TenantContext {
            cluster,
            principal: self,
            record,
            grant,
        })
    }
}

fn one<'a>(h: &'a HeaderMap, key: &str) -> Option<&'a str> {
    let mut all = h.get_all(key).iter();
    let v = all.next()?.to_str().ok()?;
    all.next().is_none().then_some(v)
}
fn err_id<E>(_: E) -> Denied {
    Denied::Identity
}
impl Verifier {
    fn jwt_cfg(auth: &Auth, key: DecodingKey, alg: Algorithm) -> (DecodingKey, Validation) {
        let mut v = Validation::new(alg);
        v.set_audience(&[&auth.audience]);
        v.set_issuer(&[&auth.issuer]);
        v.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
        (v.validate_nbf, v.leeway) = (true, 0);
        (key, v)
    }
    pub fn new(auth: &Auth) -> Result<Self> {
        let jwt = (auth.mode == AuthMode::Jwt)
            .then(|| -> Result<_> {
                let key = std::fs::read(&auth.key_ref)?;
                ensure!(key.len() >= 32, "JWT key file must hold at least 32 bytes");
                let k = DecodingKey::from_secret(&key);
                Ok(Self::jwt_cfg(auth, k, Algorithm::HS256))
            })
            .transpose()?;
        Ok(Self {
            jwt,
            ..Default::default()
        })
    }
    pub fn cluster(
        auth: &Auth,
        key: Option<[u8; 32]>,
        keys: BTreeMap<TenantId, [u8; 32]>,
        revoked: BTreeSet<(Option<TenantId>, [u8; 32])>,
    ) -> Result<Self> {
        ensure!(
            key.is_some() == (auth.mode == AuthMode::Jwt),
            "invalid verification mode"
        );
        let ed = |k: [u8; 32]| DecodingKey::from_ed_der(&k);
        let jwt = key.map(|k| Self::jwt_cfg(auth, ed(k), Algorithm::EdDSA));
        let tenant_keys = keys.into_iter().map(|(id, k)| (id, ed(k))).collect();
        Ok(Self {
            jwt,
            tenant_keys,
            revoked,
        })
    }
    pub fn authenticate(&self, h: &HeaderMap, action: Action) -> Result<Principal, Denied> {
        let now = now_ms();
        let (subject, scope, epoch, exp, bound) = match &self.jwt {
            Some((key, val)) => {
                let jwt = one(h, "authorization")
                    .and_then(|s| s.strip_prefix("Bearer "))
                    .ok_or(Denied::Identity)?;
                let tk = one(h, "x-scope-orgid")
                    .and_then(|v| v.parse().ok())
                    .and_then(|t| self.tenant_keys.get(&t));
                let c = jsonwebtoken::decode::<Claims>(jwt, tk.unwrap_or(key), val)
                    .map_err(err_id)?
                    .claims;
                (c.sub, c.scope, c.auth_epoch, c.exp, Some(c.tenant))
            }
            None => {
                let g = |k| one(h, k).ok_or(Denied::Identity);
                let ep = g("x-zm-auth-epoch")?.parse().map_err(err_id)?;
                let ex = g("x-zm-expiry")?.parse().map_err(err_id)?;
                (
                    g("x-zm-subject")?.to_owned(),
                    g("x-zm-scope")?.to_owned(),
                    ep,
                    ex,
                    None,
                )
            }
        };
        let exp = i64::try_from(exp)
            .ok()
            .and_then(|t| t.checked_mul(1000))
            .ok_or(Denied::Identity)?;
        let bad = exp <= now
            || subject.is_empty()
            || subject.len() > 256
            || subject.chars().any(char::is_control);
        if bad {
            return Err(Denied::Identity);
        }
        let id: TenantId = one(h, "x-scope-orgid")
            .ok_or(Denied::Format)?
            .parse()
            .map_err(|_| Denied::Format)?;
        let has = |n: &str| scope.split_ascii_whitespace().any(|s| s == n);
        let delegated = action == Action::Read && !has(action.scope()) && has("temporary_read");
        if bound.is_some_and(|t| t != id) || !(delegated || has(action.scope())) {
            return Err(Denied::Forbidden);
        }
        if !self.revoked.is_empty() {
            let hash = crate::codec::sha256(subject.as_bytes());
            if self.revoked.contains(&(Some(id), hash)) || self.revoked.contains(&(None, hash)) {
                return Err(Denied::Forbidden);
            }
        }
        let (until, request) = (
            exp.min(now.saturating_add(120_000)),
            crate::codec::Id::new().bytes(),
        );
        Ok(Principal {
            delegated,
            id,
            subject,
            epoch,
            action,
            until,
            request,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::Tenant;
    use zm_core::prop::check;

    #[test]
    fn prop_bug38_principal_bind_state_action_matrix() {
        const STATES: [State; 6] = [
            State::Creating,
            State::Active,
            State::ReadOnly,
            State::Frozen,
            State::PendingDeletion,
            State::Purged,
        ];
        const ACTIONS: [Action; 9] = [
            Action::Read,
            Action::Write,
            Action::Operate,
            Action::Archive,
            Action::Platform,
            Action::Delete,
            Action::Restore,
            Action::Export,
            Action::Grant,
        ];
        check(
            "bug38_principal_bind_matrix",
            256,
            |r| {
                let st = *r.choose(&STATES);
                let act = *r.choose(&ACTIONS);
                let delegated = r.bool();
                let epoch_ok = r.next_usize(4) != 0;
                let fresh = r.next_usize(4) != 0;
                (st, act, delegated, epoch_ok, fresh)
            },
            |&(st, act, del, ep, fr)| {
                let mut out = vec![];
                if del {
                    out.push((st, act, false, ep, fr));
                }
                if !ep {
                    out.push((st, act, del, true, fr));
                }
                if !fr {
                    out.push((st, act, del, ep, true));
                }
                out
            },
            |&(st, act, delegated, epoch_ok, fresh)| -> Result<()> {
                let id: TenantId = "42".parse().unwrap();
                let now = now_ms();
                let mut rec = Record::new(
                    Tenant {
                        ha: None,
                        id,
                        name: "t".into(),
                        state: st,
                        placement_id: String::new(),
                        storage_binding: None,
                        storage_binding_version: None,
                        retention_hold: false,
                        quotas: Default::default(),
                        policy: Default::default(),
                    },
                    0,
                );
                if delegated {
                    rec.temporary_reads.insert("alice".into(), now + 60_000);
                }
                let p = Principal {
                    id,
                    subject: "alice".into(),
                    delegated,
                    epoch: if epoch_ok {
                        rec.auth_epoch
                    } else {
                        rec.auth_epoch + 1
                    },
                    action: act,
                    until: if fresh { now + 30_000 } else { now - 1000 },
                    request: [9; 16],
                };
                let got = p.bind("cluster-a", rec);
                let state_allows = match (st, act) {
                    (State::Active, _) => true,
                    (State::ReadOnly, Action::Write) => false,
                    (State::ReadOnly, _) => true,
                    (State::Frozen, Action::Export) => true,
                    _ => false,
                };
                let del_allows = !delegated || act == Action::Read;
                let expected = state_allows && del_allows && epoch_ok && fresh;
                ensure!(
                    got.is_ok() == expected,
                    "bind({st:?}, {act:?}, del={delegated}, ep={epoch_ok}, fresh={fresh}) got {:?}, want ok={expected}",
                    got.err()
                );
                Ok(())
            },
        );
    }
}

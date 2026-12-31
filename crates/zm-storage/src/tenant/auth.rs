use super::{Auth, AuthMode, Record, TenantId};
use crate::storage::now_ms;
use anyhow::{Result, ensure};
use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Read,
    Write,
    Operate,
    Archive,
    Platform,
    Delete,
    Restore,
    Export,
    Grant,
}
impl Action {
    fn scope(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Operate => "operate",
            Self::Archive => "archive",
            Self::Platform => "platform",
            Self::Delete => "delete",
            Self::Restore => "restore",
            Self::Export => "export",
            Self::Grant => "grant",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denied {
    Identity,
    Format,
    Forbidden,
    Quota,
    Unavailable,
}
impl Denied {
    pub fn status(self) -> StatusCode {
        match self {
            Self::Identity => StatusCode::UNAUTHORIZED,
            Self::Format => StatusCode::BAD_REQUEST,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::Quota => StatusCode::TOO_MANY_REQUESTS,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
    pub fn grpc(self) -> tonic::Status {
        let message = self.to_string();
        let mut status = match self {
            Self::Identity => tonic::Status::unauthenticated(message),
            Self::Format => tonic::Status::invalid_argument(message),
            Self::Forbidden => tonic::Status::permission_denied(message),
            Self::Quota => tonic::Status::resource_exhausted(message),
            Self::Unavailable => tonic::Status::unavailable(message),
        };
        if matches!(self, Self::Quota | Self::Unavailable) {
            status.metadata_mut().insert(
                "retry-after",
                tonic::metadata::MetadataValue::from_static("1"),
            );
        }
        status
    }
}
impl fmt::Display for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Identity => "authentication required",
            Self::Format => "one canonical X-Scope-OrgID is required",
            Self::Forbidden => "access denied",
            Self::Quota => "tenant quota exhausted",
            Self::Unavailable => "tenant service unavailable",
        })
    }
}
impl std::error::Error for Denied {}
impl IntoResponse for Denied {
    fn into_response(self) -> Response {
        let mut r=(self.status(),axum::Json(serde_json::json!({"status":"error","errorType":if self==Self::Quota{"quota"}else{"unavailable"},"error":self.to_string()}))).into_response();
        if matches!(self, Self::Quota | Self::Unavailable) {
            r.headers_mut().insert("retry-after", "1".parse().unwrap());
        }
        r
    }
}

#[derive(Deserialize)]
pub struct Claims {
    pub sub: String,
    tenant: TenantId,
    pub scope: String,
    pub auth_epoch: u64,
    exp: u64,
}
#[derive(Clone, Debug)]
pub struct Principal {
    pub id: TenantId,
    pub subject: String,
    pub delegated: bool,
    pub epoch: u64,
    pub action: Action,
    pub until: i64,
    pub request: [u8; 16],
}
/// Carried only over the pinned, mutually authenticated mesh. Recheck at
/// proposal and again when opening a read. No bearer token enters the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub ingress: u64,
    pub actor: [u8; 32],
    pub delegate: Option<[u8; 32]>,
    pub tenant: TenantId,
    pub auth_epoch: u64,
    pub policy_version: u64,
    pub dictionary: u64,
    pub request: [u8; 16],
    pub until: i64,
    pub action: Action,
}
impl Grant {
    pub fn permits(&self, r: &Record, action: Action) -> bool {
        self.tenant == r.id()
            && self.auth_epoch == r.auth_epoch
            && self.policy_version == r.policy_version
            && self.dictionary == r.dictionary
            && self.action == action
            && self.delegate.is_none_or(|digest| {
                action == Action::Read
                    && r.temporary_reads.iter().any(|(actor, until)| {
                        *until >= self.until && crate::codec::sha256(actor.as_bytes()) == digest
                    })
            })
            && match action {
                Action::Read => r.tenant.state.readable(),
                Action::Write => r.tenant.state.writable(),
                _ => true,
            }
    }
    pub fn fresh(&self, now: i64) -> bool {
        self.until > now && self.until <= now.saturating_add(125000)
    }
}
#[derive(Clone, Debug)]
pub struct TenantContext {
    pub cluster: Arc<str>,
    pub principal: Principal,
    pub record: Arc<Record>,
    pub grant: Grant,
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
        let grant = Grant {
            ingress: 0,
            actor: crate::codec::sha256(self.subject.as_bytes()),
            delegate: self
                .delegated
                .then(|| crate::codec::sha256(self.subject.as_bytes())),
            tenant: self.id,
            auth_epoch: self.epoch,
            policy_version: r.policy_version,
            dictionary: r.dictionary,
            request: self.request,
            until,
            action: self.action,
        };
        if !r.tenant.state.readable() || !grant.permits(&r, self.action) || !grant.fresh(now_ms()) {
            return Err(Denied::Forbidden);
        }
        Ok(TenantContext {
            cluster: cluster.into(),
            principal: self,
            record: Arc::new(r),
            grant,
        })
    }
}

pub struct Verifier {
    jwt: Option<(DecodingKey, Validation)>,
    tenant_keys: BTreeMap<TenantId, DecodingKey>,
    revoked: BTreeSet<(Option<TenantId>, [u8; 32])>,
}
fn one<'a>(h: &'a HeaderMap, key: &str) -> Option<&'a str> {
    let mut all = h.get_all(key).iter();
    let value = all.next()?.to_str().ok()?;
    all.next().is_none().then_some(value)
}
impl Verifier {
    pub fn new(auth: &Auth) -> Result<Self> {
        let jwt = if auth.mode == AuthMode::Jwt {
            let key = std::fs::read(&auth.key_ref)?;
            ensure!(key.len() >= 32, "JWT key file must hold at least 32 bytes");
            Some((
                DecodingKey::from_secret(&key),
                Self::validation(auth, Algorithm::HS256),
            ))
        } else {
            None
        };
        Ok(Self {
            jwt,
            tenant_keys: BTreeMap::new(),
            revoked: BTreeSet::new(),
        })
    }
    fn validation(auth: &Auth, algorithm: Algorithm) -> Validation {
        let mut v = Validation::new(algorithm);
        v.set_audience(&[&auth.audience]);
        v.set_issuer(&[&auth.issuer]);
        v.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
        v.validate_nbf = true;
        v.leeway = 0;
        v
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
        let jwt = key.map(|key| {
            (
                DecodingKey::from_ed_der(&key),
                Self::validation(auth, Algorithm::EdDSA),
            )
        });
        let tenant_keys = keys
            .into_iter()
            .map(|(id, k)| (id, DecodingKey::from_ed_der(&k)))
            .collect();
        Ok(Self {
            jwt,
            tenant_keys,
            revoked,
        })
    }
    pub fn authenticate(&self, h: &HeaderMap, action: Action) -> Result<Principal, Denied> {
        let now = now_ms();
        let (subject, scope, epoch, exp, bound) = match &self.jwt {
            Some((key, validation)) => {
                let jwt = one(h, "authorization")
                    .and_then(|s| s.strip_prefix("Bearer "))
                    .ok_or(Denied::Identity)?;
                let key = one(h, "x-scope-orgid")
                    .and_then(|h| h.parse::<TenantId>().ok())
                    .and_then(|t| self.tenant_keys.get(&t))
                    .unwrap_or(key);
                let c = jsonwebtoken::decode::<Claims>(jwt, key, validation)
                    .map_err(|_| Denied::Identity)?
                    .claims;
                (c.sub, c.scope, c.auth_epoch, c.exp, Some(c.tenant))
            }
            None => {
                // This mode is only reachable through the pinned TLS listener.
                let get = |k| one(h, k).ok_or(Denied::Identity);
                (
                    get("x-zm-subject")?.to_owned(),
                    get("x-zm-scope")?.to_owned(),
                    get("x-zm-auth-epoch")?
                        .parse()
                        .map_err(|_| Denied::Identity)?,
                    get("x-zm-expiry")?.parse().map_err(|_| Denied::Identity)?,
                    None,
                )
            }
        };
        let expires = i64::try_from(exp)
            .ok()
            .and_then(|t| t.checked_mul(1000))
            .ok_or(Denied::Identity)?;
        if expires <= now
            || subject.is_empty()
            || subject.len() > 256
            || subject.chars().any(char::is_control)
        {
            return Err(Denied::Identity);
        }
        let id = one(h, "x-scope-orgid")
            .ok_or(Denied::Format)?
            .parse::<TenantId>()
            .map_err(|_| Denied::Format)?;
        let has = |name: &str| scope.split_ascii_whitespace().any(|s| s == name);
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
        Ok(Principal {
            delegated,
            id,
            subject,
            epoch,
            action,
            until: expires.min(now.saturating_add(120000)),
            request: crate::codec::Id::new().bytes(),
        })
    }
}

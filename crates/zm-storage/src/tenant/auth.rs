use super::oidc::{JwksCache, MAX_JWT_BYTES};
use super::rbac::{LabelConstraint, RbacDecision, RbacRole, evaluate_roles};
use super::{Auth, AuthMode, Record, State, TenantId};
use crate::storage::now_ms;
use anyhow::{Result, ensure};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;
use std::{fmt, sync::Arc};

const MAX_KEY_FILE_BYTES: usize = 64 * 1024;

macro_rules! auth_defs {
    {
        actions { $($av:ident => $as:literal),+ $(,)? }
        denied { $($dv:ident => ($st:ident, $gc:ident, $msg:literal)),+ $(,)? }
        structs { $($(#[$m:meta])* $vis:vis struct $sn:ident { $($(#[$fm:meta])* $fv:vis $f:ident : $t:ty),+ $(,)? })+ }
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
        $($(#[$m])* $vis struct $sn { $($(#[$fm])* $fv $f: $t,)+ })+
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
        pub struct Claims {
            pub sub: String,
            tenant: TenantId,
            #[serde(default)]
            pub scope: String,
            #[serde(default)]
            pub roles: Vec<String>,
            pub auth_epoch: u64,
            exp: u64,
            #[serde(default)]
            nbf: Option<u64>,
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
            /// Effective DNF label scope (OR of AND-groups); empty means unrestricted.
            pub label_filters: Vec<Vec<LabelConstraint>>,
        }
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub struct Grant {
            pub ingress: u64, pub actor: [u8; 32], pub delegate: Option<[u8; 32]>, pub tenant: TenantId,
            pub auth_epoch: u64, pub policy_version: u64, pub dictionary: u64, pub request: [u8; 16], pub until: i64, pub action: Action,
        }
        #[derive(Clone, Debug)]
        pub struct TenantContext {
            pub cluster: Arc<str>,
            pub principal: Principal,
            pub record: Arc<Record>,
            pub grant: Grant,
            /// Effective DNF label scope (OR of AND-groups); empty means unrestricted.
            pub label_filters: Vec<Vec<LabelConstraint>>,
        }
        #[derive(Default)]
        pub struct Verifier {
            jwt: Option<(DecodingKey, Validation)>,
            oidc: Option<Arc<JwksCache>>,
            rbac_roles: BTreeMap<String, RbacRole>,
            tenant_keys: BTreeMap<TenantId, DecodingKey>,
            revoked: BTreeSet<(Option<TenantId>, [u8; 32])>,
        }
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
    pub fn is_label_restricted(&self) -> bool {
        !self.label_filters.is_empty()
    }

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
        let label_filters = self.label_filters.clone();
        let (cluster, record) = (cluster.into(), Arc::new(r));
        Ok(TenantContext {
            cluster,
            principal: self,
            record,
            grant,
            label_filters,
        })
    }
}

impl TenantContext {
    pub fn is_label_restricted(&self) -> bool {
        !self.label_filters.is_empty()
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
fn valid_bearer(h: &HeaderMap) -> Result<&str, Denied> {
    let raw = one(h, "authorization")
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or(Denied::Identity)?;
    if raw.is_empty() || raw.len() > MAX_JWT_BYTES || raw.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(Denied::Identity);
    }
    Ok(raw)
}

fn read_bounded_key(path: &std::path::Path) -> Result<Vec<u8>> {
    let file = std::fs::File::open(path)?;
    let meta = file.metadata()?;
    ensure!(meta.is_file(), "JWT key_ref must be a regular file");
    ensure!(
        meta.len() <= MAX_KEY_FILE_BYTES as u64,
        "JWT key file exceeds {MAX_KEY_FILE_BYTES} bytes"
    );
    let mut key = Vec::with_capacity((meta.len() as usize).min(MAX_KEY_FILE_BYTES));
    file.take((MAX_KEY_FILE_BYTES + 1) as u64)
        .read_to_end(&mut key)?;
    ensure!(
        key.len() <= MAX_KEY_FILE_BYTES,
        "JWT key file exceeds {MAX_KEY_FILE_BYTES} bytes"
    );
    ensure!(key.len() >= 32, "JWT key file must hold at least 32 bytes");
    Ok(key)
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
        for (name, role) in &auth.rbac_roles {
            ensure!(!name.trim().is_empty(), "empty rbac role name");
            role.validate()?;
        }
        let jwt = (auth.mode == AuthMode::Jwt)
            .then(|| -> Result<_> {
                ensure!(!auth.issuer.is_empty(), "JWT issuer is required");
                ensure!(!auth.audience.is_empty(), "JWT audience is required");
                let key = read_bounded_key(&auth.key_ref)?;
                let k = DecodingKey::from_secret(&key);
                Ok(Self::jwt_cfg(auth, k, Algorithm::HS256))
            })
            .transpose()?;
        let oidc = (auth.mode == AuthMode::Oidc)
            .then(|| JwksCache::from_auth(auth).map(Arc::new))
            .transpose()?;
        Ok(Self {
            jwt,
            oidc,
            rbac_roles: auth.rbac_roles.clone(),
            ..Default::default()
        })
    }

    /// Arc-swap friendly constructor for live configuration hot-reload.
    pub fn from_auth_arc(auth: &Auth) -> Result<Arc<Self>> {
        Self::new(auth).map(Arc::new)
    }

    /// Build a reloaded [`Verifier`] from updated [`Auth`] config, preserving the warm
    /// [`JwksCache`] whenever OIDC issuer/audience/JWKS coordinates are unchanged.
    pub fn reload(&self, auth: &Auth) -> Result<Self> {
        let mut next = Self::new(auth)?;
        if let (Some(prev_oidc), Some(next_oidc)) = (&self.oidc, &next.oidc)
            && prev_oidc.config_key() == next_oidc.config_key()
        {
            next.oidc = Some(prev_oidc.clone());
        }
        next.revoked.clone_from(&self.revoked);
        Ok(next)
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
        for (name, role) in &auth.rbac_roles {
            ensure!(!name.trim().is_empty(), "empty rbac role name");
            role.validate()?;
        }
        let ed = |k: [u8; 32]| DecodingKey::from_ed_der(&k);
        let jwt = key.map(|k| Self::jwt_cfg(auth, ed(k), Algorithm::EdDSA));
        let oidc = (auth.mode == AuthMode::Oidc)
            .then(|| JwksCache::from_auth(auth).map(Arc::new))
            .transpose()?;
        let tenant_keys = keys.into_iter().map(|(id, k)| (id, ed(k))).collect();
        Ok(Self {
            jwt,
            oidc,
            rbac_roles: auth.rbac_roles.clone(),
            tenant_keys,
            revoked,
        })
    }

    /// Access the underlying OIDC [`JwksCache`], if configured in [`AuthMode::Oidc`].
    pub fn oidc_cache(&self) -> Option<&Arc<JwksCache>> {
        self.oidc.as_ref()
    }

    pub fn authenticate(&self, h: &HeaderMap, action: Action) -> Result<Principal, Denied> {
        let now = now_ms();
        let (subject, scope, roles, epoch, exp, bound_tenants) = if let Some(oidc) = &self.oidc {
            let jwt = valid_bearer(h)?;
            let c = oidc.verify(jwt).map_err(err_id)?;
            (c.subject, c.scope, c.roles, c.auth_epoch, c.exp, c.tenants)
        } else if let Some((key, val)) = &self.jwt {
            let jwt = valid_bearer(h)?;
            let tk = one(h, "x-scope-orgid")
                .and_then(|v| v.parse().ok())
                .and_then(|t| self.tenant_keys.get(&t));
            let c = jsonwebtoken::decode::<Claims>(jwt, tk.unwrap_or(key), val)
                .map_err(err_id)?
                .claims;
            let now_secs = u64::try_from(now / 1000).unwrap_or(0);
            if c.nbf.is_some_and(|n| n > now_secs) {
                return Err(Denied::Identity);
            }
            (
                c.sub,
                c.scope,
                c.roles,
                c.auth_epoch,
                c.exp,
                Some(vec![c.tenant]),
            )
        } else {
            let g = |k| one(h, k).ok_or(Denied::Identity);
            let ep = g("x-zm-auth-epoch")?.parse().map_err(err_id)?;
            let ex = g("x-zm-expiry")?.parse().map_err(err_id)?;
            let raw_scope = g("x-zm-scope")?;
            if raw_scope.len() > 4096 || raw_scope.chars().any(char::is_control) {
                return Err(Denied::Identity);
            }
            let roles = match one(h, "x-zm-roles") {
                Some(r) => {
                    if r.len() > 4096 || r.chars().any(char::is_control) {
                        return Err(Denied::Identity);
                    }
                    r.split(|c: char| c.is_ascii_whitespace() || c == ',')
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                        .collect()
                }
                None => Vec::new(),
            };
            (
                g("x-zm-subject")?.to_owned(),
                raw_scope.to_owned(),
                roles,
                ep,
                ex,
                None,
            )
        };
        let exp = i64::try_from(exp)
            .ok()
            .and_then(|t| t.checked_mul(1000))
            .ok_or(Denied::Identity)?;
        let bad = exp <= now
            || subject.trim().is_empty()
            || subject.len() > 256
            || subject.chars().any(char::is_control);
        if bad {
            return Err(Denied::Identity);
        }
        let id: TenantId = one(h, "x-scope-orgid")
            .ok_or(Denied::Format)?
            .parse()
            .map_err(|_| Denied::Format)?;
        if let Some(allowed_tenants) = bound_tenants
            && !allowed_tenants.contains(&id)
        {
            return Err(Denied::Forbidden);
        }

        let has = |n: &str| scope.split_ascii_whitespace().any(|s| s == n);
        let (delegated, label_filters) = if !self.rbac_roles.is_empty() {
            match evaluate_roles(&self.rbac_roles, &roles, action) {
                RbacDecision::Unrestricted => (false, Vec::new()),
                RbacDecision::Scoped(scopes) => (false, scopes),
                RbacDecision::Denied => {
                    if action == Action::Read && has("temporary_read") {
                        (true, Vec::new())
                    } else {
                        return Err(Denied::Forbidden);
                    }
                }
            }
        } else {
            let delegated = action == Action::Read && !has(action.scope()) && has("temporary_read");
            if !(delegated || has(action.scope())) {
                return Err(Denied::Forbidden);
            }
            (delegated, Vec::new())
        };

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
            label_filters,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::oidc::test_support::{ed25519_test_key, rsa_test_key, sign_jwt};
    use crate::tenant::{MatchOpKind, Tenant};
    use serde_json::json;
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
                    label_filters: Vec::new(),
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

    #[test]
    fn oidc_verifier_enforces_rbac_roles_label_filters_and_reload() {
        let dir = tempfile::tempdir().unwrap();
        let (rsa_enc, rsa_jwk) = rsa_test_key("k-rsa");
        let (ed_enc, ed_jwk) = ed25519_test_key("k-ed");
        let jwks_path = dir.path().join("jwks.json");
        std::fs::write(
            &jwks_path,
            serde_json::to_vec(&json!({"keys": [rsa_jwk, ed_jwk]})).unwrap(),
        )
        .unwrap();

        let mut rbac_roles = BTreeMap::new();
        rbac_roles.insert(
            "team_a_ro".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![
                    LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a"),
                    LabelConstraint::new("service", MatchOpKind::Re, "pay-.*"),
                ],
            },
        );
        rbac_roles.insert(
            "team_b_ro".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-b")],
            },
        );
        rbac_roles.insert(
            "writer".into(),
            RbacRole {
                actions: vec![Action::Write],
                label_selectors: vec![],
            },
        );

        let mut auth = Auth {
            mode: AuthMode::Oidc,
            issuer: "https://idp.example.com".into(),
            audience: "zerometrics".into(),
            jwks_url: format!("file://{}", jwks_path.display()),
            roles_claim: "realm_access.roles".into(),
            rbac_roles,
            ..Default::default()
        };

        let verifier = Verifier::new(&auth).unwrap();
        let exp = (now_ms() / 1000) as u64 + 600;

        let make_headers = |tok: &str, tid: &str| {
            let mut h = HeaderMap::new();
            h.insert("authorization", format!("Bearer {tok}").parse().unwrap());
            h.insert("x-scope-orgid", tid.parse().unwrap());
            h
        };

        // Token with two scoped read roles -> OR of AND-groups propagated to Principal & TenantContext.
        let tok_multi = sign_jwt(
            Algorithm::RS256,
            "k-rsa",
            &rsa_enc,
            &json!({
                "iss": "https://idp.example.com",
                "aud": "zerometrics",
                "sub": "alice",
                "tenant": "42",
                "realm_access": { "roles": ["team_a_ro", "team_b_ro"] },
                "exp": exp,
            }),
        );
        let p = verifier
            .authenticate(&make_headers(&tok_multi, "42"), Action::Read)
            .unwrap();
        assert!(p.is_label_restricted());
        assert_eq!(p.label_filters.len(), 2);
        assert_eq!(p.label_filters[0].len(), 2);
        assert_eq!(p.label_filters[1].len(), 1);

        // Bind propagates `label_filters` onto `TenantContext`.
        let rec = Record::new(
            Tenant {
                ha: None,
                id: "42".parse().unwrap(),
                name: "acme".into(),
                state: State::Active,
                placement_id: String::new(),
                storage_binding: None,
                storage_binding_version: None,
                retention_hold: false,
                quotas: Default::default(),
                policy: Default::default(),
            },
            0,
        );
        let ctx = p.bind("prod", rec).unwrap();
        assert!(ctx.is_label_restricted());
        assert_eq!(ctx.label_filters.len(), 2);

        // Write denied for read-only roles (fail-closed).
        assert_eq!(
            verifier
                .authenticate(&make_headers(&tok_multi, "42"), Action::Write)
                .unwrap_err(),
            Denied::Forbidden
        );

        // Cross-tenant header forgery denied (fail-closed).
        assert_eq!(
            verifier
                .authenticate(&make_headers(&tok_multi, "99"), Action::Read)
                .unwrap_err(),
            Denied::Forbidden
        );

        // EdDSA token with unrestricted writer role -> empty label_filters.
        let tok_writer = sign_jwt(
            Algorithm::EdDSA,
            "k-ed",
            &ed_enc,
            &json!({
                "iss": "https://idp.example.com",
                "aud": "zerometrics",
                "sub": "ingestor",
                "tenant": "42",
                "realm_access": { "roles": ["writer"] },
                "exp": exp,
            }),
        );
        let pw = verifier
            .authenticate(&make_headers(&tok_writer, "42"), Action::Write)
            .unwrap();
        assert!(!pw.is_label_restricted());

        // Hot-reload updates RBAC roles while reusing the warm JWKS cache.
        auth.rbac_roles.insert(
            "team_a_ro".into(),
            RbacRole {
                actions: vec![Action::Read, Action::Write],
                label_selectors: vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a")],
            },
        );
        let reloaded = verifier.reload(&auth).unwrap();
        assert!(Arc::ptr_eq(
            verifier.oidc_cache().unwrap(),
            reloaded.oidc_cache().unwrap()
        ));
        let p_after = reloaded
            .authenticate(&make_headers(&tok_multi, "42"), Action::Write)
            .unwrap();
        assert_eq!(p_after.label_filters.len(), 1);
    }

    #[test]
    fn jwt_verifier_rejects_oversized_tokens_bad_nbf_whitespace_sub_and_missing_role() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("jwt.key");
        let secret = b"0123456789abcdef0123456789abcdef";
        std::fs::write(&key_path, secret).unwrap();

        let mut rbac_roles = BTreeMap::new();
        rbac_roles.insert(
            "reader".into(),
            RbacRole {
                actions: vec![Action::Read],
                label_selectors: vec![LabelConstraint::new("namespace", MatchOpKind::Eq, "team-a")],
            },
        );
        rbac_roles.insert(
            "writer".into(),
            RbacRole {
                actions: vec![Action::Write],
                label_selectors: vec![],
            },
        );

        let auth = Auth {
            mode: AuthMode::Jwt,
            issuer: "https://issuer.local".into(),
            audience: "zerometrics".into(),
            key_ref: key_path,
            rbac_roles,
            ..Default::default()
        };
        let verifier = Verifier::new(&auth).unwrap();
        let exp = (now_ms() / 1000) as u64 + 600;
        let enc = jsonwebtoken::EncodingKey::from_secret(secret);
        let mk_hdrs = |tok: &str| {
            let mut h = HeaderMap::new();
            h.insert("authorization", format!("Bearer {tok}").parse().unwrap());
            h.insert("x-scope-orgid", "42".parse().unwrap());
            h
        };

        // Oversized Authorization Bearer (> 16 KiB) rejected with Identity.
        let huge_tok = "a".repeat(MAX_JWT_BYTES + 10);
        assert_eq!(
            verifier
                .authenticate(&mk_hdrs(&huge_tok), Action::Read)
                .unwrap_err(),
            Denied::Identity
        );

        // Invalid nbf type ("bad") rejected.
        let tok_bad_nbf = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &json!({
                "iss": "https://issuer.local",
                "aud": "zerometrics",
                "sub": "alice",
                "tenant": "42",
                "auth_epoch": 1,
                "roles": ["reader"],
                "nbf": "bad",
                "exp": exp,
            }),
            &enc,
        )
        .unwrap();
        assert_eq!(
            verifier
                .authenticate(&mk_hdrs(&tok_bad_nbf), Action::Read)
                .unwrap_err(),
            Denied::Identity
        );

        // Whitespace-only sub rejected.
        let tok_ws_sub = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &json!({
                "iss": "https://issuer.local",
                "aud": "zerometrics",
                "sub": "   ",
                "tenant": "42",
                "auth_epoch": 1,
                "roles": ["reader"],
                "exp": exp,
            }),
            &enc,
        )
        .unwrap();
        assert_eq!(
            verifier
                .authenticate(&mk_hdrs(&tok_ws_sub), Action::Read)
                .unwrap_err(),
            Denied::Identity
        );

        // Multi-role merge: unrestricted Write role + scoped Read role MUST NOT grant
        // unrestricted Read or any Operate privilege!
        let tok_both = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &json!({
                "iss": "https://issuer.local",
                "aud": "zerometrics",
                "sub": "alice",
                "tenant": "42",
                "auth_epoch": 1,
                "roles": ["reader", "writer"],
                "exp": exp,
            }),
            &enc,
        )
        .unwrap();
        let p_read = verifier
            .authenticate(&mk_hdrs(&tok_both), Action::Read)
            .unwrap();
        assert!(p_read.is_label_restricted());
        assert_eq!(p_read.label_filters.len(), 1);
        assert_eq!(
            verifier
                .authenticate(&mk_hdrs(&tok_both), Action::Operate)
                .unwrap_err(),
            Denied::Forbidden
        );

        // Empty roles fail closed.
        let tok_norole = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(Algorithm::HS256),
            &json!({
                "iss": "https://issuer.local",
                "aud": "zerometrics",
                "sub": "alice",
                "tenant": "42",
                "auth_epoch": 1,
                "roles": [],
                "scope": "read write operate platform",
                "exp": exp,
            }),
            &enc,
        )
        .unwrap();
        assert_eq!(
            verifier
                .authenticate(&mk_hdrs(&tok_norole), Action::Read)
                .unwrap_err(),
            Denied::Forbidden
        );
    }
}

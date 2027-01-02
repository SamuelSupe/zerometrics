//! Enterprise OIDC / JWT verification backed by thread-safe cached JWKS (`https://`, `http://`, `file:///`).
//!
//! Security invariants:
//! - Strictly allowlists asymmetric signature algorithms: `RS256`, `RS384`, `RS512`,
//!   `ES256`, `ES384`, `EdDSA`.
//! - Explicitly rejects `"alg": "none"`, symmetric HMAC algorithms (`HS256`/`HS384`/`HS512`),
//!   symmetric JWK (`kty: "oct"`), encryption-only JWKs (`use: "enc"`), and JWK-to-header
//!   algorithm/key-family mismatches (eliminating algorithm confusion attacks).
//! - Enforces `iss`, `aud`, `exp`, `nbf`, and `sub` with zero leeway.
//! - Protects JWKS endpoints against unknown-`kid` refresh storms via single-flight locking
//!   and bounded cooldown.

use super::{Auth, TenantId, valid_jwks_url};
use anyhow::{Context, Result, anyhow, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::jwk::{
    AlgorithmParameters, EllipticCurve, Jwk, JwkSet, KeyAlgorithm, KeyOperations, PublicKeyUse,
};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use opendal::raw::oio::ReadStream as _;
use opendal::{Buffer, HttpTransport};
use opendal_http_transport_reqwest::ReqwestTransport;
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub(crate) const MAX_JWT_BYTES: usize = 16 * 1024;
const MAX_JWKS_BYTES: usize = 1 << 20;
const MAX_JWKS_KEYS: usize = 1024;
const MAX_KID_BYTES: usize = 256;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HTTP_FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_UNKNOWN_KID_COOLDOWN: Duration = Duration::from_secs(10);

/// Decoded and verified OIDC token claims.
#[derive(Clone, Debug)]
pub struct VerifiedOidcClaims {
    pub subject: String,
    pub tenants: Option<Vec<TenantId>>,
    pub roles: Vec<String>,
    pub scope: String,
    pub auth_epoch: u64,
    pub exp: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OidcConfigKey {
    pub jwks_url: String,
    pub issuer: String,
    pub audience: String,
    pub refresh_secs: u64,
    pub tenant_claim: String,
    pub roles_claim: String,
    pub scope_claim: String,
}

impl OidcConfigKey {
    pub(crate) fn from_auth(auth: &Auth) -> Self {
        Self {
            jwks_url: auth.jwks_url.clone(),
            issuer: auth.issuer.clone(),
            audience: auth.audience.clone(),
            refresh_secs: auth.jwks_refresh_secs,
            tenant_claim: auth.tenant_claim.clone(),
            roles_claim: auth.roles_claim.clone(),
            scope_claim: auth.scope_claim.clone(),
        }
    }
}

#[derive(Default)]
struct CachedJwks {
    keys: Option<JwkSet>,
    fetched_at: Option<Instant>,
}

#[derive(Default)]
struct RefreshGuard {
    last_attempt: Option<Instant>,
    last_failure: Option<Instant>,
}

/// Thread-safe cached JWKS verifier with TTL refresh and single-flight unknown-`kid` protection.
pub struct JwksCache {
    cfg: OidcConfigKey,
    ttl: Duration,
    unknown_kid_cooldown: Duration,
    connect_timeout: Duration,
    fetch_timeout: Duration,
    state: RwLock<CachedJwks>,
    refresh_lock: Mutex<RefreshGuard>,
}

impl JwksCache {
    /// Construct a new JWKS cache from [`Auth`].
    ///
    /// For `file:///...` sources, eagerly loads and validates the JWKS document.
    /// For `http://...` and `https://...` sources, validates URL syntax and loads lazily
    /// (or immediately when [`Self::refresh_async`] / [`Self::refresh_blocking`] is called).
    pub fn from_auth(auth: &Auth) -> Result<Self> {
        ensure!(!auth.issuer.is_empty(), "OIDC issuer is required");
        ensure!(!auth.audience.is_empty(), "OIDC audience is required");
        ensure!(
            valid_jwks_url(&auth.jwks_url),
            "invalid OIDC jwks_url {:?}",
            auth.jwks_url
        );
        ensure!(
            (1..=86_400).contains(&auth.jwks_refresh_secs),
            "invalid OIDC jwks_refresh_secs"
        );
        let cache = Self {
            cfg: OidcConfigKey::from_auth(auth),
            ttl: Duration::from_secs(auth.jwks_refresh_secs),
            unknown_kid_cooldown: DEFAULT_UNKNOWN_KID_COOLDOWN,
            connect_timeout: HTTP_CONNECT_TIMEOUT,
            fetch_timeout: HTTP_FETCH_TIMEOUT,
            state: RwLock::new(CachedJwks::default()),
            refresh_lock: Mutex::new(RefreshGuard::default()),
        };
        if auth.jwks_url.starts_with("file:///") {
            cache.refresh_blocking()?;
        }
        Ok(cache)
    }

    /// Construct a `JwksCache` pre-populated with an in-memory [`JwkSet`] (useful for tests/offline).
    pub fn from_jwk_set(auth: &Auth, jwks: JwkSet) -> Result<Self> {
        ensure!(!auth.issuer.is_empty(), "OIDC issuer is required");
        ensure!(!auth.audience.is_empty(), "OIDC audience is required");
        ensure!(!jwks.keys.is_empty(), "JWKS contains zero keys");
        ensure!(
            jwks.keys.len() <= MAX_JWKS_KEYS,
            "JWKS exceeds {MAX_JWKS_KEYS} keys"
        );
        let now = Instant::now();
        Ok(Self {
            cfg: OidcConfigKey::from_auth(auth),
            ttl: Duration::from_secs(auth.jwks_refresh_secs.max(1)),
            unknown_kid_cooldown: DEFAULT_UNKNOWN_KID_COOLDOWN,
            connect_timeout: HTTP_CONNECT_TIMEOUT,
            fetch_timeout: HTTP_FETCH_TIMEOUT,
            state: RwLock::new(CachedJwks {
                keys: Some(jwks),
                fetched_at: Some(now),
            }),
            refresh_lock: Mutex::new(RefreshGuard::default()),
        })
    }

    pub(crate) fn config_key(&self) -> &OidcConfigKey {
        &self.cfg
    }

    #[cfg(test)]
    pub(crate) fn with_cooldown(mut self, cooldown: Duration) -> Self {
        self.unknown_kid_cooldown = cooldown;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_timeouts(mut self, connect: Duration, total: Duration) -> Self {
        self.connect_timeout = connect;
        self.fetch_timeout = total;
        self
    }

    /// Asynchronously fetch and replace the cached JWKS set.
    pub async fn refresh_async(&self) -> Result<()> {
        let jwks =
            fetch_jwks_async(&self.cfg.jwks_url, self.connect_timeout, self.fetch_timeout).await?;
        let now = Instant::now();
        {
            let mut st = self.state.write();
            st.keys = Some(jwks);
            st.fetched_at = Some(now);
        }
        let mut g = self.refresh_lock.lock();
        g.last_attempt = Some(now);
        g.last_failure = None;
        Ok(())
    }

    /// Synchronously fetch and replace the cached JWKS set (safe from any sync or Tokio thread).
    pub fn refresh_blocking(&self) -> Result<()> {
        let mut guard = self.refresh_lock.lock();
        let jwks =
            fetch_jwks_blocking(&self.cfg.jwks_url, self.connect_timeout, self.fetch_timeout)?;
        let now = Instant::now();
        {
            let mut st = self.state.write();
            st.keys = Some(jwks);
            st.fetched_at = Some(now);
        }
        guard.last_attempt = Some(now);
        guard.last_failure = None;
        Ok(())
    }

    /// Single-flight refresh honoring TTL, unknown-`kid` cooldown, and transient-outage backoff.
    fn maybe_refresh(&self, missing_kid: Option<&str>) -> Result<()> {
        let mut guard = self.refresh_lock.lock();
        let now = Instant::now();

        // Double-check after acquiring the single-flight lock in case another thread just refreshed.
        {
            let st = self.state.read();
            let fresh = st
                .fetched_at
                .is_some_and(|t| now.saturating_duration_since(t) < self.ttl);
            if fresh
                && let Some(keys) = &st.keys
                && missing_kid.is_none_or(|kid| keys.find(kid).is_some())
            {
                return Ok(());
            }
        }

        // Apply cooldown against unknown-`kid` refresh storms and repeated dead-IdP retries
        // when cached keys are already available (never block initial cold load).
        let has_keys = self.state.read().keys.is_some();
        if has_keys {
            if missing_kid.is_some()
                && guard
                    .last_attempt
                    .is_some_and(|t| now.saturating_duration_since(t) < self.unknown_kid_cooldown)
            {
                return Ok(());
            }
            if missing_kid.is_none()
                && guard.last_failure.is_some_and(|t| {
                    now.saturating_duration_since(t) < self.unknown_kid_cooldown.min(self.ttl)
                })
            {
                return Ok(());
            }
        }

        let res = fetch_jwks_blocking(&self.cfg.jwks_url, self.connect_timeout, self.fetch_timeout);
        // Record completion timestamp AFTER fetch so slow upstreams cannot cause immediate
        // back-to-back storms among threads waiting on `refresh_lock`.
        let finished = Instant::now();
        guard.last_attempt = Some(finished);
        match res {
            Ok(jwks) => {
                let mut st = self.state.write();
                st.keys = Some(jwks);
                st.fetched_at = Some(finished);
                guard.last_failure = None;
                Ok(())
            }
            Err(e) => {
                guard.last_failure = Some(finished);
                // If we still hold keys from an earlier fetch, keep serving them on transient
                // upstream outage while returning the error if completely empty.
                if self.state.read().keys.is_some() {
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    fn is_expired(&self) -> bool {
        let st = self.state.read();
        match (st.keys.as_ref(), st.fetched_at) {
            (Some(_), Some(at)) => at.elapsed() >= self.ttl,
            _ => true,
        }
    }

    fn lookup_key(&self, kid: Option<&str>, alg: Algorithm) -> Option<Jwk> {
        let st = self.state.read();
        let set = st.keys.as_ref()?;
        match kid {
            Some(k) => {
                let mut compatible = set.keys.iter().filter(|j| {
                    j.common.key_id.as_deref() == Some(k) && jwk_compatible(j, alg).is_ok()
                });
                let first = compatible.next()?;
                // Reject ambiguous duplicate compatible keys sharing the same kid.
                if compatible.next().is_some() {
                    return None;
                }
                Some(first.clone())
            }
            None => {
                let mut compatible = set.keys.iter().filter(|j| jwk_compatible(j, alg).is_ok());
                let first = compatible.next()?;
                // Reject ambiguous kid-less JWTs when multiple compatible keys exist.
                if compatible.next().is_some() {
                    return None;
                }
                Some(first.clone())
            }
        }
    }

    /// Verify a compact JWS bearer token against cached JWKS and extract normalized claims.
    pub fn verify(&self, token: &str) -> Result<VerifiedOidcClaims> {
        let alg = inspect_and_allow_alg(token)?;
        let header =
            jsonwebtoken::decode_header(token).map_err(|e| anyhow!("invalid JWT header: {e}"))?;
        ensure!(header.alg == alg, "JWT algorithm mismatch");
        if let Some(kid) = header.kid.as_deref() {
            ensure!(
                !kid.is_empty() && kid.len() <= MAX_KID_BYTES && !kid.chars().any(char::is_control),
                "invalid JWT kid header"
            );
        }

        if self.is_expired() {
            self.maybe_refresh(None)?;
        }

        let jwk = match self.lookup_key(header.kid.as_deref(), alg) {
            Some(k) => k,
            None => {
                self.maybe_refresh(header.kid.as_deref())?;
                self.lookup_key(header.kid.as_deref(), alg)
                    .ok_or_else(|| anyhow!("no matching JWK found for token"))?
            }
        };

        jwk_compatible(&jwk, alg)?;
        let key = DecodingKey::from_jwk(&jwk)
            .map_err(|e| anyhow!("failed to construct decoding key from JWK: {e}"))?;

        let mut val = Validation::new(alg);
        val.set_issuer(&[&self.cfg.issuer]);
        val.set_audience(&[&self.cfg.audience]);
        val.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
        val.validate_exp = true;
        val.validate_nbf = true;
        val.leeway = 0;

        let claims = jsonwebtoken::decode::<Map<String, Value>>(token, &key, &val)
            .map_err(|e| anyhow!("JWT verification failed: {e}"))?
            .claims;

        extract_claims(&self.cfg, &claims)
    }
}

/// Parse the raw JWT header JSON first to explicitly reject oversized/malformed tokens,
/// `"alg": "none"`, and any algorithm outside the strict asymmetric allowlist
/// (`RS256`, `RS384`, `RS512`, `ES256`, `ES384`, `EdDSA`).
fn inspect_and_allow_alg(token: &str) -> Result<Algorithm> {
    ensure!(
        !token.is_empty() && token.len() <= MAX_JWT_BYTES,
        "JWT exceeds maximum allowed size"
    );
    ensure!(
        !token.bytes().any(|b| b <= 0x20 || b == 0x7f),
        "JWT contains disallowed whitespace or control characters"
    );
    let mut parts = token.split('.');
    let hdr_b64 = parts.next().context("malformed JWT: missing header")?;
    let payload_b64 = parts.next().context("malformed JWT: missing payload")?;
    let sig_b64 = parts.next().context("malformed JWT: missing signature")?;
    ensure!(parts.next().is_none(), "malformed JWT: extra segments");
    ensure!(
        !hdr_b64.is_empty() && !payload_b64.is_empty(),
        "empty JWT segment"
    );
    ensure!(!sig_b64.is_empty(), "unsigned JWT rejected");

    let hdr_bytes = URL_SAFE_NO_PAD
        .decode(hdr_b64)
        .map_err(|_| anyhow!("invalid JWT header base64"))?;
    let hdr_val: Value =
        serde_json::from_slice(&hdr_bytes).map_err(|_| anyhow!("invalid JWT header JSON"))?;
    let alg_str = hdr_val
        .get("alg")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("missing JWT alg header"))?;
    ensure!(
        !alg_str.eq_ignore_ascii_case("none"),
        "JWT alg=none explicitly rejected"
    );

    match alg_str {
        "RS256" => Ok(Algorithm::RS256),
        "RS384" => Ok(Algorithm::RS384),
        "RS512" => Ok(Algorithm::RS512),
        "ES256" => Ok(Algorithm::ES256),
        "ES384" => Ok(Algorithm::ES384),
        "EdDSA" => Ok(Algorithm::EdDSA),
        other => bail!("disallowed JWT algorithm {other:?}"),
    }
}

/// Verify that a JWK is an asymmetric signature key strictly matching `alg`.
fn jwk_compatible(jwk: &Jwk, alg: Algorithm) -> Result<()> {
    if let Some(use_kind) = &jwk.common.public_key_use {
        ensure!(
            *use_kind == PublicKeyUse::Signature,
            "JWK public key use must be signature"
        );
    }
    if let Some(ops) = &jwk.common.key_operations {
        ensure!(
            ops.contains(&KeyOperations::Verify),
            "JWK key_ops does not allow signature verification"
        );
    }
    if let Some(jwk_alg) = jwk.common.key_algorithm {
        let matches = matches!(
            (jwk_alg, alg),
            (KeyAlgorithm::RS256, Algorithm::RS256)
                | (KeyAlgorithm::RS384, Algorithm::RS384)
                | (KeyAlgorithm::RS512, Algorithm::RS512)
                | (KeyAlgorithm::ES256, Algorithm::ES256)
                | (KeyAlgorithm::ES384, Algorithm::ES384)
                | (KeyAlgorithm::EdDSA, Algorithm::EdDSA)
        );
        ensure!(matches, "JWK alg {jwk_alg:?} mismatches JWT alg {alg:?}");
    }
    match (&jwk.algorithm, alg) {
        (AlgorithmParameters::RSA(_), Algorithm::RS256 | Algorithm::RS384 | Algorithm::RS512) => {
            Ok(())
        }
        (AlgorithmParameters::EllipticCurve(ec), Algorithm::ES256)
            if ec.curve == EllipticCurve::P256 =>
        {
            Ok(())
        }
        (AlgorithmParameters::EllipticCurve(ec), Algorithm::ES384)
            if ec.curve == EllipticCurve::P384 =>
        {
            Ok(())
        }
        (AlgorithmParameters::OctetKeyPair(okp), Algorithm::EdDSA)
            if okp.curve == EllipticCurve::Ed25519 =>
        {
            Ok(())
        }
        (AlgorithmParameters::OctetKey(_), _) => {
            bail!("symmetric JWK (kty=oct) rejected for OIDC")
        }
        _ => bail!("JWK key family/curve incompatible with JWT alg {alg:?}"),
    }
}

fn lookup_claim<'a>(claims: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return None;
    }
    if let Some(v) = claims.get(path) {
        return Some(v);
    }
    let mut parts = path.split('.');
    let first = parts.next()?;
    let mut cur = claims.get(first)?;
    for seg in parts {
        cur = cur.as_object()?.get(seg)?;
    }
    Some(cur)
}

fn parse_tenant_value(v: &Value) -> Result<Vec<TenantId>> {
    match v {
        Value::String(s) => Ok(vec![
            s.parse::<TenantId>()
                .map_err(|e| anyhow!("invalid tenant claim {s:?}: {e}"))?,
        ]),
        Value::Number(n) => {
            let id = n
                .as_u64()
                .ok_or_else(|| anyhow!("negative or non-integer tenant claim"))?;
            Ok(vec![
                id.to_string()
                    .parse::<TenantId>()
                    .map_err(|e| anyhow!("invalid tenant claim {id}: {e}"))?,
            ])
        }
        Value::Array(arr) => {
            ensure!(!arr.is_empty(), "empty tenant claim array");
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = match item {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n
                        .as_u64()
                        .ok_or_else(|| anyhow!("invalid numeric tenant claim in array"))?
                        .to_string(),
                    _ => bail!("unsupported tenant claim array element"),
                };
                out.push(
                    s.parse::<TenantId>()
                        .map_err(|e| anyhow!("invalid tenant claim {s:?}: {e}"))?,
                );
            }
            Ok(out)
        }
        _ => bail!("unsupported tenant claim JSON type"),
    }
}

fn extract_roles(v: Option<&Value>) -> Vec<String> {
    match v {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect(),
        Some(Value::String(s)) => s
            .split(|c: char| c.is_ascii_whitespace() || c == ',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

fn extract_scope(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        _ => String::new(),
    }
}

fn extract_claims(cfg: &OidcConfigKey, claims: &Map<String, Value>) -> Result<VerifiedOidcClaims> {
    let subject = claims
        .get("sub")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
        .ok_or_else(|| anyhow!("missing or invalid sub claim"))?
        .to_owned();
    let iss = claims
        .get("iss")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("missing or invalid iss claim"))?;
    ensure!(iss == cfg.issuer, "issuer claim mismatch");
    let aud_ok = match claims.get("aud") {
        Some(Value::String(s)) => !s.is_empty() && s == &cfg.audience,
        Some(Value::Array(arr)) => arr
            .iter()
            .any(|v| v.as_str().is_some_and(|s| s == cfg.audience)),
        _ => false,
    };
    ensure!(aud_ok, "missing or invalid aud claim");

    let now_secs = u64::try_from(crate::storage::now_ms() / 1000).unwrap_or(0);
    let exp = claims
        .get("exp")
        .and_then(Value::as_u64)
        .ok_or_else(|| anyhow!("missing or invalid exp claim"))?;
    ensure!(exp > now_secs, "JWT is expired");
    if let Some(nbf_val) = claims.get("nbf") {
        let nbf = nbf_val
            .as_u64()
            .ok_or_else(|| anyhow!("invalid nbf claim"))?;
        ensure!(nbf <= now_secs, "JWT nbf is in the future");
    }

    let auth_epoch = claims
        .get("auth_epoch")
        .and_then(Value::as_u64)
        .unwrap_or(1);

    let tenants = if cfg.tenant_claim.is_empty() {
        None
    } else {
        let raw = lookup_claim(claims, &cfg.tenant_claim)
            .ok_or_else(|| anyhow!("missing tenant claim {:?}", cfg.tenant_claim))?;
        Some(parse_tenant_value(raw)?)
    };

    let roles = extract_roles(lookup_claim(claims, &cfg.roles_claim));
    let scope = extract_scope(lookup_claim(claims, &cfg.scope_claim));

    Ok(VerifiedOidcClaims {
        subject,
        tenants,
        roles,
        scope,
        auth_epoch,
        exp,
    })
}

fn jwks_file_path(url: &str) -> Option<PathBuf> {
    url.strip_prefix("file://").map(PathBuf::from)
}

fn read_bounded_file(path: &Path, max_bytes: usize) -> Result<Vec<u8>> {
    let file = std::fs::File::open(path)
        .with_context(|| format!("failed to open JWKS file {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("failed to stat JWKS file {}", path.display()))?;
    ensure!(
        meta.is_file(),
        "JWKS path {} is not a regular file",
        path.display()
    );
    ensure!(
        meta.len() <= max_bytes as u64,
        "JWKS file {} exceeds {max_bytes} bytes",
        path.display()
    );
    let mut raw = Vec::with_capacity((meta.len() as usize).min(max_bytes));
    file.take((max_bytes + 1) as u64)
        .read_to_end(&mut raw)
        .with_context(|| format!("failed to read JWKS file {}", path.display()))?;
    ensure!(
        raw.len() <= max_bytes,
        "JWKS file {} exceeds {max_bytes} bytes",
        path.display()
    );
    Ok(raw)
}

fn parse_jwks_bytes(bytes: &[u8]) -> Result<JwkSet> {
    ensure!(bytes.len() <= MAX_JWKS_BYTES, "JWKS document exceeds 1 MiB");
    let set: JwkSet = serde_json::from_slice(bytes).context("invalid JWKS JSON document")?;
    ensure!(!set.keys.is_empty(), "JWKS contains zero keys");
    ensure!(
        set.keys.len() <= MAX_JWKS_KEYS,
        "JWKS exceeds {MAX_JWKS_KEYS} keys"
    );
    Ok(set)
}

async fn fetch_jwks_async(
    url: &str,
    connect_timeout: Duration,
    fetch_timeout: Duration,
) -> Result<JwkSet> {
    ensure!(valid_jwks_url(url), "invalid OIDC jwks_url {url:?}");
    if let Some(path) = jwks_file_path(url) {
        let raw = read_bounded_file(&path, MAX_JWKS_BYTES)?;
        return parse_jwks_bytes(&raw);
    }
    #[allow(deprecated)]
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let req = axum::http::Request::builder()
        .method(axum::http::Method::GET)
        .uri(url)
        .header("accept", "application/json")
        .body(Buffer::new())
        .context("failed to build JWKS HTTP request")?;
    let now = tokio::time::Instant::now();
    let total_deadline = now + fetch_timeout;
    let connect_deadline = now + connect_timeout.min(fetch_timeout);
    let resp = tokio::time::timeout_at(connect_deadline, ReqwestTransport::default().fetch(req))
        .await
        .context("JWKS HTTP fetch timed out")?
        .map_err(|e| anyhow!("JWKS HTTP fetch failed: {e}"))?;
    ensure!(
        resp.status().is_success(),
        "JWKS HTTP fetch returned status {}",
        resp.status()
    );
    if let Some(cl) = resp
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        ensure!(
            cl <= MAX_JWKS_BYTES as u64,
            "JWKS HTTP Content-Length {cl} exceeds 1 MiB"
        );
    }
    let mut body = resp.into_body();
    let mut out = Vec::new();
    loop {
        let chunk = tokio::time::timeout_at(total_deadline, body.read())
            .await
            .context("JWKS HTTP body read timed out")?
            .map_err(|e| anyhow!("JWKS HTTP body read failed: {e}"))?;
        if chunk.is_empty() {
            break;
        }
        ensure!(
            out.len().saturating_add(chunk.len()) <= MAX_JWKS_BYTES,
            "JWKS HTTP response body exceeds 1 MiB"
        );
        out.extend_from_slice(&chunk.to_bytes());
    }
    parse_jwks_bytes(&out)
}

fn fetch_jwks_blocking(
    url: &str,
    connect_timeout: Duration,
    fetch_timeout: Duration,
) -> Result<JwkSet> {
    ensure!(valid_jwks_url(url), "invalid OIDC jwks_url {url:?}");
    if let Some(path) = jwks_file_path(url) {
        let raw = read_bounded_file(&path, MAX_JWKS_BYTES)?;
        return parse_jwks_bytes(&raw);
    }
    let owned_url = url.to_owned();
    // Run on a dedicated OS thread with an isolated single-threaded Tokio runtime so
    // synchronous callers (including those inside an existing Tokio worker) never panic.
    let handle = std::thread::Builder::new()
        .name("zm-jwks-fetch".into())
        .spawn(move || -> Result<JwkSet> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("failed to build JWKS fetch runtime")?;
            rt.block_on(fetch_jwks_async(&owned_url, connect_timeout, fetch_timeout))
        })
        .context("failed to spawn JWKS fetch thread")?;
    handle
        .join()
        .map_err(|_| anyhow!("JWKS fetch thread panicked"))?
}

/// Ephemeral Ed25519 keypair + JWK helper for cross-crate OIDC/JWKS integration tests.
#[doc(hidden)]
pub struct TestEd25519Key {
    kid: String,
    enc: jsonwebtoken::EncodingKey,
    jwk: Value,
}

impl TestEd25519Key {
    pub fn generate(kid: &str) -> Self {
        use ring::rand::SystemRandom;
        use ring::signature::{Ed25519KeyPair, KeyPair};
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let x = URL_SAFE_NO_PAD.encode(kp.public_key().as_ref());
        let enc = jsonwebtoken::EncodingKey::from_ed_der(pkcs8.as_ref());
        let jwk = serde_json::json!({
            "kty": "OKP",
            "crv": "Ed25519",
            "kid": kid,
            "use": "sig",
            "alg": "EdDSA",
            "x": x,
        });
        Self {
            kid: kid.to_owned(),
            enc,
            jwk,
        }
    }

    pub fn jwk(&self) -> &Value {
        &self.jwk
    }

    pub fn sign(&self, claims: &Value) -> String {
        let mut hdr = jsonwebtoken::Header::new(Algorithm::EdDSA);
        hdr.kid = Some(self.kid.clone());
        jsonwebtoken::encode(&hdr, claims, &self.enc).unwrap()
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use jsonwebtoken::{EncodingKey, Header};
    use ring::rand::SystemRandom;
    use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, Ed25519KeyPair, KeyPair};
    use serde_json::json;

    // Synthetic test-only 2048-bit RSA PKCS#1 DER private key + public JWK components (never used in production).
    const TEST_RSA_PKCS1_B64: &str = "MIIEowIBAAKCAQEAouLPBDEDQTV/Z50alBr/kyhWrH+OHCjC0YWWHdix9i3C0oJMMWjuuzV8YlWVBGUuaIFaauJiL0bx+Vi1H7dtNK1xn01ILPlHL1dr/G6+YE8PkZ9PfN+EKmBRABVPuWEAYwKIUZ+kEGbOvD2LaU0K5wtGksR2I9NcsJtpi0WTDLUR9r65hitAeCF49DHwwc9lanHTkYU6dfE3Z6yLYjsfgYFz5T7eDfmv38iKy09T5Ryri6s6HpsIHTQnH0/1s6ZZFKGAWcoApl1CE5S6+e8LVlScYwXcIdvGwEF641m2X/5et8XTeAuRsdbsUFf9Kg74x4q1gZYn2WOU9MIvE/Z/4QIDAQABAoIBAAGr/kqhY30p2r2U2Tmn7/OcuGGw4CPd2edjTZ/Pd5QlSBiiXxHVbTiIBgIkYBEu0K516sL/a9k8YINvVlHrBLiZByTcGt+LTMsURKF5/tjnjCtcd+kPikBnw1e9iuybgvDWjSZOqH/FQ7NJlm1lmF+4DT4NvNYFTLBAssahLNnhMF5FxiY4ZrY0C4uuWyQm5nriFyOWScWqJeou/lifZr/CtN5XkHvNPtmtJhBNOBn2eaBkij48wEg8N0cvDIpfTK+rTc1Ya2YsMDMYMYGz/10GHpyJqXbZldIP5sj7P5GbD/dfXSU+4BusPfe5SsuGzycXMmsRE7P/X4moh31yGiECgYEA2N+edLIcZwBjRmH7rTLhNiXYRVY24mWhqsflUsnxYNp7LgQnrJKDuv/ZeIiO3U32Tu4c8M5UIU8oItDB1pVRybeIF3vpLn/jzCJugJBXwMXdx98btpTzUBqESKlSxrI5kR4VJNrmjnSQ/Hhq21e0Oqxz9EEu3W2p8kdI6QhwgVUCgYEAwEXBeNenfGCe1Q3PMhy9/eAqKmPdbieu2mOOL9xhU2VD8L0m3Ptv33cmOgy6umPu9ELqZbAOoe0Qg+apHtTQOX4WDw7C2kwueQF9yQph288TQh/Yo7TZfiOwMB1YK3wNyFxKvp6orwzvDIbD1SQzqlqjgDMmC9nvmaigq4qJdF0CgYA0rp2fW2Tq4H09K7AncqSisq7GqRrMBEQxaD2cztGD5Y7mrru0gCLf2ibJ0OJjf/zFT7JYDMcDEGd/jZaIud0UUzEMA12xnf+IJxUQxf+LJIWrd9cTkztHyik4PWmOOt0hE12vhj1bfZV6vwW2Iqf1WM8SFoN75pfR8t8TPKmXwQKBgQChfbVbjx5QnEKrxhaCC5wUUSR5SDminNgC+91gG6TvS729xNGQh+tV8Rh9Z1Wq2ebI6C9By5busFPPxXvEtpBRybIzYX2NprDd17/TjNHWsl2Fi4QFNA/9H3KLZwo4M9DLuaDZ7B7YMG/TwJlZOzfd3JU5RzysdZcGI5kXm5uJzQKBgBL38IAbwHVbh0jwQ/wojCf6QhO9WNWs7i6dJpxFG1zLx1cd2zMvdeSEsdXR1FKmxJsBcLln2FQK/fXBSpQNauTFkH1eNq1Gwxz11KqOvMcgc3UkcLgCXUXmi9nEsp8y9kd3+dbgf2r//atSeYT6rijFeBQRhyDGLMyOyyIkFvtm";
    const TEST_RSA_N_B64U: &str = "ouLPBDEDQTV_Z50alBr_kyhWrH-OHCjC0YWWHdix9i3C0oJMMWjuuzV8YlWVBGUuaIFaauJiL0bx-Vi1H7dtNK1xn01ILPlHL1dr_G6-YE8PkZ9PfN-EKmBRABVPuWEAYwKIUZ-kEGbOvD2LaU0K5wtGksR2I9NcsJtpi0WTDLUR9r65hitAeCF49DHwwc9lanHTkYU6dfE3Z6yLYjsfgYFz5T7eDfmv38iKy09T5Ryri6s6HpsIHTQnH0_1s6ZZFKGAWcoApl1CE5S6-e8LVlScYwXcIdvGwEF641m2X_5et8XTeAuRsdbsUFf9Kg74x4q1gZYn2WOU9MIvE_Z_4Q";
    const TEST_RSA_E_B64U: &str = "AQAB";

    pub fn rsa_test_key(kid: &str) -> (EncodingKey, Value) {
        let der = STANDARD.decode(TEST_RSA_PKCS1_B64).unwrap();
        let enc = EncodingKey::from_rsa_der(&der);
        let jwk = json!({
            "kty": "RSA",
            "kid": kid,
            "use": "sig",
            "alg": "RS256",
            "n": TEST_RSA_N_B64U,
            "e": TEST_RSA_E_B64U,
        });
        (enc, jwk)
    }

    pub fn ed25519_test_key(kid: &str) -> (EncodingKey, Value) {
        let rng = SystemRandom::new();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let kp = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let x = URL_SAFE_NO_PAD.encode(kp.public_key().as_ref());
        let enc = EncodingKey::from_ed_der(pkcs8.as_ref());
        let jwk = json!({
            "kty": "OKP",
            "crv": "Ed25519",
            "kid": kid,
            "use": "sig",
            "alg": "EdDSA",
            "x": x,
        });
        (enc, jwk)
    }

    pub fn es256_test_key(kid: &str) -> (EncodingKey, Value) {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
            .unwrap();
        let pub_bytes = kp.public_key().as_ref();
        assert_eq!(pub_bytes.len(), 65);
        assert_eq!(pub_bytes[0], 0x04);
        let x = URL_SAFE_NO_PAD.encode(&pub_bytes[1..33]);
        let y = URL_SAFE_NO_PAD.encode(&pub_bytes[33..65]);
        let enc = EncodingKey::from_ec_der(pkcs8.as_ref());
        let jwk = json!({
            "kty": "EC",
            "crv": "P-256",
            "kid": kid,
            "use": "sig",
            "alg": "ES256",
            "x": x,
            "y": y,
        });
        (enc, jwk)
    }

    pub fn sign_jwt(alg: Algorithm, kid: &str, enc: &EncodingKey, claims: &Value) -> String {
        let mut hdr = Header::new(alg);
        hdr.kid = Some(kid.to_owned());
        jsonwebtoken::encode(&hdr, claims, enc).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use crate::storage::now_ms;
    use crate::tenant::AuthMode;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn future_exp() -> u64 {
        (now_ms() / 1000) as u64 + 600
    }

    fn base_auth(jwks_url: String) -> Auth {
        Auth {
            mode: AuthMode::Oidc,
            issuer: "https://idp.example.com".into(),
            audience: "zerometrics".into(),
            jwks_url,
            jwks_refresh_secs: 300,
            ..Default::default()
        }
    }

    #[test]
    fn verifies_rs256_es256_and_eddsa_jwks_and_rejects_bad_tokens() {
        let (rsa_enc, rsa_jwk) = rsa_test_key("rsa-1");
        let (ec_enc, ec_jwk) = es256_test_key("ec-1");
        let (ed_enc, ed_jwk) = ed25519_test_key("ed-1");

        let dir = tempfile::tempdir().unwrap();
        let jwks_path = dir.path().join("jwks.json");
        std::fs::write(
            &jwks_path,
            serde_json::to_vec(&json!({"keys": [rsa_jwk, ec_jwk, ed_jwk]})).unwrap(),
        )
        .unwrap();

        let auth = base_auth(format!("file://{}", jwks_path.display()));
        let cache = JwksCache::from_auth(&auth).unwrap();

        let claims = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "alice@example.com",
            "tenant": "42",
            "roles": ["team-a-reader"],
            "scope": "read",
            "exp": future_exp(),
        });

        for (alg, kid, enc) in [
            (Algorithm::RS256, "rsa-1", &rsa_enc),
            (Algorithm::ES256, "ec-1", &ec_enc),
            (Algorithm::EdDSA, "ed-1", &ed_enc),
        ] {
            let tok = sign_jwt(alg, kid, enc, &claims);
            let verified = cache.verify(&tok).unwrap();
            assert_eq!(verified.subject, "alice@example.com");
            assert_eq!(verified.tenants, Some(vec!["42".parse().unwrap()]));
            assert_eq!(verified.roles, vec!["team-a-reader"]);
        }

        // Expired token rejected.
        let expired = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "alice",
            "tenant": "42",
            "exp": 1_000_000u64,
        });
        let tok_exp = sign_jwt(Algorithm::EdDSA, "ed-1", &ed_enc, &expired);
        assert!(cache.verify(&tok_exp).is_err());

        // Future nbf rejected.
        let future_nbf = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "alice",
            "tenant": "42",
            "nbf": future_exp() + 300,
            "exp": future_exp() + 600,
        });
        let tok_nbf = sign_jwt(Algorithm::EdDSA, "ed-1", &ed_enc, &future_nbf);
        assert!(cache.verify(&tok_nbf).is_err());

        // Wrong issuer rejected.
        let wrong_iss = json!({
            "iss": "https://evil.example.com",
            "aud": "zerometrics",
            "sub": "alice",
            "tenant": "42",
            "exp": future_exp(),
        });
        let tok_iss = sign_jwt(Algorithm::RS256, "rsa-1", &rsa_enc, &wrong_iss);
        assert!(cache.verify(&tok_iss).is_err());

        // Wrong audience rejected.
        let wrong_aud = json!({
            "iss": "https://idp.example.com",
            "aud": "other-service",
            "sub": "alice",
            "tenant": "42",
            "exp": future_exp(),
        });
        let tok_aud = sign_jwt(Algorithm::RS256, "rsa-1", &rsa_enc, &wrong_aud);
        assert!(cache.verify(&tok_aud).is_err());

        // Explicit `alg: "none"` rejected (even with non-empty bogus signature).
        let none_hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"none","typ":"JWT","kid":"rsa-1"}"#);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
        let tok_none_empty = format!("{none_hdr}.{payload}.");
        let tok_none_sig = format!("{none_hdr}.{payload}.AAAA");
        assert!(cache.verify(&tok_none_empty).is_err());
        assert!(cache.verify(&tok_none_sig).is_err());

        // Symmetric HS256 confusion attack rejected even if signed with an oct key.
        let hs_tok = sign_jwt(
            Algorithm::HS256,
            "rsa-1",
            &jsonwebtoken::EncodingKey::from_secret(b"supersecretkeysupersecretkey1234"),
            &claims,
        );
        assert!(cache.verify(&hs_tok).is_err());

        // Symmetric JWK (`kty: "oct"`) explicitly rejected even if present in JWKS.
        let oct_jwks: JwkSet = serde_json::from_value(json!({
            "keys": [{
                "kty": "oct",
                "kid": "sym-1",
                "k": URL_SAFE_NO_PAD.encode(b"0123456789abcdef0123456789abcdef"),
                "alg": "HS256"
            }]
        }))
        .unwrap();
        let oct_cache = JwksCache::from_jwk_set(&auth, oct_jwks).unwrap();
        let sym_tok = sign_jwt(
            Algorithm::HS256,
            "sym-1",
            &jsonwebtoken::EncodingKey::from_secret(b"0123456789abcdef0123456789abcdef"),
            &claims,
        );
        assert!(oct_cache.verify(&sym_tok).is_err());

        // JWK algorithm mismatch (token signed RS384 against JWK pinned to alg=RS256) rejected.
        let tok_rs384 = sign_jwt(Algorithm::RS384, "rsa-1", &rsa_enc, &claims);
        assert!(cache.verify(&tok_rs384).is_err());

        // Encryption-only JWK (`use: "enc"`) rejected for signature verification.
        let mut enc_only = ed_jwk.clone();
        enc_only["use"] = json!("enc");
        let enc_jwks: JwkSet = serde_json::from_value(json!({"keys": [enc_only]})).unwrap();
        let enc_cache = JwksCache::from_jwk_set(&auth, enc_jwks).unwrap();
        let tok_ed = sign_jwt(Algorithm::EdDSA, "ed-1", &ed_enc, &claims);
        assert!(enc_cache.verify(&tok_ed).is_err());
    }

    #[test]
    fn key_rotation_refreshes_on_new_kid_and_throttles_unknown_kid_storms() {
        let (ed1_enc, ed1_jwk) = ed25519_test_key("key-v1");
        let (ed2_enc, ed2_jwk) = ed25519_test_key("key-v2");

        let body = Arc::new(RwLock::new(
            serde_json::to_string(&json!({"keys": [ed1_jwk]})).unwrap(),
        ));
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let body_srv = body.clone();
        let hits_srv = hits.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                hits_srv.fetch_add(1, Ordering::SeqCst);
                let payload = body_srv.read().clone();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let auth = base_auth(format!("http://{addr}/jwks.json"));
        let cache = JwksCache::from_auth(&auth)
            .unwrap()
            .with_cooldown(Duration::from_millis(200));

        let claims = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "bob",
            "tenant": "7",
            "roles": ["ops"],
            "exp": future_exp(),
        });

        // Initial verification triggers 1 HTTP fetch for key-v1.
        let tok1 = sign_jwt(Algorithm::EdDSA, "key-v1", &ed1_enc, &claims);
        assert!(cache.verify(&tok1).is_ok());
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Cached hit causes ZERO additional fetches.
        assert!(cache.verify(&tok1).is_ok());
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Unknown kid storm inside cooldown MUST NOT hammer the JWKS server.
        let tok_unknown = sign_jwt(Algorithm::EdDSA, "bogus-kid", &ed2_enc, &claims);
        for _ in 0..5 {
            assert!(cache.verify(&tok_unknown).is_err());
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "unknown-kid storm bypassed cooldown"
        );

        // Rotate JWKS to include key-v2, wait past cooldown, and verify seamless key rotation!
        *body.write() = serde_json::to_string(&json!({"keys": [ed1_jwk, ed2_jwk]})).unwrap();
        std::thread::sleep(Duration::from_millis(220));

        let tok2 = sign_jwt(Algorithm::EdDSA, "key-v2", &ed2_enc, &claims);
        let verified = cache.verify(&tok2).unwrap();
        assert_eq!(verified.subject, "bob");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn rejects_oversized_jwks_http_body_and_stalled_jwks_server() {
        let (ed_enc, _ed_jwk) = ed25519_test_key("k1");
        let claims = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "alice",
            "tenant": "1",
            "exp": future_exp(),
        });
        let tok = sign_jwt(Algorithm::EdDSA, "k1", &ed_enc, &claims);

        // 1. Streaming chunked JWKS body exceeding 1 MiB (without Content-Length) must be aborted!
        let big_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let big_addr = big_listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = big_listener.accept() {
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                );
                let chunk = vec![b' '; 64 * 1024];
                let hdr = format!("{:x}\r\n", chunk.len());
                // Stream 2 MiB (> 1 MiB limit); client must drop early!
                for _ in 0..32 {
                    if stream.write_all(hdr.as_bytes()).is_err()
                        || stream.write_all(&chunk).is_err()
                        || stream.write_all(b"\r\n").is_err()
                    {
                        break;
                    }
                }
                let _ = stream.write_all(b"0\r\n\r\n");
            }
        });
        let auth_big = base_auth(format!("http://{big_addr}/jwks.json"));
        let cache_big = JwksCache::from_auth(&auth_big).unwrap();
        let err = cache_big.verify(&tok).unwrap_err().to_string();
        assert!(
            err.contains("1 MiB"),
            "expected 1 MiB size error, got: {err}"
        );

        // 2. Stalled/tarpit JWKS server must fail within bounded timeout without hanging!
        let slow_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((_stream, _)) = slow_listener.accept() {
                // Hold connection open without sending any response bytes.
                std::thread::sleep(Duration::from_secs(5));
            }
        });
        let auth_slow = base_auth(format!("http://{slow_addr}/jwks.json"));
        let cache_slow = JwksCache::from_auth(&auth_slow)
            .unwrap()
            .with_timeouts(Duration::from_millis(200), Duration::from_millis(300));
        let started = Instant::now();
        let err_slow = cache_slow.verify(&tok).unwrap_err().to_string();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "stalled JWKS fetch took too long: {:?}",
            started.elapsed()
        );
        assert!(
            err_slow.contains("timed out"),
            "expected timeout error, got: {err_slow}"
        );
    }

    #[test]
    fn rejects_oversized_jwt_control_chars_invalid_claims_and_concurrent_kid_flood() {
        let (ed_enc, ed_jwk) = ed25519_test_key("ed-ok");
        let mut enc_ops_jwk = ed_jwk.clone();
        enc_ops_jwk["kid"] = json!("ed-enc-ops");
        enc_ops_jwk["key_ops"] = json!(["encrypt"]);

        let jwks_payload = serde_json::to_string(&json!({"keys": [ed_jwk, enc_ops_jwk]})).unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits_srv = hits.clone();
        std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                hits_srv.fetch_add(1, Ordering::SeqCst);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    jwks_payload.len(),
                    jwks_payload
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let auth = base_auth(format!("http://{addr}/jwks.json"));
        let cache = Arc::new(
            JwksCache::from_auth(&auth)
                .unwrap()
                .with_cooldown(Duration::from_secs(30)),
        );
        cache.refresh_blocking().unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Oversized JWT (> 16 KiB) rejected before decode.
        let huge = format!(
            "{}.{}.{}",
            "A".repeat(8192),
            "B".repeat(9000),
            "C".repeat(64)
        );
        assert!(cache.verify(&huge).is_err());

        // Control chars / CRLF in JWT rejected.
        let valid_claims = json!({
            "iss": "https://idp.example.com",
            "aud": "zerometrics",
            "sub": "alice",
            "tenant": "1",
            "exp": future_exp(),
        });
        let good_tok = sign_jwt(Algorithm::EdDSA, "ed-ok", &ed_enc, &valid_claims);
        assert!(cache.verify(&format!("{good_tok}\r\n")).is_err());
        assert!(cache.verify(&format!("{good_tok} extra")).is_err());

        // Empty kid and control-char kid rejected without triggering refresh.
        let empty_kid_tok = sign_jwt(Algorithm::EdDSA, "", &ed_enc, &valid_claims);
        assert!(cache.verify(&empty_kid_tok).is_err());
        let ctrl_kid_tok = sign_jwt(Algorithm::EdDSA, "bad\nkid", &ed_enc, &valid_claims);
        assert!(cache.verify(&ctrl_kid_tok).is_err());

        // key_ops=["encrypt"] JWK rejected for signature verification.
        let enc_ops_tok = sign_jwt(Algorithm::EdDSA, "ed-enc-ops", &ed_enc, &valid_claims);
        assert!(cache.verify(&enc_ops_tok).is_err());

        // Missing/empty/whitespace sub, missing exp/iss/aud, invalid nbf types rejected.
        for bad_claims in [
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "   ", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "alice", "tenant": "1"}),
            json!({"aud": "zerometrics", "sub": "alice", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "sub": "alice", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": [], "sub": "alice", "tenant": "1", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "alice", "tenant": "1", "nbf": "not-a-num", "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "alice", "tenant": "1", "nbf": -10, "exp": future_exp()}),
            json!({"iss": "https://idp.example.com", "aud": "zerometrics", "sub": "alice", "tenant": "1", "nbf": null, "exp": future_exp()}),
        ] {
            let tok = sign_jwt(Algorithm::EdDSA, "ed-ok", &ed_enc, &bad_claims);
            assert!(
                cache.verify(&tok).is_err(),
                "expected rejection for claims: {bad_claims}"
            );
        }

        // Concurrent unknown-kid flood across 16 threads x 20 requests -> zero panics,
        // zero deadlocks, and cooldown keeps HTTP hits strictly at 1!
        std::thread::scope(|s| {
            for t in 0..16 {
                let cache = cache.clone();
                let tok = sign_jwt(
                    Algorithm::EdDSA,
                    &format!("unknown-kid-{t}"),
                    &ed_enc,
                    &valid_claims,
                );
                s.spawn(move || {
                    for _ in 0..20 {
                        assert!(cache.verify(&tok).is_err());
                    }
                });
            }
        });
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "concurrent unknown-kid flood bypassed cooldown"
        );
    }
}

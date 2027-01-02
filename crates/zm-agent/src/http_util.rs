//! Shared HTTP client, TLS/mTLS, auth secret rotation, bounded decompression,
//! and input validation helpers used across SD, pull scraping, push ingest, and reload.

use crate::config::{BasicAuthConfig, TlsConfig, ensure_no_control_chars};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine as _;
use hashbrown::HashMap;
use parking_lot::Mutex;
use reqwest::header::HeaderValue;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Once;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_SECRET_FILE_BYTES: u64 = 64 * 1024;
const SECRET_CACHE_TTL: Duration = Duration::from_secs(5);

static RING_PROVIDER_INIT: Once = Once::new();

/// Install rustls ring crypto provider once per process.
pub fn ensure_ring_provider() {
    RING_PROVIDER_INIT.call_once(|| {
        #[allow(deprecated)]
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    });
}

/// Current wall-clock time in Unix milliseconds.
#[inline]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

/// Constant-time byte slice equality check for bearer tokens.
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Strictly validate a `tracing_subscriber::EnvFilter` log filter string.
pub fn validate_log_filter(filter: &str) -> Result<()> {
    let trimmed = filter.trim();
    ensure!(
        !trimmed.is_empty() && trimmed.len() <= 1024 && !trimmed.chars().any(char::is_control),
        "invalid log_level filter"
    );
    let is_level = |s: &str| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "trace" | "debug" | "info" | "warn" | "error" | "off"
        )
    };
    let is_target = |s: &str| {
        !s.is_empty()
            && s.bytes().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':' | b'.' | b'[' | b']')
            })
    };
    for part in trimmed.split(',') {
        let p = part.trim();
        ensure!(!p.is_empty(), "empty directive in log_level filter");
        if let Some((target, level)) = p.split_once('=') {
            ensure!(
                is_target(target.trim()) && is_level(level.trim()),
                "invalid log_level directive {p:?}"
            );
        } else {
            ensure!(is_level(p), "invalid log_level directive {p:?}");
        }
    }
    Ok(())
}

/// Build a rustls-backed `reqwest::Client` applying optional `TlsConfig` and extra CA PEM bytes.
pub fn build_http_client(
    timeout: Duration,
    tls: Option<&TlsConfig>,
    extra_ca_pem: Option<&[u8]>,
    extra_identity_pem: Option<&[u8]>,
) -> Result<reqwest::Client> {
    ensure_ring_provider();
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .tls_backend_rustls()
        .pool_max_idle_per_host(16)
        .user_agent(concat!("zeroagent/", env!("CARGO_PKG_VERSION")));

    if let Some(ca_pem) = extra_ca_pem {
        let certs = reqwest::Certificate::from_pem_bundle(ca_pem)
            .context("failed to parse CA certificates")?;
        builder = builder.tls_certs_merge(certs);
    }
    if let Some(id_pem) = extra_identity_pem {
        let id =
            reqwest::Identity::from_pem(id_pem).context("failed to parse client TLS identity")?;
        builder = builder.identity(id);
    }
    if let Some(tls) = tls {
        builder = apply_tls_config(builder, tls)?;
    }

    builder.build().context("failed to build HTTP client")
}

/// Apply [`TlsConfig`] settings onto a [`reqwest::ClientBuilder`].
pub fn apply_tls_config(
    mut builder: reqwest::ClientBuilder,
    tls: &TlsConfig,
) -> Result<reqwest::ClientBuilder> {
    if let Some(ref ca_path) = tls.ca_file {
        let pem = std::fs::read(ca_path).context("failed to read tls_config.ca_file")?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .context("failed to parse CA certificates from tls_config.ca_file")?;
        builder = builder.tls_certs_merge(certs);
    }
    if let (Some(cert_path), Some(key_path)) = (&tls.cert_file, &tls.key_file) {
        let mut combined =
            std::fs::read(cert_path).context("failed to read tls_config.cert_file")?;
        if !combined.ends_with(b"\n") {
            combined.push(b'\n');
        }
        let key_bytes = std::fs::read(key_path).context("failed to read tls_config.key_file")?;
        combined.extend_from_slice(&key_bytes);
        let id = reqwest::Identity::from_pem(&combined)
            .context("failed to parse client identity from tls_config cert_file + key_file")?;
        builder = builder.identity(id);
    }
    if tls.insecure_skip_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    if let Some(ref mv) = tls.min_version {
        let ver = match mv.trim().to_ascii_uppercase().as_str() {
            "TLS12" | "TLS1.2" => reqwest::tls::Version::TLS_1_2,
            "TLS13" | "TLS1.3" => reqwest::tls::Version::TLS_1_3,
            other => bail!("unsupported tls_config.min_version {other:?}"),
        };
        builder = builder.min_tls_version(ver);
    }
    Ok(builder)
}

struct CachedSecret {
    value: String,
    loaded_at: Instant,
}

/// Reusable cached credential resolver for Basic / Bearer / BearerFile auth.
pub struct HttpAuth {
    bearer_token: Option<String>,
    bearer_token_file: Option<PathBuf>,
    basic_auth: Option<BasicAuthConfig>,
    cache: Mutex<HashMap<PathBuf, CachedSecret>>,
}

impl HttpAuth {
    pub fn new(
        basic_auth: Option<BasicAuthConfig>,
        bearer_token: Option<String>,
        bearer_token_file: Option<PathBuf>,
    ) -> Self {
        Self {
            bearer_token,
            bearer_token_file,
            basic_auth,
            cache: Mutex::new(HashMap::new()),
        }
    }

    pub fn read_secret_cached(&self, path: &Path) -> Result<String> {
        {
            let cache = self.cache.lock();
            if let Some(entry) = cache.get(path)
                && entry.loaded_at.elapsed() < SECRET_CACHE_TTL
            {
                return Ok(entry.value.clone());
            }
        }
        let trimmed = read_secret_file(path)?;
        self.cache.lock().insert(
            path.to_path_buf(),
            CachedSecret {
                value: trimmed.clone(),
                loaded_at: Instant::now(),
            },
        );
        Ok(trimmed)
    }

    pub fn authorization_header(&self) -> Result<Option<HeaderValue>> {
        if let Some(ref path) = self.bearer_token_file {
            let tok = self.read_secret_cached(path)?;
            let val = HeaderValue::from_str(&format!("Bearer {tok}"))
                .map_err(|_| anyhow::anyhow!("invalid bearer token header value"))?;
            return Ok(Some(val));
        }
        if let Some(ref tok) = self.bearer_token {
            let val = HeaderValue::from_str(&format!("Bearer {tok}"))
                .map_err(|_| anyhow::anyhow!("invalid bearer token header value"))?;
            return Ok(Some(val));
        }
        if let Some(ref ba) = self.basic_auth {
            let user = if let Some(ref uf) = ba.username_file {
                self.read_secret_cached(uf)?
            } else {
                ba.username.clone()
            };
            let pass = if let Some(ref pf) = ba.password_file {
                self.read_secret_cached(pf)?
            } else {
                ba.password.clone().unwrap_or_default()
            };
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            let val = HeaderValue::from_str(&format!("Basic {encoded}"))
                .map_err(|_| anyhow::anyhow!("invalid basic auth header value"))?;
            return Ok(Some(val));
        }
        Ok(None)
    }
}

/// Bounded read of a single-line secret file (tokens, passwords), rejecting control chars.
pub fn read_secret_file(path: &Path) -> Result<String> {
    let file = std::fs::File::open(path)
        .map_err(|_| anyhow::anyhow!("failed to open auth secret file"))?;
    let meta = file
        .metadata()
        .map_err(|_| anyhow::anyhow!("failed to stat auth secret file"))?;
    ensure!(
        meta.len() <= MAX_SECRET_FILE_BYTES,
        "auth secret file exceeds {} bytes",
        MAX_SECRET_FILE_BYTES
    );
    let mut raw = String::new();
    file.take(MAX_SECRET_FILE_BYTES + 1)
        .read_to_string(&mut raw)
        .map_err(|_| anyhow::anyhow!("failed to read auth secret file"))?;
    ensure!(
        raw.len() as u64 <= MAX_SECRET_FILE_BYTES,
        "auth secret file exceeds {} bytes",
        MAX_SECRET_FILE_BYTES
    );
    let trimmed = raw.trim().to_owned();
    ensure_no_control_chars(&trimmed, "auth secret")?;
    Ok(trimmed)
}

/// Stream a `reqwest::Response` body enforcing a strict `max_bytes` cap before full buffering.
pub async fn read_bounded_response(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    if let Some(cl) = resp.content_length()
        && cl > max_bytes as u64
    {
        bail!("HTTP response Content-Length {cl} exceeds limit {max_bytes}");
    }
    let initial = resp
        .content_length()
        .map_or(0, |n| (n as usize).min(max_bytes).min(1024 * 1024));
    let mut buf = Vec::with_capacity(initial);
    while let Some(chunk) = resp
        .chunk()
        .await
        .context("failed reading HTTP response body")?
    {
        let next_len = buf.len().saturating_add(chunk.len());
        ensure!(
            next_len <= max_bytes,
            "HTTP response body exceeds limit of {max_bytes} bytes"
        );
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Bounded decompression into a caller-supplied reusable buffer (`gzip`, `zstd`, `snappy`,
/// and `identity`/uncompressed bodies), strictly enforcing `max_bytes`.
pub fn decompress_bounded_into(
    data: &[u8],
    encoding: Option<&str>,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    out.clear();
    let enc = encoding
        .map(|s| s.split(',').next().unwrap_or(s).trim())
        .filter(|s| !s.is_empty());

    match enc {
        None => {
            ensure!(
                data.len() <= max_bytes,
                "payload size {} exceeds limit {max_bytes}",
                data.len()
            );
            out.extend_from_slice(data);
            Ok(())
        }
        Some(e) if e.eq_ignore_ascii_case("identity") || e.eq_ignore_ascii_case("none") => {
            ensure!(
                data.len() <= max_bytes,
                "payload size {} exceeds limit {max_bytes}",
                data.len()
            );
            out.extend_from_slice(data);
            Ok(())
        }
        Some(e) if e.eq_ignore_ascii_case("gzip") || e.eq_ignore_ascii_case("x-gzip") => {
            let mut decoder = flate2::read::MultiGzDecoder::new(data).take((max_bytes + 1) as u64);
            decoder
                .read_to_end(out)
                .context("gzip decompression failed")?;
            ensure!(
                out.len() <= max_bytes,
                "gzip decompressed payload exceeds limit of {max_bytes} bytes"
            );
            Ok(())
        }
        Some(e) if e.eq_ignore_ascii_case("zstd") => {
            let mut decoder = zstd::stream::read::Decoder::new(data)
                .context("zstd decoder init failed")?
                .take((max_bytes + 1) as u64);
            decoder
                .read_to_end(out)
                .context("zstd decompression failed")?;
            ensure!(
                out.len() <= max_bytes,
                "zstd decompressed payload exceeds limit of {max_bytes} bytes"
            );
            Ok(())
        }
        Some(e) if e.eq_ignore_ascii_case("snappy") => {
            let decoded_len =
                snap::raw::decompress_len(data).context("invalid snappy frame header")?;
            ensure!(
                decoded_len <= max_bytes,
                "snappy decompressed size {decoded_len} exceeds limit {max_bytes}"
            );
            out.resize(decoded_len, 0);
            let written = snap::raw::Decoder::new()
                .decompress(data, out)
                .context("snappy decompression failed")?;
            out.truncate(written);
            Ok(())
        }
        Some(other) => bail!("unsupported Content-Encoding {other:?}"),
    }
}

/// Bounded decompression supporting `gzip`, `zstd`, `snappy`, and `identity`/uncompressed bodies.
///
/// Strictly bounds output to `max_bytes` to prevent zip/zstd/snappy decompression bombs.
pub fn decompress_bounded(
    data: &[u8],
    encoding: Option<&str>,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    decompress_bounded_into(data, encoding, max_bytes, &mut out)?;
    Ok(out)
}

/// Returns `true` if `raw` is already a valid ASCII Prometheus label name (`[a-zA-Z_][a-zA-Z0-9_]*`).
#[inline]
pub fn is_valid_prom_label_name(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let Some(&first) = bytes.first() else {
        return true;
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Zero-allocation fast-path label sanitizer returning `Cow::Borrowed` when `raw` is already valid.
#[inline]
pub fn sanitize_label_name_cow(raw: &str) -> std::borrow::Cow<'_, str> {
    if is_valid_prom_label_name(raw) {
        std::borrow::Cow::Borrowed(raw)
    } else {
        std::borrow::Cow::Owned(sanitize_label_name(raw))
    }
}

/// Sanitize a label/annotation key into a Prometheus-compatible identifier (`[^a-zA-Z0-9_]` -> `_`).
pub fn sanitize_label_name(raw: &str) -> String {
    if is_valid_prom_label_name(raw) {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len() + 1);
    for (idx, ch) in raw.chars().enumerate() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            if idx == 0 && ch.is_ascii_digit() {
                out.push('_');
            }
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    out
}

/// Sanitize a `reqwest::Error` without leaking sensitive URLs or tokens.
pub fn sanitize_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "request timed out".to_owned()
    } else if err.is_connect() {
        "connection failed".to_owned()
    } else if err.is_decode() {
        "response decode error".to_owned()
    } else if err.is_request() {
        "request transmission error".to_owned()
    } else {
        "http client error".to_owned()
    }
}

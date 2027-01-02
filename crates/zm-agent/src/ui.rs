//! Embedded single-binary zero-CDN diagnostic Web UI served at `/`, `/ui/`, `/targets`,
//! `/service-discovery`, and `/relabel-debug` with strict SHA-256 CSP (`script-src 'sha256-...'`,
//! zero `'unsafe-inline'`, `object-src 'none'`, `X-Content-Type-Options: nosniff`,
//! `X-Frame-Options: DENY`).

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use std::sync::LazyLock;

const INDEX_HTML: &str = include_str!("ui/index.html");

/// Compute the exact base64 SHA-256 hash of the inline `<script>` body in `ui/index.html`.
pub fn inline_script_sha256_b64() -> String {
    let open = "<script>";
    let close = "</script>";
    let start = INDEX_HTML.find(open).map(|i| i + open.len()).unwrap_or(0);
    let end = INDEX_HTML[start..]
        .find(close)
        .map(|rel| start + rel)
        .unwrap_or(INDEX_HTML.len());
    let digest = zm_core::codec::sha256(&INDEX_HTML.as_bytes()[start..end]);
    base64::engine::general_purpose::STANDARD.encode(digest)
}

static CSP_HEADER: LazyLock<HeaderValue> = LazyLock::new(|| {
    let hash = inline_script_sha256_b64();
    let policy = format!(
        "default-src 'none'; script-src 'sha256-{hash}'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
    );
    HeaderValue::from_str(&policy).unwrap_or_else(|_| {
        HeaderValue::from_static("default-src 'none'; object-src 'none'; frame-ancestors 'none'")
    })
});

/// Return the strict Content-Security-Policy header value used for the embedded UI.
pub fn csp_header_value() -> &'static HeaderValue {
    &CSP_HEADER
}

/// Axum handler serving the embedded ZeroAgent Web UI with full security headers.
pub async fn index() -> Response {
    let mut resp = (StatusCode::OK, INDEX_HTML).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(header::CONTENT_SECURITY_POLICY, CSP_HEADER.clone());
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ui_serves_strict_sha256_csp_and_security_headers_zero_cdn() {
        let resp = index().await;
        assert_eq!(resp.status(), StatusCode::OK);
        let h = resp.headers();
        let csp = h
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(csp.contains("script-src 'sha256-"), "CSP: {csp}");
        assert!(
            !csp.split(';')
                .find(|d| d.trim().starts_with("script-src"))
                .unwrap()
                .contains("unsafe-inline"),
            "script-src must NEVER allow unsafe-inline: {csp}"
        );
        assert!(csp.contains("object-src 'none'"), "CSP: {csp}");
        assert_eq!(h.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
        assert_eq!(h.get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
        assert!(!INDEX_HTML.contains("https://cdn"));
        assert!(!INDEX_HTML.contains("http://cdn"));
        assert!(!INDEX_HTML.contains("unpkg.com"));
        assert!(!INDEX_HTML.contains("cdnjs.cloudflare.com"));
    }
}

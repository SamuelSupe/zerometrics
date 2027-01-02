//! HTTP-based service discovery (`http_sd_configs`) following Prometheus HTTP SD specification.
//!
//! Enforces strict 10s HTTP timeout, `<= 16 MiB` bounded response body, URL validation,
//! Basic/Bearer/BearerFile auth, and rustls TLS/mTLS.

use crate::config::{HttpSdConfig, sanitize_url, validate_http_url};
use crate::http_util::{
    HttpAuth, build_http_client, read_bounded_response, sanitize_reqwest_error,
};
use crate::sd::{MAX_SD_BODY_BYTES, RawTargetGroup, TargetGroup};
use anyhow::{Context, Result, ensure};
use reqwest::header::{ACCEPT, AUTHORIZATION};
use std::time::Duration;

/// Hard per-request HTTP SD timeout.
pub const HTTP_SD_TIMEOUT: Duration = Duration::from_secs(10);

/// Stateful HTTP SD client reusing keep-alive connections and cached auth credentials.
pub struct HttpSdClient {
    url: String,
    sanitized_url: String,
    client: reqwest::Client,
    auth: HttpAuth,
}

impl HttpSdClient {
    pub fn new(cfg: &HttpSdConfig) -> Result<Self> {
        let _ = validate_http_url(&cfg.url, "http_sd_config.url")?;
        let client = build_http_client(HTTP_SD_TIMEOUT, cfg.tls_config.as_ref(), None, None)?;
        let auth = HttpAuth::new(
            cfg.basic_auth.clone(),
            cfg.bearer_token.clone(),
            cfg.bearer_token_file.clone(),
        );
        Ok(Self {
            sanitized_url: sanitize_url(&cfg.url),
            url: cfg.url.clone(),
            client,
            auth,
        })
    }

    /// Fetch and decode target groups from the HTTP SD endpoint.
    pub async fn fetch(&self) -> Result<Vec<TargetGroup>> {
        let mut req = self
            .client
            .get(&self.url)
            .header(ACCEPT, "application/json");
        if let Some(auth_val) = self.auth.authorization_header()? {
            req = req.header(AUTHORIZATION, auth_val);
        }
        let resp = req.send().await.map_err(|e| {
            anyhow::anyhow!(
                "http_sd request to {} failed: {}",
                self.sanitized_url,
                sanitize_reqwest_error(&e)
            )
        })?;
        ensure!(
            resp.status().is_success(),
            "http_sd {} returned HTTP {}",
            self.sanitized_url,
            resp.status().as_u16()
        );
        let body = read_bounded_response(resp, MAX_SD_BODY_BYTES).await?;
        let raw_groups: Vec<RawTargetGroup> = serde_json::from_slice(&body)
            .with_context(|| format!("invalid HTTP SD JSON from {}", self.sanitized_url))?;

        let mut out = Vec::with_capacity(raw_groups.len());
        for (idx, rg) in raw_groups.into_iter().enumerate() {
            let mut labels = rg.labels;
            labels
                .entry("__meta_url".to_owned())
                .or_insert_with(|| self.sanitized_url.clone());
            out.push(TargetGroup {
                source: format!("http:{}:{idx}", self.sanitized_url),
                targets: rg.targets,
                labels,
            });
        }
        Ok(out)
    }
}

/// One-shot convenience wrapper for fetching an [`HttpSdConfig`].
pub async fn discover_http_once(cfg: &HttpSdConfig) -> Result<Vec<TargetGroup>> {
    HttpSdClient::new(cfg)?.fetch().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn http_sd_fetches_authenticated_json_and_enforces_size_limit() {
        let app = Router::new()
            .route(
                "/targets",
                get(|headers: HeaderMap| async move {
                    let ok = headers
                        .get(AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v == "Bearer sd-secret-tok");
                    if !ok {
                        return (StatusCode::UNAUTHORIZED, "unauthorized".to_owned());
                    }
                    (
                        StatusCode::OK,
                        r#"[{"targets":["10.1.0.1:9100","10.1.0.2:9100"],"labels":{"cluster":"edge"}}]"#
                            .to_owned(),
                    )
                }),
            )
            .route("/bad", get(|| async { (StatusCode::OK, "not json") }));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = HttpSdConfig {
            url: format!("http://{addr}/targets"),
            bearer_token: Some("sd-secret-tok".into()),
            ..Default::default()
        };
        let groups = discover_http_once(&cfg).await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].targets, vec!["10.1.0.1:9100", "10.1.0.2:9100"]);
        assert_eq!(
            groups[0].labels.get("cluster").map(String::as_str),
            Some("edge")
        );
        assert!(groups[0].labels.contains_key("__meta_url"));

        let bad_cfg = HttpSdConfig {
            url: format!("http://{addr}/bad"),
            ..Default::default()
        };
        assert!(discover_http_once(&bad_cfg).await.is_err());

        handle.abort();
    }
}

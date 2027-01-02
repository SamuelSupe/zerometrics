//! Consul HTTP Catalog & Health service discovery (`consul_sd_configs`).
//!
//! Queries `/v1/catalog/services` and `/v1/health/service/<svc>` with token, datacenter,
//! namespace, tag, service, and `node_meta` filtering, bounded `<= 16 MiB` responses,
//! and standard Prometheus `__meta_consul_*` labels.

use crate::config::ConsulSdConfig;
use crate::http_util::{
    HttpAuth, build_http_client, read_bounded_response, sanitize_label_name, sanitize_reqwest_error,
};
use crate::sd::{MAX_SD_BODY_BYTES, TargetGroup};
use anyhow::{Context, Result, ensure};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderName, HeaderValue};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::time::Duration;

const CONSUL_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONSUL_SERVICES: usize = 4096;

/// Stateful Consul SD client reusing keep-alive connections.
pub struct ConsulSdClient {
    cfg: ConsulSdConfig,
    base_url: String,
    client: reqwest::Client,
    auth: HttpAuth,
}

#[derive(Debug, Deserialize)]
struct HealthEntry {
    #[serde(rename = "Node")]
    node: ConsulNode,
    #[serde(rename = "Service")]
    service: ConsulService,
    #[serde(rename = "Checks", default)]
    checks: Vec<ConsulCheck>,
}

#[derive(Debug, Deserialize)]
struct ConsulNode {
    #[serde(rename = "Node", default)]
    node: String,
    #[serde(rename = "Address", default)]
    address: String,
    #[serde(rename = "Datacenter", default)]
    datacenter: String,
    #[serde(rename = "TaggedAddresses", default)]
    tagged_addresses: Option<BTreeMap<String, String>>,
    #[serde(rename = "Meta", default)]
    meta: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Deserialize)]
struct ConsulService {
    #[serde(rename = "ID", default)]
    id: String,
    #[serde(rename = "Service", default)]
    service: String,
    #[serde(rename = "Tags", default)]
    tags: Option<Vec<String>>,
    #[serde(rename = "Address", default)]
    address: String,
    #[serde(rename = "Port", default)]
    port: u16,
    #[serde(rename = "Meta", default)]
    meta: Option<BTreeMap<String, String>>,
    #[serde(rename = "Namespace", default)]
    namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConsulCheck {
    #[serde(rename = "CheckID", default)]
    check_id: String,
    #[serde(rename = "Status", default)]
    status: String,
}

impl ConsulSdClient {
    pub fn new(cfg: &ConsulSdConfig) -> Result<Self> {
        let base_url = if cfg.server.starts_with("http://") || cfg.server.starts_with("https://") {
            cfg.server.trim_end_matches('/').to_owned()
        } else {
            format!("{}://{}", cfg.scheme, cfg.server.trim_end_matches('/'))
        };
        let client = build_http_client(CONSUL_TIMEOUT, cfg.tls_config.as_ref(), None, None)?;
        let auth = HttpAuth::new(cfg.basic_auth.clone(), None, None);
        Ok(Self {
            cfg: cfg.clone(),
            base_url,
            client,
            auth,
        })
    }

    /// Discover all matching Consul service instances.
    pub async fn fetch(&self) -> Result<Vec<TargetGroup>> {
        let services: Vec<String> = if !self.cfg.services.is_empty() {
            self.cfg.services.clone()
        } else {
            self.list_catalog_services().await?
        };

        let mut groups = Vec::new();
        for svc_name in services.into_iter().take(MAX_CONSUL_SERVICES) {
            let entries = match self.fetch_health_service(&svc_name).await {
                Ok(e) => e,
                Err(err) => {
                    tracing::warn!(service = %svc_name, error = %err, "consul_sd service health query failed");
                    continue;
                }
            };
            for (idx, entry) in entries.into_iter().enumerate() {
                let svc_tags = entry.service.tags.unwrap_or_default();
                if !self
                    .cfg
                    .tags
                    .iter()
                    .all(|req_tag| svc_tags.iter().any(|t| t == req_tag))
                {
                    continue;
                }

                let host = if !entry.service.address.is_empty() {
                    entry.service.address.as_str()
                } else {
                    entry.node.address.as_str()
                };
                if host.is_empty() {
                    continue;
                }
                let target = if host.contains(':') && !host.starts_with('[') {
                    format!("[{host}]:{}", entry.service.port)
                } else {
                    format!("{host}:{}", entry.service.port)
                };

                let mut labels = BTreeMap::new();
                labels.insert("__meta_consul_address".into(), entry.node.address.clone());
                labels.insert(
                    "__meta_consul_dc".into(),
                    if !entry.node.datacenter.is_empty() {
                        entry.node.datacenter.clone()
                    } else {
                        self.cfg.datacenter.clone().unwrap_or_default()
                    },
                );
                labels.insert(
                    "__meta_consul_health".into(),
                    aggregate_health(&entry.checks).to_owned(),
                );
                labels.insert("__meta_consul_node".into(), entry.node.node.clone());
                labels.insert(
                    "__meta_consul_service".into(),
                    entry.service.service.clone(),
                );
                labels.insert(
                    "__meta_consul_service_address".into(),
                    entry.service.address.clone(),
                );
                labels.insert("__meta_consul_service_id".into(), entry.service.id.clone());
                labels.insert(
                    "__meta_consul_service_port".into(),
                    entry.service.port.to_string(),
                );

                // Prometheus convention: tags joined with leading & trailing comma `,t1,t2,`
                let tags_str = if svc_tags.is_empty() {
                    String::new()
                } else {
                    format!(",{},", svc_tags.join(","))
                };
                labels.insert("__meta_consul_tags".into(), tags_str);

                if let Some(ref ns) = entry.service.namespace
                    && !ns.is_empty()
                {
                    labels.insert("__meta_consul_namespace".into(), ns.clone());
                }
                if let Some(ref meta) = entry.node.meta {
                    for (k, v) in meta {
                        labels.insert(
                            format!("__meta_consul_metadata_{}", sanitize_label_name(k)),
                            v.clone(),
                        );
                    }
                }
                if let Some(ref smeta) = entry.service.meta {
                    for (k, v) in smeta {
                        labels.insert(
                            format!("__meta_consul_service_metadata_{}", sanitize_label_name(k)),
                            v.clone(),
                        );
                    }
                }
                if let Some(ref taddrs) = entry.node.tagged_addresses {
                    for (k, v) in taddrs {
                        labels.insert(
                            format!("__meta_consul_tagged_address_{}", sanitize_label_name(k)),
                            v.clone(),
                        );
                    }
                }

                groups.push(TargetGroup {
                    source: format!("consul:{svc_name}:{idx}"),
                    targets: vec![target],
                    labels,
                });
            }
        }
        Ok(groups)
    }

    async fn list_catalog_services(&self) -> Result<Vec<String>> {
        let mut url = reqwest::Url::parse(&format!("{}/v1/catalog/services", self.base_url))
            .context("invalid consul catalog URL")?;
        self.append_common_query(&mut url);
        let body = self.get_json(url).await?;
        let map: BTreeMap<String, Vec<String>> =
            serde_json::from_slice(&body).context("invalid JSON from /v1/catalog/services")?;

        let mut services = Vec::new();
        for (svc, tags) in map {
            if self
                .cfg
                .tags
                .iter()
                .all(|req_tag| tags.iter().any(|t| t == req_tag))
            {
                services.push(svc);
            }
        }
        Ok(services)
    }

    async fn fetch_health_service(&self, service: &str) -> Result<Vec<HealthEntry>> {
        let mut url = reqwest::Url::parse(&format!("{}/v1/health/service/", self.base_url))
            .context("invalid consul health URL")?;
        {
            let mut segs = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("consul URL cannot be a base"))?;
            segs.pop_if_empty();
            segs.push(service);
        }
        self.append_common_query(&mut url);
        if let Some(first_tag) = self.cfg.tags.first() {
            url.query_pairs_mut().append_pair("tag", first_tag);
        }
        let body = self.get_json(url).await?;
        serde_json::from_slice(&body)
            .with_context(|| format!("invalid JSON from /v1/health/service/{service}"))
    }

    fn append_common_query(&self, url: &mut reqwest::Url) {
        let mut qp = url.query_pairs_mut();
        if let Some(ref dc) = self.cfg.datacenter {
            qp.append_pair("dc", dc);
        }
        if let Some(ref ns) = self.cfg.namespace {
            qp.append_pair("ns", ns);
        }
        for (k, v) in &self.cfg.node_meta {
            qp.append_pair("node-meta", &format!("{k}:{v}"));
        }
    }

    async fn get_json(&self, url: reqwest::Url) -> Result<Vec<u8>> {
        let mut req = self.client.get(url).header(ACCEPT, "application/json");
        if let Some(ref tok) = self.cfg.token {
            let hv = HeaderValue::from_str(tok).context("invalid consul token header")?;
            req = req.header(HeaderName::from_static("x-consul-token"), hv);
        }
        if let Some(auth_val) = self.auth.authorization_header()? {
            req = req.header(AUTHORIZATION, auth_val);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("consul_sd HTTP error: {}", sanitize_reqwest_error(&e)))?;
        ensure!(
            resp.status().is_success(),
            "consul_sd returned HTTP {}",
            resp.status().as_u16()
        );
        read_bounded_response(resp, MAX_SD_BODY_BYTES).await
    }
}

fn aggregate_health(checks: &[ConsulCheck]) -> &'static str {
    let mut status = "passing";
    for c in checks {
        if c.check_id == "_node_maintenance" || c.check_id.starts_with("_service_maintenance:") {
            return "maintenance";
        }
        if c.status.eq_ignore_ascii_case("critical") {
            status = "critical";
        } else if c.status.eq_ignore_ascii_case("warning") && status != "critical" {
            status = "warning";
        }
    }
    status
}

/// One-shot Consul SD helper.
pub async fn discover_consul_once(cfg: &ConsulSdConfig) -> Result<Vec<TargetGroup>> {
    ConsulSdClient::new(cfg)?.fetch().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use serde_json::json;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn consul_sd_discovers_services_filters_tags_and_emits_meta_labels() {
        let app = Router::new()
            .route(
                "/v1/catalog/services",
                get(|headers: HeaderMap| async move {
                    if headers.get("x-consul-token").and_then(|v| v.to_str().ok())
                        != Some("consul-acl-tok")
                    {
                        return (StatusCode::FORBIDDEN, "forbidden".to_owned());
                    }
                    (
                        StatusCode::OK,
                        json!({
                            "payments": ["metrics", "v2"],
                            "ignored": ["other"]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/v1/health/service/payments",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!([{
                            "Node": {
                                "Node": "worker-1",
                                "Address": "10.0.2.10",
                                "Datacenter": "dc1",
                                "Meta": {"rack": "r42"}
                            },
                            "Service": {
                                "ID": "payments-1",
                                "Service": "payments",
                                "Tags": ["metrics", "v2"],
                                "Address": "10.0.2.55",
                                "Port": 9102,
                                "Meta": {"version": "1.4.0"}
                            },
                            "Checks": [{"CheckID": "serfHealth", "Status": "passing"}]
                        }])
                        .to_string(),
                    )
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cfg = ConsulSdConfig {
            server: addr.to_string(),
            token: Some("consul-acl-tok".into()),
            datacenter: Some("dc1".into()),
            tags: vec!["metrics".into()],
            ..Default::default()
        };

        let groups = discover_consul_once(&cfg).await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].targets, vec!["10.0.2.55:9102"]);
        assert_eq!(
            groups[0]
                .labels
                .get("__meta_consul_service")
                .map(String::as_str),
            Some("payments")
        );
        assert_eq!(
            groups[0]
                .labels
                .get("__meta_consul_health")
                .map(String::as_str),
            Some("passing")
        );
        assert_eq!(
            groups[0]
                .labels
                .get("__meta_consul_tags")
                .map(String::as_str),
            Some(",metrics,v2,")
        );
        assert_eq!(
            groups[0]
                .labels
                .get("__meta_consul_metadata_rack")
                .map(String::as_str),
            Some("r42")
        );
        assert_eq!(
            groups[0]
                .labels
                .get("__meta_consul_service_metadata_version")
                .map(String::as_str),
            Some("1.4.0")
        );

        srv.abort();
    }
}

//! Kubernetes service discovery (`kubernetes_sd_configs`) supporting all 6 roles:
//! `node`, `pod`, `service`, `endpoints`, `endpointslice`, and `ingress`.
//!
//! Connects via `reqwest` (`rustls`) using explicit `api_server`, `kubeconfig_file`, or
//! in-cluster ServiceAccount credentials, enforcing `<= 16 MiB` bounded responses and
//! supporting list + streaming watch/resync while emitting standard `__meta_kubernetes_*` labels.

use crate::config::{BasicAuthConfig, KubernetesRole, KubernetesSdConfig, TlsConfig, sanitize_url};
use crate::http_util::{
    HttpAuth, build_http_client, read_bounded_response, sanitize_label_name, sanitize_reqwest_error,
};
use crate::sd::{MAX_SD_BODY_BYTES, TargetGroup};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine as _;
use reqwest::header::{ACCEPT, AUTHORIZATION};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

const K8S_LIST_TIMEOUT: Duration = Duration::from_secs(15);
const K8S_WATCH_TIMEOUT_SECS: u64 = 60;
const SA_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const SA_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const SA_NAMESPACE_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

/// Resolved Kubernetes API client ready for list and watch operations.
pub struct KubernetesSdClient {
    role: KubernetesRole,
    api_server: String,
    sanitized_server: String,
    namespaces: Vec<String>,
    label_selector: Option<String>,
    field_selector: Option<String>,
    client: reqwest::Client,
    watch_client: reqwest::Client,
    auth: HttpAuth,
}

#[derive(Debug, Deserialize)]
struct KubeConfigFile {
    #[serde(rename = "current-context", default)]
    current_context: String,
    #[serde(default)]
    contexts: Vec<KubeNamedContext>,
    #[serde(default)]
    clusters: Vec<KubeNamedCluster>,
    #[serde(default)]
    users: Vec<KubeNamedUser>,
}

#[derive(Debug, Deserialize)]
struct KubeNamedContext {
    name: String,
    context: KubeContextObj,
}

#[derive(Debug, Deserialize)]
struct KubeContextObj {
    cluster: String,
    user: String,
}

#[derive(Debug, Deserialize)]
struct KubeNamedCluster {
    name: String,
    cluster: KubeClusterObj,
}

#[derive(Debug, Deserialize)]
struct KubeClusterObj {
    server: String,
    #[serde(rename = "certificate-authority", default)]
    ca_file: Option<PathBuf>,
    #[serde(rename = "certificate-authority-data", default)]
    ca_data: Option<String>,
    #[serde(rename = "insecure-skip-tls-verify", default)]
    insecure_skip_tls_verify: bool,
}

#[derive(Debug, Deserialize)]
struct KubeNamedUser {
    name: String,
    user: KubeUserObj,
}

#[derive(Debug, Deserialize)]
struct KubeUserObj {
    #[serde(default)]
    token: Option<String>,
    #[serde(rename = "tokenFile", default)]
    token_file: Option<PathBuf>,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(rename = "client-certificate", default)]
    client_cert: Option<PathBuf>,
    #[serde(rename = "client-certificate-data", default)]
    client_cert_data: Option<String>,
    #[serde(rename = "client-key", default)]
    client_key: Option<PathBuf>,
    #[serde(rename = "client-key-data", default)]
    client_key_data: Option<String>,
}

impl KubernetesSdClient {
    pub fn new(cfg: &KubernetesSdConfig) -> Result<Self> {
        let mut api_server = cfg.api_server.clone();
        let mut basic_auth = cfg.basic_auth.clone();
        let mut bearer_token = cfg.bearer_token.clone();
        let mut bearer_token_file = cfg.bearer_token_file.clone();
        let mut tls = cfg.tls_config.clone();
        let mut extra_ca_pem: Option<Vec<u8>> = None;
        let mut extra_identity_pem: Option<Vec<u8>> = None;

        if let Some(ref kc_path) = cfg.kubeconfig_file {
            let raw = std::fs::read(kc_path)
                .with_context(|| format!("failed to read kubeconfig {}", kc_path.display()))?;
            ensure!(
                raw.len() <= MAX_SD_BODY_BYTES,
                "kubeconfig exceeds {} bytes",
                MAX_SD_BODY_BYTES
            );
            let kc: KubeConfigFile = serde_yaml_ng::from_slice(&raw)
                .with_context(|| format!("invalid kubeconfig YAML {}", kc_path.display()))?;
            let ctx = kc
                .contexts
                .iter()
                .find(|c| c.name == kc.current_context)
                .or_else(|| kc.contexts.first())
                .context("kubeconfig contains no usable context")?;
            let cluster = kc
                .clusters
                .iter()
                .find(|c| c.name == ctx.context.cluster)
                .context("kubeconfig context references unknown cluster")?;
            if api_server.is_none() {
                api_server = Some(cluster.cluster.server.clone());
            }
            if let Some(ref ca_b64) = cluster.cluster.ca_data {
                let pem = base64::engine::general_purpose::STANDARD
                    .decode(ca_b64.trim())
                    .context("invalid base64 in kubeconfig certificate-authority-data")?;
                extra_ca_pem = Some(pem);
            } else if let Some(ref ca_path) = cluster.cluster.ca_file {
                let t = tls.get_or_insert_with(TlsConfig::default);
                if t.ca_file.is_none() {
                    t.ca_file = Some(ca_path.clone());
                }
            }
            if cluster.cluster.insecure_skip_tls_verify {
                let t = tls.get_or_insert_with(TlsConfig::default);
                t.insecure_skip_verify = true;
            }
            if let Some(user) = kc.users.iter().find(|u| u.name == ctx.context.user) {
                if bearer_token.is_none() && bearer_token_file.is_none() {
                    bearer_token = user.user.token.clone();
                    bearer_token_file = user.user.token_file.clone();
                }
                if basic_auth.is_none()
                    && let Some(ref uname) = user.user.username
                {
                    basic_auth = Some(BasicAuthConfig {
                        username: uname.clone(),
                        password: user.user.password.clone(),
                        ..Default::default()
                    });
                }
                if let (Some(cd), Some(kd)) =
                    (&user.user.client_cert_data, &user.user.client_key_data)
                {
                    let mut cert_pem = base64::engine::general_purpose::STANDARD
                        .decode(cd.trim())
                        .context("invalid base64 in kubeconfig client-certificate-data")?;
                    if !cert_pem.ends_with(b"\n") {
                        cert_pem.push(b'\n');
                    }
                    let key_pem = base64::engine::general_purpose::STANDARD
                        .decode(kd.trim())
                        .context("invalid base64 in kubeconfig client-key-data")?;
                    cert_pem.extend_from_slice(&key_pem);
                    extra_identity_pem = Some(cert_pem);
                } else if let (Some(cf), Some(kf)) = (&user.user.client_cert, &user.user.client_key)
                {
                    let t = tls.get_or_insert_with(TlsConfig::default);
                    if t.cert_file.is_none() && t.key_file.is_none() {
                        t.cert_file = Some(cf.clone());
                        t.key_file = Some(kf.clone());
                    }
                }
            }
        } else if api_server.is_none() {
            // In-cluster ServiceAccount auto-discovery
            let host = std::env::var("KUBERNETES_SERVICE_HOST")
                .context("kubernetes_sd_config missing api_server/kubeconfig and KUBERNETES_SERVICE_HOST is unset")?;
            let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".into());
            let formatted_host = if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]")
            } else {
                host
            };
            api_server = Some(format!("https://{formatted_host}:{port}"));
            if bearer_token.is_none() && bearer_token_file.is_none() {
                bearer_token_file = Some(PathBuf::from(SA_TOKEN_PATH));
            }
            if tls.as_ref().and_then(|t| t.ca_file.as_ref()).is_none()
                && std::path::Path::new(SA_CA_PATH).is_file()
            {
                let t = tls.get_or_insert_with(TlsConfig::default);
                t.ca_file = Some(PathBuf::from(SA_CA_PATH));
            }
        }

        let server = api_server
            .context("kubernetes_sd_config resolved no api_server")?
            .trim_end_matches('/')
            .to_owned();
        let sanitized_server = sanitize_url(&server);

        let mut namespaces = Vec::new();
        if let Some(ref ns_cfg) = cfg.namespaces {
            if ns_cfg.own_namespace
                && let Ok(own) = std::fs::read_to_string(SA_NAMESPACE_PATH)
            {
                let trimmed = own.trim();
                if !trimmed.is_empty() {
                    namespaces.push(trimmed.to_owned());
                }
            }
            for n in &ns_cfg.names {
                if !n.is_empty() && !namespaces.contains(n) {
                    namespaces.push(n.clone());
                }
            }
        }

        let role_name = role_str(cfg.role);
        let mut label_selector = None;
        let mut field_selector = None;
        for sel in &cfg.selectors {
            if sel.role.eq_ignore_ascii_case(role_name) {
                if let Some(ref ls) = sel.label {
                    label_selector = Some(ls.clone());
                }
                if let Some(ref fs) = sel.field {
                    field_selector = Some(fs.clone());
                }
            }
        }

        let client = build_http_client(
            K8S_LIST_TIMEOUT,
            tls.as_ref(),
            extra_ca_pem.as_deref(),
            extra_identity_pem.as_deref(),
        )?;
        let watch_client = build_http_client(
            Duration::from_secs(K8S_WATCH_TIMEOUT_SECS + 15),
            tls.as_ref(),
            extra_ca_pem.as_deref(),
            extra_identity_pem.as_deref(),
        )?;
        let auth = HttpAuth::new(basic_auth, bearer_token, bearer_token_file);

        Ok(Self {
            role: cfg.role,
            api_server: server,
            sanitized_server,
            namespaces,
            label_selector,
            field_selector,
            client,
            watch_client,
            auth,
        })
    }

    /// Perform a full list across configured namespaces (or cluster-wide) returning all
    /// [`TargetGroup`]s and the latest `resourceVersion` for subsequent watch calls.
    pub async fn list(&self) -> Result<(Vec<TargetGroup>, Option<String>)> {
        let paths = self.resource_paths();
        let mut groups = Vec::new();
        let mut last_rv: Option<String> = None;

        for path in paths {
            let mut url = reqwest::Url::parse(&format!("{}{}", self.api_server, path))
                .with_context(|| format!("invalid k8s API URL for path {path}"))?;
            {
                let mut qp = url.query_pairs_mut();
                if let Some(ref ls) = self.label_selector {
                    qp.append_pair("labelSelector", ls);
                }
                if let Some(ref fs) = self.field_selector {
                    qp.append_pair("fieldSelector", fs);
                }
            }

            let mut req = self.client.get(url).header(ACCEPT, "application/json");
            if let Some(auth_val) = self.auth.authorization_header()? {
                req = req.header(AUTHORIZATION, auth_val);
            }
            let resp = req.send().await.map_err(|e| {
                anyhow::anyhow!(
                    "kubernetes_sd list {} failed: {}",
                    self.sanitized_server,
                    sanitize_reqwest_error(&e)
                )
            })?;
            ensure!(
                resp.status().is_success(),
                "kubernetes_sd {} returned HTTP {}",
                path,
                resp.status().as_u16()
            );
            let body = read_bounded_response(resp, MAX_SD_BODY_BYTES).await?;
            let list: serde_json::Value = serde_json::from_slice(&body)
                .with_context(|| format!("invalid JSON from kubernetes API {path}"))?;
            if let Some(rv) = list
                .get("metadata")
                .and_then(|m| m.get("resourceVersion"))
                .and_then(|v| v.as_str())
            {
                last_rv = Some(rv.to_owned());
            }
            if let Some(items) = list.get("items").and_then(|v| v.as_array()) {
                for item in items {
                    groups.extend(convert_k8s_object(self.role, item));
                }
            }
        }
        Ok((groups, last_rv))
    }

    /// Wait for at least one watch event (or timeout) from the Kubernetes Watch API.
    /// Returns `Ok(true)` if an event arrived and caller should resync, `Ok(false)` on clean timeout.
    pub async fn watch_once(&self, resource_version: &str) -> Result<bool> {
        let paths = self.resource_paths();
        if paths.len() != 1 {
            // Multi-namespace deployments fall back to periodic resync.
            return Ok(false);
        }
        let mut url = reqwest::Url::parse(&format!("{}{}", self.api_server, paths[0]))?;
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("watch", "true");
            qp.append_pair("resourceVersion", resource_version);
            qp.append_pair("timeoutSeconds", &K8S_WATCH_TIMEOUT_SECS.to_string());
            if let Some(ref ls) = self.label_selector {
                qp.append_pair("labelSelector", ls);
            }
            if let Some(ref fs) = self.field_selector {
                qp.append_pair("fieldSelector", fs);
            }
        }
        let mut req = self
            .watch_client
            .get(url)
            .header(ACCEPT, "application/json");
        if let Some(auth_val) = self.auth.authorization_header()? {
            req = req.header(AUTHORIZATION, auth_val);
        }
        let mut resp = req.send().await.map_err(|e| {
            anyhow::anyhow!("kubernetes_sd watch failed: {}", sanitize_reqwest_error(&e))
        })?;
        if resp.status().as_u16() == 410 {
            // 410 Gone -> resourceVersion expired, trigger full relist.
            return Ok(true);
        }
        ensure!(
            resp.status().is_success(),
            "kubernetes_sd watch returned HTTP {}",
            resp.status().as_u16()
        );
        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if buf.len().saturating_add(chunk.len()) > MAX_SD_BODY_BYTES {
                bail!(
                    "kubernetes watch event exceeded {} bytes",
                    MAX_SD_BODY_BYTES
                );
            }
            buf.extend_from_slice(&chunk);
            if buf.contains(&b'\n') {
                // Received at least one watch event line -> trigger clean resync!
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn resource_paths(&self) -> Vec<String> {
        let (prefix, plural, namespaced) = match self.role {
            KubernetesRole::Node => ("/api/v1", "nodes", false),
            KubernetesRole::Pod => ("/api/v1", "pods", true),
            KubernetesRole::Service => ("/api/v1", "services", true),
            KubernetesRole::Endpoints => ("/api/v1", "endpoints", true),
            KubernetesRole::Endpointslice => ("/apis/discovery.k8s.io/v1", "endpointslices", true),
            KubernetesRole::Ingress => ("/apis/networking.k8s.io/v1", "ingresses", true),
        };
        if !namespaced || self.namespaces.is_empty() {
            vec![format!("{prefix}/{plural}")]
        } else {
            self.namespaces
                .iter()
                .map(|ns| format!("{prefix}/namespaces/{ns}/{plural}"))
                .collect()
        }
    }
}

/// One-shot Kubernetes SD list helper.
pub async fn discover_kubernetes_once(cfg: &KubernetesSdConfig) -> Result<Vec<TargetGroup>> {
    let client = KubernetesSdClient::new(cfg)?;
    let (groups, _) = client.list().await?;
    Ok(groups)
}

fn role_str(role: KubernetesRole) -> &'static str {
    match role {
        KubernetesRole::Node => "node",
        KubernetesRole::Pod => "pod",
        KubernetesRole::Service => "service",
        KubernetesRole::Endpoints => "endpoints",
        KubernetesRole::Endpointslice => "endpointslice",
        KubernetesRole::Ingress => "ingress",
    }
}

fn format_host_port(host: &str, port: u64) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn insert_meta_map(
    dst: &mut BTreeMap<String, String>,
    prefix: &str,
    obj: Option<&serde_json::Value>,
) {
    if let Some(map) = obj.and_then(|v| v.as_object()) {
        for (k, v) in map {
            if let Some(s) = v.as_str() {
                dst.insert(format!("{prefix}{}", sanitize_label_name(k)), s.to_owned());
            }
        }
    }
}

fn str_field<'a>(v: &'a serde_json::Value, key: &str) -> &'a str {
    v.get(key).and_then(|x| x.as_str()).unwrap_or("")
}

/// Convert a single Kubernetes API object JSON into Prometheus-compatible [`TargetGroup`]s.
pub fn convert_k8s_object(role: KubernetesRole, item: &serde_json::Value) -> Vec<TargetGroup> {
    match role {
        KubernetesRole::Node => convert_node(item),
        KubernetesRole::Pod => convert_pod(item),
        KubernetesRole::Service => convert_service(item),
        KubernetesRole::Endpoints => convert_endpoints(item),
        KubernetesRole::Endpointslice => convert_endpointslice(item),
        KubernetesRole::Ingress => convert_ingress(item),
    }
}

fn convert_node(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let spec = item.get("spec").unwrap_or(&serde_json::Value::Null);
    let status = item.get("status").unwrap_or(&serde_json::Value::Null);

    let name = str_field(meta, "name");
    if name.is_empty() {
        return Vec::new();
    }

    let mut labels = BTreeMap::new();
    labels.insert("__meta_kubernetes_node_name".into(), name.to_owned());
    let provider_id = str_field(spec, "providerID");
    if !provider_id.is_empty() {
        labels.insert(
            "__meta_kubernetes_node_provider_id".into(),
            provider_id.to_owned(),
        );
    }
    insert_meta_map(
        &mut labels,
        "__meta_kubernetes_node_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut labels,
        "__meta_kubernetes_node_annotation_",
        meta.get("annotations"),
    );

    let mut preferred_addr: Option<String> = None;
    let mut fallback_addr: Option<String> = None;
    if let Some(addrs) = status.get("addresses").and_then(|v| v.as_array()) {
        for a in addrs {
            let kind = str_field(a, "type");
            let addr = str_field(a, "address");
            if !kind.is_empty() && !addr.is_empty() {
                labels.insert(
                    format!(
                        "__meta_kubernetes_node_address_{}",
                        sanitize_label_name(kind)
                    ),
                    addr.to_owned(),
                );
                if kind == "InternalIP" && preferred_addr.is_none() {
                    preferred_addr = Some(addr.to_owned());
                } else if fallback_addr.is_none() {
                    fallback_addr = Some(addr.to_owned());
                }
            }
        }
    }

    let kubelet_port = status
        .get("daemonEndpoints")
        .and_then(|d| d.get("kubeletEndpoint"))
        .and_then(|k| k.get("Port"))
        .and_then(|p| p.as_u64())
        .unwrap_or(10250);

    let host = preferred_addr
        .or(fallback_addr)
        .unwrap_or_else(|| name.to_owned());
    let target = format_host_port(&host, kubelet_port);

    vec![TargetGroup {
        source: format!("k8s:node:{name}"),
        targets: vec![target],
        labels,
    }]
}

fn convert_pod(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let spec = item.get("spec").unwrap_or(&serde_json::Value::Null);
    let status = item.get("status").unwrap_or(&serde_json::Value::Null);

    let ns = str_field(meta, "namespace");
    let name = str_field(meta, "name");
    let pod_ip = str_field(status, "podIP");
    if name.is_empty() || pod_ip.is_empty() {
        return Vec::new();
    }

    let mut base = BTreeMap::new();
    base.insert("__meta_kubernetes_namespace".into(), ns.to_owned());
    base.insert("__meta_kubernetes_pod_name".into(), name.to_owned());
    base.insert("__meta_kubernetes_pod_ip".into(), pod_ip.to_owned());
    base.insert(
        "__meta_kubernetes_pod_host_ip".into(),
        str_field(status, "hostIP").to_owned(),
    );
    base.insert(
        "__meta_kubernetes_pod_node_name".into(),
        str_field(spec, "nodeName").to_owned(),
    );
    base.insert(
        "__meta_kubernetes_pod_uid".into(),
        str_field(meta, "uid").to_owned(),
    );
    base.insert(
        "__meta_kubernetes_pod_phase".into(),
        str_field(status, "phase").to_owned(),
    );

    let ready = status
        .get("conditions")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|c| str_field(c, "type") == "Ready")
                .map(|c| str_field(c, "status").eq_ignore_ascii_case("true"))
        })
        .unwrap_or(false);
    base.insert(
        "__meta_kubernetes_pod_ready".into(),
        if ready { "true" } else { "false" }.to_owned(),
    );

    if let Some(owner) = meta
        .get("ownerReferences")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|o| o.get("controller").and_then(|b| b.as_bool()) == Some(true))
                .or_else(|| arr.first())
        })
    {
        let kind = str_field(owner, "kind");
        let oname = str_field(owner, "name");
        if !kind.is_empty() {
            base.insert(
                "__meta_kubernetes_pod_controller_kind".into(),
                kind.to_owned(),
            );
        }
        if !oname.is_empty() {
            base.insert(
                "__meta_kubernetes_pod_controller_name".into(),
                oname.to_owned(),
            );
        }
    }

    insert_meta_map(
        &mut base,
        "__meta_kubernetes_pod_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_pod_annotation_",
        meta.get("annotations"),
    );

    let mut groups = Vec::new();
    if let Some(containers) = spec.get("containers").and_then(|v| v.as_array()) {
        for c in containers {
            let cname = str_field(c, "name");
            let ports = c.get("ports").and_then(|v| v.as_array());
            if let Some(ports) = ports
                && !ports.is_empty()
            {
                for (pidx, p) in ports.iter().enumerate() {
                    let Some(port_num) = p.get("containerPort").and_then(|v| v.as_u64()) else {
                        continue;
                    };
                    let mut labels = base.clone();
                    labels.insert(
                        "__meta_kubernetes_pod_container_name".into(),
                        cname.to_owned(),
                    );
                    labels.insert(
                        "__meta_kubernetes_pod_container_port_name".into(),
                        str_field(p, "name").to_owned(),
                    );
                    labels.insert(
                        "__meta_kubernetes_pod_container_port_number".into(),
                        port_num.to_string(),
                    );
                    let proto = str_field(p, "protocol");
                    labels.insert(
                        "__meta_kubernetes_pod_container_port_protocol".into(),
                        if proto.is_empty() { "TCP" } else { proto }.to_owned(),
                    );
                    groups.push(TargetGroup {
                        source: format!("k8s:pod:{ns}/{name}:{cname}:{pidx}"),
                        targets: vec![format_host_port(pod_ip, port_num)],
                        labels,
                    });
                }
            } else {
                let mut labels = base.clone();
                labels.insert(
                    "__meta_kubernetes_pod_container_name".into(),
                    cname.to_owned(),
                );
                groups.push(TargetGroup {
                    source: format!("k8s:pod:{ns}/{name}:{cname}"),
                    targets: vec![pod_ip.to_owned()],
                    labels,
                });
            }
        }
    }
    if groups.is_empty() {
        groups.push(TargetGroup {
            source: format!("k8s:pod:{ns}/{name}"),
            targets: vec![pod_ip.to_owned()],
            labels: base,
        });
    }
    groups
}

fn convert_service(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let spec = item.get("spec").unwrap_or(&serde_json::Value::Null);

    let ns = str_field(meta, "namespace");
    let name = str_field(meta, "name");
    if name.is_empty() {
        return Vec::new();
    }

    let mut base = BTreeMap::new();
    base.insert("__meta_kubernetes_namespace".into(), ns.to_owned());
    base.insert("__meta_kubernetes_service_name".into(), name.to_owned());
    base.insert(
        "__meta_kubernetes_service_type".into(),
        str_field(spec, "type").to_owned(),
    );
    let cluster_ip = str_field(spec, "clusterIP");
    if !cluster_ip.is_empty() && cluster_ip != "None" {
        base.insert(
            "__meta_kubernetes_service_cluster_ip".into(),
            cluster_ip.to_owned(),
        );
    }
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_service_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_service_annotation_",
        meta.get("annotations"),
    );

    let mut groups = Vec::new();
    if let Some(ports) = spec.get("ports").and_then(|v| v.as_array()) {
        for (idx, p) in ports.iter().enumerate() {
            let Some(port_num) = p.get("port").and_then(|v| v.as_u64()) else {
                continue;
            };
            let mut labels = base.clone();
            labels.insert(
                "__meta_kubernetes_service_port_name".into(),
                str_field(p, "name").to_owned(),
            );
            labels.insert(
                "__meta_kubernetes_service_port_number".into(),
                port_num.to_string(),
            );
            let proto = str_field(p, "protocol");
            labels.insert(
                "__meta_kubernetes_service_port_protocol".into(),
                if proto.is_empty() { "TCP" } else { proto }.to_owned(),
            );
            let target = format!("{name}.{ns}.svc:{port_num}");
            groups.push(TargetGroup {
                source: format!("k8s:service:{ns}/{name}:{idx}"),
                targets: vec![target],
                labels,
            });
        }
    }
    groups
}

fn convert_endpoints(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let ns = str_field(meta, "namespace");
    let name = str_field(meta, "name");
    if name.is_empty() {
        return Vec::new();
    }

    let mut base = BTreeMap::new();
    base.insert("__meta_kubernetes_namespace".into(), ns.to_owned());
    base.insert("__meta_kubernetes_endpoints_name".into(), name.to_owned());
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_endpoints_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_endpoints_annotation_",
        meta.get("annotations"),
    );

    let mut groups = Vec::new();
    if let Some(subsets) = item.get("subsets").and_then(|v| v.as_array()) {
        for (sidx, subset) in subsets.iter().enumerate() {
            let ports = subset
                .get("ports")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            for (field, ready_val) in [("addresses", "true"), ("notReadyAddresses", "false")] {
                let Some(addrs) = subset.get(field).and_then(|v| v.as_array()) else {
                    continue;
                };
                for (aidx, a) in addrs.iter().enumerate() {
                    let ip = str_field(a, "ip");
                    if ip.is_empty() {
                        continue;
                    }
                    for (pidx, p) in ports.iter().enumerate() {
                        let Some(port_num) = p.get("port").and_then(|v| v.as_u64()) else {
                            continue;
                        };
                        let mut labels = base.clone();
                        labels.insert("__meta_kubernetes_endpoint_ready".into(), ready_val.into());
                        labels.insert(
                            "__meta_kubernetes_endpoint_port_name".into(),
                            str_field(p, "name").to_owned(),
                        );
                        let proto = str_field(p, "protocol");
                        labels.insert(
                            "__meta_kubernetes_endpoint_port_protocol".into(),
                            if proto.is_empty() { "TCP" } else { proto }.to_owned(),
                        );
                        let node_name = str_field(a, "nodeName");
                        if !node_name.is_empty() {
                            labels.insert(
                                "__meta_kubernetes_endpoint_node_name".into(),
                                node_name.to_owned(),
                            );
                        }
                        let hostname = str_field(a, "hostname");
                        if !hostname.is_empty() {
                            labels.insert(
                                "__meta_kubernetes_endpoint_hostname".into(),
                                hostname.to_owned(),
                            );
                        }
                        if let Some(tr) = a.get("targetRef") {
                            let tk = str_field(tr, "kind");
                            let tn = str_field(tr, "name");
                            if !tk.is_empty() {
                                labels.insert(
                                    "__meta_kubernetes_endpoint_address_target_kind".into(),
                                    tk.to_owned(),
                                );
                            }
                            if !tn.is_empty() {
                                labels.insert(
                                    "__meta_kubernetes_endpoint_address_target_name".into(),
                                    tn.to_owned(),
                                );
                            }
                        }
                        groups.push(TargetGroup {
                            source: format!(
                                "k8s:endpoints:{ns}/{name}:{sidx}:{field}:{aidx}:{pidx}"
                            ),
                            targets: vec![format_host_port(ip, port_num)],
                            labels,
                        });
                    }
                }
            }
        }
    }
    groups
}

fn convert_endpointslice(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let ns = str_field(meta, "namespace");
    let name = str_field(meta, "name");
    if name.is_empty() {
        return Vec::new();
    }

    let mut base = BTreeMap::new();
    base.insert("__meta_kubernetes_namespace".into(), ns.to_owned());
    base.insert(
        "__meta_kubernetes_endpointslice_name".into(),
        name.to_owned(),
    );
    base.insert(
        "__meta_kubernetes_endpointslice_address_type".into(),
        str_field(item, "addressType").to_owned(),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_endpointslice_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_endpointslice_annotation_",
        meta.get("annotations"),
    );

    let ports = item
        .get("ports")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut groups = Vec::new();

    if let Some(endpoints) = item.get("endpoints").and_then(|v| v.as_array()) {
        for (eidx, ep) in endpoints.iter().enumerate() {
            let Some(addrs) = ep.get("addresses").and_then(|v| v.as_array()) else {
                continue;
            };
            let cond = ep.get("conditions").unwrap_or(&serde_json::Value::Null);
            let ready = cond.get("ready").and_then(|b| b.as_bool()).unwrap_or(true);
            let serving = cond
                .get("serving")
                .and_then(|b| b.as_bool())
                .unwrap_or(ready);
            let terminating = cond
                .get("terminating")
                .and_then(|b| b.as_bool())
                .unwrap_or(false);

            for (aidx, addr_val) in addrs.iter().enumerate() {
                let Some(addr) = addr_val.as_str().filter(|s| !s.is_empty()) else {
                    continue;
                };
                for (pidx, p) in ports.iter().enumerate() {
                    let Some(port_num) = p.get("port").and_then(|v| v.as_u64()) else {
                        continue;
                    };
                    let mut labels = base.clone();
                    labels.insert(
                        "__meta_kubernetes_endpointslice_endpoint_conditions_ready".into(),
                        ready.to_string(),
                    );
                    labels.insert(
                        "__meta_kubernetes_endpointslice_endpoint_conditions_serving".into(),
                        serving.to_string(),
                    );
                    labels.insert(
                        "__meta_kubernetes_endpointslice_endpoint_conditions_terminating".into(),
                        terminating.to_string(),
                    );
                    let node_name = str_field(ep, "nodeName");
                    if !node_name.is_empty() {
                        labels.insert(
                            "__meta_kubernetes_endpointslice_endpoint_nodename".into(),
                            node_name.to_owned(),
                        );
                    }
                    let zone = str_field(ep, "zone");
                    if !zone.is_empty() {
                        labels.insert(
                            "__meta_kubernetes_endpointslice_endpoint_zone".into(),
                            zone.to_owned(),
                        );
                    }
                    if let Some(tr) = ep.get("targetRef") {
                        let tk = str_field(tr, "kind");
                        let tn = str_field(tr, "name");
                        if !tk.is_empty() {
                            labels.insert(
                                "__meta_kubernetes_endpointslice_endpoint_target_kind".into(),
                                tk.to_owned(),
                            );
                        }
                        if !tn.is_empty() {
                            labels.insert(
                                "__meta_kubernetes_endpointslice_endpoint_target_name".into(),
                                tn.to_owned(),
                            );
                        }
                    }
                    labels.insert(
                        "__meta_kubernetes_endpointslice_port".into(),
                        port_num.to_string(),
                    );
                    labels.insert(
                        "__meta_kubernetes_endpointslice_port_name".into(),
                        str_field(p, "name").to_owned(),
                    );
                    let proto = str_field(p, "protocol");
                    labels.insert(
                        "__meta_kubernetes_endpointslice_port_protocol".into(),
                        if proto.is_empty() { "TCP" } else { proto }.to_owned(),
                    );
                    groups.push(TargetGroup {
                        source: format!("k8s:endpointslice:{ns}/{name}:{eidx}:{aidx}:{pidx}"),
                        targets: vec![format_host_port(addr, port_num)],
                        labels,
                    });
                }
            }
        }
    }
    groups
}

fn convert_ingress(item: &serde_json::Value) -> Vec<TargetGroup> {
    let meta = item.get("metadata").unwrap_or(&serde_json::Value::Null);
    let spec = item.get("spec").unwrap_or(&serde_json::Value::Null);
    let ns = str_field(meta, "namespace");
    let name = str_field(meta, "name");
    if name.is_empty() {
        return Vec::new();
    }

    let mut base = BTreeMap::new();
    base.insert("__meta_kubernetes_namespace".into(), ns.to_owned());
    base.insert("__meta_kubernetes_ingress_name".into(), name.to_owned());
    let class_name = str_field(spec, "ingressClassName");
    if !class_name.is_empty() {
        base.insert(
            "__meta_kubernetes_ingress_class_name".into(),
            class_name.to_owned(),
        );
    }
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_ingress_label_",
        meta.get("labels"),
    );
    insert_meta_map(
        &mut base,
        "__meta_kubernetes_ingress_annotation_",
        meta.get("annotations"),
    );

    let tls_hosts: Vec<String> = spec
        .get("tls")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|t| t.get("hosts").and_then(|h| h.as_array()))
                .flatten()
                .filter_map(|h| h.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    let mut groups = Vec::new();
    if let Some(rules) = spec.get("rules").and_then(|v| v.as_array()) {
        for (ridx, rule) in rules.iter().enumerate() {
            let host = str_field(rule, "host");
            if host.is_empty() {
                continue;
            }
            let scheme = if tls_hosts.iter().any(|h| h == host) {
                "https"
            } else {
                "http"
            };
            let paths = rule
                .get("http")
                .and_then(|h| h.get("paths"))
                .and_then(|p| p.as_array());
            if let Some(paths) = paths
                && !paths.is_empty()
            {
                for (pidx, p) in paths.iter().enumerate() {
                    let path = str_field(p, "path");
                    let mut labels = base.clone();
                    labels.insert("__meta_kubernetes_ingress_scheme".into(), scheme.into());
                    labels.insert("__meta_kubernetes_ingress_host".into(), host.to_owned());
                    labels.insert(
                        "__meta_kubernetes_ingress_path".into(),
                        if path.is_empty() { "/" } else { path }.to_owned(),
                    );
                    groups.push(TargetGroup {
                        source: format!("k8s:ingress:{ns}/{name}:{ridx}:{pidx}"),
                        targets: vec![host.to_owned()],
                        labels,
                    });
                }
            } else {
                let mut labels = base.clone();
                labels.insert("__meta_kubernetes_ingress_scheme".into(), scheme.into());
                labels.insert("__meta_kubernetes_ingress_host".into(), host.to_owned());
                labels.insert("__meta_kubernetes_ingress_path".into(), "/".into());
                groups.push(TargetGroup {
                    source: format!("k8s:ingress:{ns}/{name}:{ridx}"),
                    targets: vec![host.to_owned()],
                    labels,
                });
            }
        }
    }
    groups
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
    async fn kubernetes_sd_discovers_all_six_roles_from_mock_api_server() {
        let app = Router::new()
            .route(
                "/api/v1/nodes",
                get(|headers: HeaderMap| async move {
                    if headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
                        != Some("Bearer k8s-sa-tok")
                    {
                        return (StatusCode::UNAUTHORIZED, "unauthorized".to_owned());
                    }
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "101"},
                            "items": [{
                                "metadata": {"name": "node-a", "labels": {"kubernetes.io/os": "linux"}},
                                "spec": {"providerID": "aws:///us-east-1/i-123"},
                                "status": {
                                    "addresses": [{"type": "InternalIP", "address": "10.0.1.10"}],
                                    "daemonEndpoints": {"kubeletEndpoint": {"Port": 10250}}
                                }
                            }]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/api/v1/pods",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "102"},
                            "items": [{
                                "metadata": {
                                    "namespace": "prod",
                                    "name": "api-0",
                                    "uid": "uid-1",
                                    "labels": {"app.kubernetes.io/name": "api"},
                                    "annotations": {"prometheus.io/scrape": "true", "prometheus.io/port": "9090"}
                                },
                                "spec": {
                                    "nodeName": "node-a",
                                    "containers": [{"name": "api", "ports": [{"name": "metrics", "containerPort": 9090, "protocol": "TCP"}]}]
                                },
                                "status": {
                                    "podIP": "10.244.0.5",
                                    "hostIP": "10.0.1.10",
                                    "phase": "Running",
                                    "conditions": [{"type": "Ready", "status": "True"}]
                                }
                            }]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/api/v1/services",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "103"},
                            "items": [{
                                "metadata": {"namespace": "prod", "name": "checkout"},
                                "spec": {
                                    "type": "ClusterIP",
                                    "clusterIP": "10.96.0.5",
                                    "ports": [{"name": "http", "port": 8080, "protocol": "TCP"}]
                                }
                            }]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/api/v1/endpoints",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "104"},
                            "items": [{
                                "metadata": {"namespace": "prod", "name": "checkout"},
                                "subsets": [{
                                    "addresses": [{"ip": "10.244.0.8", "nodeName": "node-a", "targetRef": {"kind": "Pod", "name": "checkout-0"}}],
                                    "ports": [{"name": "http", "port": 8080, "protocol": "TCP"}]
                                }]
                            }]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/apis/discovery.k8s.io/v1/endpointslices",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "105"},
                            "items": [{
                                "metadata": {"namespace": "prod", "name": "checkout-abc"},
                                "addressType": "IPv4",
                                "endpoints": [{
                                    "addresses": ["10.244.0.9"],
                                    "conditions": {"ready": true, "serving": true, "terminating": false},
                                    "nodeName": "node-a",
                                    "zone": "us-east-1a"
                                }],
                                "ports": [{"name": "http", "port": 8080, "protocol": "TCP"}]
                            }]
                        })
                        .to_string(),
                    )
                }),
            )
            .route(
                "/apis/networking.k8s.io/v1/ingresses",
                get(|| async {
                    (
                        StatusCode::OK,
                        json!({
                            "metadata": {"resourceVersion": "106"},
                            "items": [{
                                "metadata": {"namespace": "prod", "name": "public-web"},
                                "spec": {
                                    "ingressClassName": "nginx",
                                    "tls": [{"hosts": ["api.example.com"]}],
                                    "rules": [{"host": "api.example.com", "http": {"paths": [{"path": "/v1"}]}}]
                                }
                            }]
                        })
                        .to_string(),
                    )
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mk_cfg = |role: KubernetesRole| KubernetesSdConfig {
            role,
            api_server: Some(format!("http://{addr}")),
            bearer_token: Some("k8s-sa-tok".into()),
            ..Default::default()
        };

        // 1. Node
        let nodes = discover_kubernetes_once(&mk_cfg(KubernetesRole::Node))
            .await
            .unwrap();
        assert_eq!(nodes[0].targets, vec!["10.0.1.10:10250"]);
        assert_eq!(
            nodes[0]
                .labels
                .get("__meta_kubernetes_node_label_kubernetes_io_os")
                .map(String::as_str),
            Some("linux")
        );

        // 2. Pod
        let pods = discover_kubernetes_once(&mk_cfg(KubernetesRole::Pod))
            .await
            .unwrap();
        assert_eq!(pods[0].targets, vec!["10.244.0.5:9090"]);
        assert_eq!(
            pods[0]
                .labels
                .get("__meta_kubernetes_pod_annotation_prometheus_io_scrape")
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            pods[0]
                .labels
                .get("__meta_kubernetes_pod_ready")
                .map(String::as_str),
            Some("true")
        );

        // 3. Service
        let svcs = discover_kubernetes_once(&mk_cfg(KubernetesRole::Service))
            .await
            .unwrap();
        assert_eq!(svcs[0].targets, vec!["checkout.prod.svc:8080"]);

        // 4. Endpoints
        let eps = discover_kubernetes_once(&mk_cfg(KubernetesRole::Endpoints))
            .await
            .unwrap();
        assert_eq!(eps[0].targets, vec!["10.244.0.8:8080"]);
        assert_eq!(
            eps[0]
                .labels
                .get("__meta_kubernetes_endpoint_ready")
                .map(String::as_str),
            Some("true")
        );

        // 5. EndpointSlice
        let slices = discover_kubernetes_once(&mk_cfg(KubernetesRole::Endpointslice))
            .await
            .unwrap();
        assert_eq!(slices[0].targets, vec!["10.244.0.9:8080"]);
        assert_eq!(
            slices[0]
                .labels
                .get("__meta_kubernetes_endpointslice_endpoint_zone")
                .map(String::as_str),
            Some("us-east-1a")
        );

        // 6. Ingress
        let ings = discover_kubernetes_once(&mk_cfg(KubernetesRole::Ingress))
            .await
            .unwrap();
        assert_eq!(ings[0].targets, vec!["api.example.com"]);
        assert_eq!(
            ings[0]
                .labels
                .get("__meta_kubernetes_ingress_scheme")
                .map(String::as_str),
            Some("https")
        );
        assert_eq!(
            ings[0]
                .labels
                .get("__meta_kubernetes_ingress_path")
                .map(String::as_str),
            Some("/v1")
        );

        // 7. Kubeconfig file loading test (server + token resolved from kubeconfig YAML).
        let kc_dir = tempfile::tempdir().unwrap();
        let kc_path = kc_dir.path().join("kubeconfig");
        let kc_yaml = format!(
            r#"
current-context: test-ctx
clusters:
  - name: test-cluster
    cluster:
      server: http://{addr}
contexts:
  - name: test-ctx
    context:
      cluster: test-cluster
      user: test-user
users:
  - name: test-user
    user:
      token: k8s-sa-tok
"#
        );
        std::fs::write(&kc_path, kc_yaml).unwrap();
        let kc_nodes = discover_kubernetes_once(&KubernetesSdConfig {
            role: KubernetesRole::Node,
            kubeconfig_file: Some(kc_path),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(kc_nodes.len(), 1);
        assert_eq!(kc_nodes[0].targets, vec!["10.0.1.10:10250"]);

        srv.abort();
    }
}

//! Prometheus-compatible `zeroagent` configuration, strict validation, and secret redaction.

use crate::relabel::CompiledRelabelConfig;
use anyhow::{Context, Result, bail, ensure};
use reqwest::Url;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

/// Maximum YAML config file size accepted from disk (16 MiB).
pub const MAX_CONFIG_FILE_BYTES: u64 = 16 * 1024 * 1024;
const REDACTED: &str = "<redacted>";

fn default_http_addr() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 8429))
}
fn default_spool_dir() -> PathBuf {
    PathBuf::from("/var/lib/zeroagent/spool")
}
fn default_io_engine() -> String {
    "auto".to_owned()
}
fn default_scrape_interval() -> Duration {
    Duration::from_secs(15)
}
fn default_scrape_timeout() -> Duration {
    Duration::from_secs(10)
}
fn default_one() -> usize {
    1
}
fn default_true() -> bool {
    true
}
fn default_metrics_path() -> String {
    "/metrics".to_owned()
}
fn default_scheme() -> String {
    "http".to_owned()
}
fn default_file_sd_refresh() -> Duration {
    Duration::from_secs(300)
}
fn default_http_sd_refresh() -> Duration {
    Duration::from_secs(60)
}
fn default_dns_refresh() -> Duration {
    Duration::from_secs(30)
}
fn default_dns_type() -> String {
    "SRV".to_owned()
}
fn default_consul_refresh() -> Duration {
    Duration::from_secs(30)
}
fn default_relabel_separator() -> String {
    ";".to_owned()
}
fn default_relabel_regex() -> String {
    "(.*)".to_owned()
}
fn default_relabel_replacement() -> String {
    "$1".to_owned()
}
fn default_remote_timeout() -> Duration {
    Duration::from_secs(30)
}
fn default_flush_interval() -> Duration {
    Duration::from_secs(1)
}
fn default_max_block_samples() -> usize {
    10_000
}
fn default_max_block_bytes() -> u64 {
    4 * 1024 * 1024
}
fn default_rw_queues() -> usize {
    4
}
fn default_max_inmemory_blocks() -> usize {
    256
}
fn default_max_disk_usage() -> u64 {
    1024 * 1024 * 1024
}
fn default_stream_aggr_interval() -> Duration {
    Duration::from_secs(60)
}

/// Top-level `zeroagent` configuration (drop-in compatible with `prometheus.yml`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentConfig {
    pub http_addr: SocketAddr,
    pub grpc_addr: Option<SocketAddr>,
    pub graphite_addr: Option<SocketAddr>,
    pub opentsdb_addr: Option<SocketAddr>,
    pub spool_dir: PathBuf,
    pub log_level: Option<String>,
    pub io_engine: String,
    pub auth_token_file: Option<PathBuf>,
    pub admin_bearer_token: Option<String>,
    pub global: GlobalConfig,
    pub cluster: ClusterConfig,
    pub scrape_configs: Vec<ScrapeConfig>,
    pub remote_write: Vec<RemoteWriteConfig>,
    pub stream_aggr: Vec<StreamAggrConfig>,
    #[serde(default, with = "opt_duration_serde")]
    pub dedup_min_scrape_interval: Option<Duration>,
    pub cardinality: AgentCardinalityConfig,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            http_addr: default_http_addr(),
            grpc_addr: None,
            graphite_addr: None,
            opentsdb_addr: None,
            spool_dir: default_spool_dir(),
            log_level: None,
            io_engine: default_io_engine(),
            auth_token_file: None,
            admin_bearer_token: None,
            global: GlobalConfig::default(),
            cluster: ClusterConfig::default(),
            scrape_configs: Vec::new(),
            remote_write: Vec::new(),
            stream_aggr: Vec::new(),
            dedup_min_scrape_interval: None,
            cardinality: AgentCardinalityConfig::default(),
        }
    }
}

/// Global scrape defaults and external labels.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalConfig {
    #[serde(with = "duration_serde")]
    pub scrape_interval: Duration,
    #[serde(with = "duration_serde")]
    pub scrape_timeout: Duration,
    pub external_labels: BTreeMap<String, String>,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            scrape_interval: default_scrape_interval(),
            scrape_timeout: default_scrape_timeout(),
            external_labels: BTreeMap::new(),
        }
    }
}

/// Consistent-hash scrape sharding cluster configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ClusterConfig {
    pub members_count: usize,
    pub member_num: Option<usize>,
    pub replication_factor: usize,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            members_count: default_one(),
            member_num: None,
            replication_factor: default_one(),
        }
    }
}

impl ClusterConfig {
    /// Resolve active member ordinal using explicit `member_num` or trailing ordinal in `pod_name` (e.g. `zeroagent-2` -> `2`).
    pub fn resolve_member_num(&self, pod_name: Option<&str>) -> Result<usize> {
        ensure!(
            self.members_count >= 1,
            "cluster.members_count must be >= 1"
        );
        ensure!(
            self.replication_factor >= 1 && self.replication_factor <= self.members_count,
            "cluster.replication_factor ({}) must be in 1..={}",
            self.replication_factor,
            self.members_count
        );
        if let Some(n) = self.member_num {
            ensure!(
                n < self.members_count,
                "cluster.member_num ({n}) must be < cluster.members_count ({})",
                self.members_count
            );
            return Ok(n);
        }
        if self.members_count == 1 {
            return Ok(0);
        }
        if let Some(pod) = pod_name.map(str::trim).filter(|s| !s.is_empty()) {
            let ordinal = parse_pod_ordinal(pod).with_context(|| {
                format!("failed to parse StatefulSet ordinal from POD_NAME {pod:?}")
            })?;
            ensure!(
                ordinal < self.members_count,
                "POD_NAME ordinal ({ordinal}) must be < cluster.members_count ({})",
                self.members_count
            );
            return Ok(ordinal);
        }
        bail!(
            "cluster.members_count is {} (> 1), so cluster.member_num or POD_NAME must be set",
            self.members_count
        );
    }

    /// Resolve active member ordinal using `std::env::var("POD_NAME")` if `member_num` is unset.
    pub fn resolve_from_env(&self) -> Result<usize> {
        let pod = std::env::var("POD_NAME").ok();
        self.resolve_member_num(pod.as_deref())
    }
}

fn parse_pod_ordinal(pod_name: &str) -> Result<usize> {
    let (_, tail) = pod_name
        .rsplit_once('-')
        .context("expected '<prefix>-<ordinal>' StatefulSet pod name")?;
    ensure!(!tail.is_empty(), "empty pod ordinal");
    tail.parse::<usize>()
        .context("pod ordinal is not a non-negative integer")
}

/// HTTP Basic Authentication configuration.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct BasicAuthConfig {
    pub username: String,
    pub username_file: Option<PathBuf>,
    pub password: Option<String>,
    pub password_file: Option<PathBuf>,
}

impl fmt::Debug for BasicAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BasicAuthConfig")
            .field("username", &self.username)
            .field(
                "username_file",
                &self.username_file.as_ref().map(|_| REDACTED),
            )
            .field("password", &self.password.as_ref().map(|_| REDACTED))
            .field(
                "password_file",
                &self.password_file.as_ref().map(|_| REDACTED),
            )
            .finish()
    }
}

/// Client TLS / mTLS configuration.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TlsConfig {
    pub ca_file: Option<PathBuf>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub server_name: Option<String>,
    pub insecure_skip_verify: bool,
    pub min_version: Option<String>,
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConfig")
            .field("ca_file", &self.ca_file.as_ref().map(|_| REDACTED))
            .field("cert_file", &self.cert_file.as_ref().map(|_| REDACTED))
            .field("key_file", &self.key_file.as_ref().map(|_| REDACTED))
            .field("server_name", &self.server_name)
            .field("insecure_skip_verify", &self.insecure_skip_verify)
            .field("min_version", &self.min_version)
            .finish()
    }
}

/// Prometheus `scrape_config` block.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ScrapeConfig {
    pub job_name: String,
    #[serde(default, with = "opt_duration_serde")]
    pub scrape_interval: Option<Duration>,
    #[serde(default, with = "opt_duration_serde")]
    pub scrape_timeout: Option<Duration>,
    pub metrics_path: String,
    pub scheme: String,
    pub params: BTreeMap<String, Vec<String>>,
    pub honor_labels: bool,
    pub honor_timestamps: bool,
    pub track_timestamps_staleness: bool,
    pub sample_limit: usize,
    pub target_limit: usize,
    pub label_limit: usize,
    pub label_name_length_limit: usize,
    pub label_value_length_limit: usize,
    #[serde(default, with = "byte_size_serde")]
    pub body_size_limit: u64,
    pub enable_compression: bool,
    pub basic_auth: Option<BasicAuthConfig>,
    pub bearer_token: Option<String>,
    pub bearer_token_file: Option<PathBuf>,
    pub tls_config: Option<TlsConfig>,
    pub static_configs: Vec<StaticConfig>,
    pub file_sd_configs: Vec<FileSdConfig>,
    pub http_sd_configs: Vec<HttpSdConfig>,
    pub dns_sd_configs: Vec<DnsSdConfig>,
    pub kubernetes_sd_configs: Vec<KubernetesSdConfig>,
    pub consul_sd_configs: Vec<ConsulSdConfig>,
    pub relabel_configs: Vec<RelabelConfig>,
    pub metric_relabel_configs: Vec<RelabelConfig>,
}

impl Default for ScrapeConfig {
    fn default() -> Self {
        Self {
            job_name: String::new(),
            scrape_interval: None,
            scrape_timeout: None,
            metrics_path: default_metrics_path(),
            scheme: default_scheme(),
            params: BTreeMap::new(),
            honor_labels: false,
            honor_timestamps: default_true(),
            track_timestamps_staleness: default_true(),
            sample_limit: 0,
            target_limit: 0,
            label_limit: 0,
            label_name_length_limit: 0,
            label_value_length_limit: 0,
            body_size_limit: 0,
            enable_compression: default_true(),
            basic_auth: None,
            bearer_token: None,
            bearer_token_file: None,
            tls_config: None,
            static_configs: Vec::new(),
            file_sd_configs: Vec::new(),
            http_sd_configs: Vec::new(),
            dns_sd_configs: Vec::new(),
            kubernetes_sd_configs: Vec::new(),
            consul_sd_configs: Vec::new(),
            relabel_configs: Vec::new(),
            metric_relabel_configs: Vec::new(),
        }
    }
}

/// Static target list with optional target labels.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct StaticConfig {
    pub targets: Vec<String>,
    pub labels: BTreeMap<String, String>,
}

/// File-based service discovery configuration (`file_sd_configs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FileSdConfig {
    pub files: Vec<String>,
    #[serde(with = "duration_serde")]
    pub refresh_interval: Duration,
}

impl Default for FileSdConfig {
    fn default() -> Self {
        Self {
            files: Vec::new(),
            refresh_interval: default_file_sd_refresh(),
        }
    }
}

/// HTTP-based service discovery configuration (`http_sd_configs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpSdConfig {
    pub url: String,
    #[serde(with = "duration_serde")]
    pub refresh_interval: Duration,
    pub basic_auth: Option<BasicAuthConfig>,
    pub bearer_token: Option<String>,
    pub bearer_token_file: Option<PathBuf>,
    pub tls_config: Option<TlsConfig>,
}

impl Default for HttpSdConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            refresh_interval: default_http_sd_refresh(),
            basic_auth: None,
            bearer_token: None,
            bearer_token_file: None,
            tls_config: None,
        }
    }
}

/// DNS-based service discovery configuration (`dns_sd_configs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DnsSdConfig {
    pub names: Vec<String>,
    #[serde(rename = "type", default = "default_dns_type")]
    pub record_type: String,
    pub port: Option<u16>,
    #[serde(with = "duration_serde")]
    pub refresh_interval: Duration,
}

impl Default for DnsSdConfig {
    fn default() -> Self {
        Self {
            names: Vec::new(),
            record_type: default_dns_type(),
            port: None,
            refresh_interval: default_dns_refresh(),
        }
    }
}

/// Kubernetes service discovery role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum KubernetesRole {
    Node,
    Service,
    #[default]
    Pod,
    Endpoints,
    Endpointslice,
    Ingress,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KubernetesNamespaceDiscovery {
    pub own_namespace: bool,
    pub names: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KubernetesSelectorConfig {
    pub role: String,
    pub label: Option<String>,
    pub field: Option<String>,
}

/// Kubernetes service discovery configuration (`kubernetes_sd_configs`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct KubernetesSdConfig {
    pub role: KubernetesRole,
    pub api_server: Option<String>,
    pub kubeconfig_file: Option<PathBuf>,
    pub namespaces: Option<KubernetesNamespaceDiscovery>,
    pub selectors: Vec<KubernetesSelectorConfig>,
    pub basic_auth: Option<BasicAuthConfig>,
    pub bearer_token: Option<String>,
    pub bearer_token_file: Option<PathBuf>,
    pub tls_config: Option<TlsConfig>,
}

/// Consul service discovery configuration (`consul_sd_configs`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ConsulSdConfig {
    pub server: String,
    pub token: Option<String>,
    pub datacenter: Option<String>,
    pub namespace: Option<String>,
    pub scheme: String,
    pub services: Vec<String>,
    pub tags: Vec<String>,
    pub node_meta: BTreeMap<String, String>,
    #[serde(with = "duration_serde")]
    pub refresh_interval: Duration,
    pub basic_auth: Option<BasicAuthConfig>,
    pub tls_config: Option<TlsConfig>,
}

impl Default for ConsulSdConfig {
    fn default() -> Self {
        Self {
            server: "localhost:8500".to_owned(),
            token: None,
            datacenter: None,
            namespace: None,
            scheme: default_scheme(),
            services: Vec::new(),
            tags: Vec::new(),
            node_meta: BTreeMap::new(),
            refresh_interval: default_consul_refresh(),
            basic_auth: None,
            tls_config: None,
        }
    }
}

/// Supported Prometheus + VictoriaMetrics relabel actions (all 15 actions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RelabelAction {
    #[default]
    Replace,
    Keep,
    Drop,
    #[serde(alias = "hash_mod")]
    Hashmod,
    #[serde(alias = "label_map")]
    Labelmap,
    #[serde(alias = "label_drop")]
    Labeldrop,
    #[serde(alias = "label_keep")]
    Labelkeep,
    Lowercase,
    Uppercase,
    #[serde(alias = "keep_equal")]
    Keepequal,
    #[serde(alias = "drop_equal")]
    Dropequal,
    KeepMetrics,
    DropMetrics,
    KeepIfEqual,
    DropIfEqual,
}

/// A single Prometheus / VM relabeling rule.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RelabelConfig {
    pub source_labels: Vec<String>,
    pub separator: String,
    pub target_label: String,
    #[serde(
        default = "default_relabel_regex",
        deserialize_with = "deserialize_regex_string_or_list"
    )]
    pub regex: String,
    pub modulus: u64,
    pub replacement: String,
    pub action: RelabelAction,
}

impl Default for RelabelConfig {
    fn default() -> Self {
        Self {
            source_labels: Vec::new(),
            separator: default_relabel_separator(),
            target_label: String::new(),
            regex: default_relabel_regex(),
            modulus: 0,
            replacement: default_relabel_replacement(),
            action: RelabelAction::Replace,
        }
    }
}

fn deserialize_regex_string_or_list<'de, D>(
    deserializer: D,
) -> std::result::Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    match OneOrMany::deserialize(deserializer)? {
        OneOrMany::One(s) => Ok(s),
        OneOrMany::Many(xs) => Ok(xs.join("|")),
    }
}

/// Remote Write wire protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum RemoteWriteProtocol {
    #[default]
    #[serde(alias = "V1", alias = "1", alias = "0.1.0")]
    V1,
    #[serde(alias = "V2", alias = "2", alias = "2.0.0")]
    V2,
    #[serde(alias = "Auto")]
    Auto,
}

impl fmt::Display for RemoteWriteProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::V1 => f.write_str("v1"),
            Self::V2 => f.write_str("v2"),
            Self::Auto => f.write_str("auto"),
        }
    }
}

/// Remote Write payload compression algorithm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    #[serde(alias = "Snappy")]
    Snappy,
    #[serde(alias = "Zstd")]
    Zstd,
}

impl fmt::Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Snappy => f.write_str("snappy"),
            Self::Zstd => f.write_str("zstd"),
        }
    }
}

/// Remote Write destination target configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RemoteWriteConfig {
    pub url: String,
    pub name: Option<String>,
    pub protocol: RemoteWriteProtocol,
    pub compression: Option<Compression>,
    #[serde(with = "duration_serde")]
    pub remote_timeout: Duration,
    #[serde(with = "duration_serde")]
    pub flush_interval: Duration,
    pub max_block_samples: usize,
    #[serde(with = "byte_size_serde")]
    pub max_block_bytes: u64,
    pub queues: usize,
    pub max_inmemory_blocks: usize,
    #[serde(with = "byte_size_serde")]
    pub max_disk_usage: u64,
    pub drop_on_full: bool,
    #[serde(default, with = "opt_byte_size_serde")]
    pub rate_limit_bytes_per_sec: Option<u64>,
    pub headers: BTreeMap<String, String>,
    pub tenant_label: Option<String>,
    pub basic_auth: Option<BasicAuthConfig>,
    pub bearer_token: Option<String>,
    pub bearer_token_file: Option<PathBuf>,
    pub tls_config: Option<TlsConfig>,
    #[serde(default, alias = "url_relabel_configs")]
    pub write_relabel_configs: Vec<RelabelConfig>,
    pub send_exemplars: bool,
    pub send_native_histograms: bool,
    pub send_metadata: bool,
}

impl Default for RemoteWriteConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            name: None,
            protocol: RemoteWriteProtocol::V1,
            compression: None,
            remote_timeout: default_remote_timeout(),
            flush_interval: default_flush_interval(),
            max_block_samples: default_max_block_samples(),
            max_block_bytes: default_max_block_bytes(),
            queues: default_rw_queues(),
            max_inmemory_blocks: default_max_inmemory_blocks(),
            max_disk_usage: default_max_disk_usage(),
            drop_on_full: default_true(),
            rate_limit_bytes_per_sec: None,
            headers: BTreeMap::new(),
            tenant_label: None,
            basic_auth: None,
            bearer_token: None,
            bearer_token_file: None,
            tls_config: None,
            write_relabel_configs: Vec::new(),
            send_exemplars: default_true(),
            send_native_histograms: default_true(),
            send_metadata: default_true(),
        }
    }
}

impl RemoteWriteConfig {
    /// Returns the effective compression algorithm: explicit setting, or `Zstd` for V2 and `Snappy` for V1/Auto.
    #[inline]
    pub fn effective_compression(&self) -> Compression {
        match (self.compression, self.protocol) {
            (Some(c), _) => c,
            (None, RemoteWriteProtocol::V2) => Compression::Zstd,
            (None, RemoteWriteProtocol::V1 | RemoteWriteProtocol::Auto) => Compression::Snappy,
        }
    }
}

/// Supported edge stream aggregation output functions.
#[derive(Debug, Clone, PartialEq)]
pub enum StreamAggrOutput {
    SumSamples,
    Avg,
    Min,
    Max,
    CountSamples,
    CountSeries,
    Increase,
    Total,
    Quantiles(Vec<f64>),
}

impl StreamAggrOutput {
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        match s {
            "sum_samples" => Ok(Self::SumSamples),
            "avg" => Ok(Self::Avg),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "count_samples" => Ok(Self::CountSamples),
            "count_series" => Ok(Self::CountSeries),
            "increase" => Ok(Self::Increase),
            "total" => Ok(Self::Total),
            _ => {
                let inner = s
                    .strip_prefix("quantiles(")
                    .or_else(|| s.strip_prefix("quantile("))
                    .and_then(|rest| rest.strip_suffix(')'))
                    .with_context(|| format!("unknown stream_aggr output {raw:?}"))?;
                let mut phis = Vec::new();
                for part in inner.split(',') {
                    let p = part.trim();
                    if p.is_empty() {
                        continue;
                    }
                    let phi: f64 = p
                        .parse()
                        .with_context(|| format!("invalid quantile {p:?} in {raw:?}"))?;
                    ensure!(
                        phi.is_finite() && (0.0..=1.0).contains(&phi),
                        "quantile {phi} must be within [0.0, 1.0]"
                    );
                    phis.push(phi);
                }
                ensure!(
                    !phis.is_empty(),
                    "quantiles() requires at least one phi value in {raw:?}"
                );
                Ok(Self::Quantiles(phis))
            }
        }
    }

    pub fn suffix(&self) -> &'static str {
        match self {
            Self::SumSamples => "sum_samples",
            Self::Avg => "avg",
            Self::Min => "min",
            Self::Max => "max",
            Self::CountSamples => "count_samples",
            Self::CountSeries => "count_series",
            Self::Increase => "increase",
            Self::Total => "total",
            Self::Quantiles(_) => "quantiles",
        }
    }
}

impl fmt::Display for StreamAggrOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Quantiles(phis) => {
                f.write_str("quantiles(")?;
                for (i, p) in phis.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{p}")?;
                }
                f.write_str(")")
            }
            other => f.write_str(other.suffix()),
        }
    }
}

impl Serialize for StreamAggrOutput {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for StreamAggrOutput {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Edge stream aggregation rule configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StreamAggrConfig {
    #[serde(default, alias = "match")]
    pub match_expr: String,
    #[serde(with = "duration_serde")]
    pub interval: Duration,
    pub by: Vec<String>,
    pub without: Vec<String>,
    pub outputs: Vec<StreamAggrOutput>,
    pub drop_input: bool,
    pub keep_metric_names: bool,
}

impl Default for StreamAggrConfig {
    fn default() -> Self {
        Self {
            match_expr: String::new(),
            interval: default_stream_aggr_interval(),
            by: Vec::new(),
            without: Vec::new(),
            outputs: Vec::new(),
            drop_input: false,
            keep_metric_names: false,
        }
    }
}

/// Edge cardinality isolation thresholds.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AgentCardinalityConfig {
    pub max_series_per_metric: usize,
    pub max_values_per_label: usize,
}

impl AgentConfig {
    /// Parse an `AgentConfig` from a YAML string and validate it.
    pub fn from_yaml_str(yaml: &str) -> Result<Self> {
        ensure!(
            yaml.len() as u64 <= MAX_CONFIG_FILE_BYTES,
            "config exceeds maximum size of {} bytes",
            MAX_CONFIG_FILE_BYTES
        );
        let cfg: Self = serde_yaml_ng::from_str(yaml).context("invalid YAML configuration")?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Load and validate an `AgentConfig` from a YAML file on disk (bounded read).
    pub fn from_file(path: &Path) -> Result<Self> {
        let meta = std::fs::metadata(path)
            .with_context(|| format!("failed to stat config file {}", path.display()))?;
        ensure!(
            meta.len() <= MAX_CONFIG_FILE_BYTES,
            "config file {} exceeds {} bytes",
            path.display(),
            MAX_CONFIG_FILE_BYTES
        );
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;
        Self::from_yaml_str(&raw)
    }

    /// Strictly validate all config fields, URLs, limits, sharding bounds, and regexes.
    pub fn validate(&self) -> Result<()> {
        zm_core::io_uring::IoEngine::from_str(&self.io_engine)
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        let spool_str = self.spool_dir.to_string_lossy();
        ensure!(!spool_str.is_empty(), "spool_dir must not be empty");
        ensure_no_control_chars(&spool_str, "spool_dir")?;

        if let Some(ref lvl) = self.log_level {
            ensure_no_control_chars(lvl, "log_level")?;
        }
        if let Some(ref tok) = self.admin_bearer_token {
            ensure_no_control_chars(tok, "admin_bearer_token")?;
        }

        ensure!(
            !self.global.scrape_interval.is_zero(),
            "global.scrape_interval must be > 0"
        );
        ensure!(
            !self.global.scrape_timeout.is_zero(),
            "global.scrape_timeout must be > 0"
        );
        ensure!(
            self.global.scrape_timeout <= self.global.scrape_interval,
            "global.scrape_timeout ({:?}) must be <= global.scrape_interval ({:?})",
            self.global.scrape_timeout,
            self.global.scrape_interval
        );
        for (k, v) in &self.global.external_labels {
            ensure!(!k.is_empty(), "global.external_labels contains empty key");
            ensure_no_control_chars(k, "global.external_labels key")?;
            ensure_no_control_chars(v, "global.external_labels value")?;
        }

        ensure!(
            self.cluster.members_count >= 1,
            "cluster.members_count must be >= 1"
        );
        ensure!(
            self.cluster.replication_factor >= 1
                && self.cluster.replication_factor <= self.cluster.members_count,
            "cluster.replication_factor ({}) must be in 1..={}",
            self.cluster.replication_factor,
            self.cluster.members_count
        );
        if let Some(member_num) = self.cluster.member_num {
            ensure!(
                member_num < self.cluster.members_count,
                "cluster.member_num ({member_num}) must be < cluster.members_count ({})",
                self.cluster.members_count
            );
        }

        let mut job_names = HashSet::with_capacity(self.scrape_configs.len());
        for (idx, sc) in self.scrape_configs.iter().enumerate() {
            validate_scrape_config(idx, sc, &self.global, &mut job_names)?;
        }

        for (idx, rw) in self.remote_write.iter().enumerate() {
            validate_remote_write_config(idx, rw)?;
        }

        for (idx, sa) in self.stream_aggr.iter().enumerate() {
            validate_stream_aggr_config(idx, sa)?;
        }

        if let Some(dedup) = self.dedup_min_scrape_interval {
            ensure!(
                !dedup.is_zero(),
                "dedup_min_scrape_interval must be > 0 when set"
            );
        }

        Ok(())
    }

    /// Render the configuration as pretty-printed JSON with ALL secrets, credentials, and key paths redacted.
    pub fn sanitized_json(&self) -> Result<String> {
        let val = self.sanitized_value()?;
        serde_json::to_string_pretty(&val).context("failed to serialize sanitized config")
    }

    /// Return a `serde_json::Value` copy of the config with all sensitive fields redacted.
    pub fn sanitized_value(&self) -> Result<serde_json::Value> {
        let mut copy = self.clone();
        if copy.admin_bearer_token.is_some() {
            copy.admin_bearer_token = Some(REDACTED.to_owned());
        }
        if copy.auth_token_file.is_some() {
            copy.auth_token_file = Some(PathBuf::from(REDACTED));
        }
        for sc in &mut copy.scrape_configs {
            redact_auth(
                &mut sc.basic_auth,
                &mut sc.bearer_token,
                &mut sc.bearer_token_file,
                &mut sc.tls_config,
            );
            for hsd in &mut sc.http_sd_configs {
                hsd.url = sanitize_url(&hsd.url);
                redact_auth(
                    &mut hsd.basic_auth,
                    &mut hsd.bearer_token,
                    &mut hsd.bearer_token_file,
                    &mut hsd.tls_config,
                );
            }
            for ksd in &mut sc.kubernetes_sd_configs {
                if let Some(ref mut api) = ksd.api_server {
                    *api = sanitize_url(api);
                }
                if ksd.kubeconfig_file.is_some() {
                    ksd.kubeconfig_file = Some(PathBuf::from(REDACTED));
                }
                redact_auth(
                    &mut ksd.basic_auth,
                    &mut ksd.bearer_token,
                    &mut ksd.bearer_token_file,
                    &mut ksd.tls_config,
                );
            }
            for csd in &mut sc.consul_sd_configs {
                if csd.token.is_some() {
                    csd.token = Some(REDACTED.to_owned());
                }
                redact_auth(
                    &mut csd.basic_auth,
                    &mut None,
                    &mut None,
                    &mut csd.tls_config,
                );
            }
        }
        for rw in &mut copy.remote_write {
            rw.url = sanitize_url(&rw.url);
            redact_auth(
                &mut rw.basic_auth,
                &mut rw.bearer_token,
                &mut rw.bearer_token_file,
                &mut rw.tls_config,
            );
            for (k, v) in &mut rw.headers {
                if is_sensitive_header(k) {
                    *v = REDACTED.to_owned();
                }
            }
        }
        serde_json::to_value(copy).context("failed to convert sanitized config to JSON")
    }
}

fn validate_scrape_config(
    idx: usize,
    sc: &ScrapeConfig,
    global: &GlobalConfig,
    job_names: &mut HashSet<String>,
) -> Result<()> {
    let ctx = format!("scrape_configs[{idx}]");
    ensure!(!sc.job_name.is_empty(), "{ctx}.job_name must not be empty");
    ensure_no_control_chars(&sc.job_name, &format!("{ctx}.job_name"))?;
    ensure!(
        job_names.insert(sc.job_name.clone()),
        "{ctx}: duplicate job_name {:?}",
        sc.job_name
    );

    let interval = sc.scrape_interval.unwrap_or(global.scrape_interval);
    let timeout = sc.scrape_timeout.unwrap_or(global.scrape_timeout);
    ensure!(!interval.is_zero(), "{ctx}.scrape_interval must be > 0");
    ensure!(!timeout.is_zero(), "{ctx}.scrape_timeout must be > 0");
    ensure!(
        timeout <= interval,
        "{ctx}.scrape_timeout ({timeout:?}) must be <= scrape_interval ({interval:?})"
    );

    ensure!(
        sc.scheme == "http" || sc.scheme == "https",
        "{ctx}.scheme must be 'http' or 'https', got {:?}",
        sc.scheme
    );
    ensure!(
        sc.metrics_path.starts_with('/'),
        "{ctx}.metrics_path must start with '/'"
    );
    ensure_no_control_chars(&sc.metrics_path, &format!("{ctx}.metrics_path"))?;

    validate_auth_and_tls(
        &ctx,
        sc.basic_auth.as_ref(),
        sc.bearer_token.as_deref(),
        sc.bearer_token_file.as_deref(),
        sc.tls_config.as_ref(),
    )?;

    for (i, st) in sc.static_configs.iter().enumerate() {
        for target in &st.targets {
            ensure!(
                !target.trim().is_empty(),
                "{ctx}.static_configs[{i}] contains empty target"
            );
            ensure_no_control_chars(target, &format!("{ctx}.static_configs[{i}].target"))?;
        }
        for (k, v) in &st.labels {
            ensure_no_control_chars(k, &format!("{ctx}.static_configs[{i}].labels key"))?;
            ensure_no_control_chars(v, &format!("{ctx}.static_configs[{i}].labels value"))?;
        }
    }

    for (i, fsd) in sc.file_sd_configs.iter().enumerate() {
        ensure!(
            !fsd.files.is_empty(),
            "{ctx}.file_sd_configs[{i}].files must not be empty"
        );
        ensure!(
            !fsd.refresh_interval.is_zero(),
            "{ctx}.file_sd_configs[{i}].refresh_interval must be > 0"
        );
        for f in &fsd.files {
            ensure_no_control_chars(f, &format!("{ctx}.file_sd_configs[{i}].files"))?;
        }
    }

    for (i, hsd) in sc.http_sd_configs.iter().enumerate() {
        validate_http_url(&hsd.url, &format!("{ctx}.http_sd_configs[{i}].url"))?;
        ensure!(
            !hsd.refresh_interval.is_zero(),
            "{ctx}.http_sd_configs[{i}].refresh_interval must be > 0"
        );
        validate_auth_and_tls(
            &format!("{ctx}.http_sd_configs[{i}]"),
            hsd.basic_auth.as_ref(),
            hsd.bearer_token.as_deref(),
            hsd.bearer_token_file.as_deref(),
            hsd.tls_config.as_ref(),
        )?;
    }

    for (i, dsd) in sc.dns_sd_configs.iter().enumerate() {
        ensure!(
            !dsd.names.is_empty(),
            "{ctx}.dns_sd_configs[{i}].names must not be empty"
        );
        ensure!(
            !dsd.refresh_interval.is_zero(),
            "{ctx}.dns_sd_configs[{i}].refresh_interval must be > 0"
        );
        let rt = dsd.record_type.to_ascii_uppercase();
        ensure!(
            matches!(rt.as_str(), "A" | "AAAA" | "SRV" | "MX" | "NS"),
            "{ctx}.dns_sd_configs[{i}].type {:?} unsupported",
            dsd.record_type
        );
        if matches!(rt.as_str(), "A" | "AAAA") {
            ensure!(
                dsd.port.is_some(),
                "{ctx}.dns_sd_configs[{i}].port is required for A/AAAA records"
            );
        }
    }

    for (i, ksd) in sc.kubernetes_sd_configs.iter().enumerate() {
        if let Some(ref api) = ksd.api_server {
            validate_http_url(api, &format!("{ctx}.kubernetes_sd_configs[{i}].api_server"))?;
        }
        validate_auth_and_tls(
            &format!("{ctx}.kubernetes_sd_configs[{i}]"),
            ksd.basic_auth.as_ref(),
            ksd.bearer_token.as_deref(),
            ksd.bearer_token_file.as_deref(),
            ksd.tls_config.as_ref(),
        )?;
    }

    for (i, csd) in sc.consul_sd_configs.iter().enumerate() {
        ensure!(
            !csd.server.trim().is_empty(),
            "{ctx}.consul_sd_configs[{i}].server must not be empty"
        );
        ensure_no_control_chars(&csd.server, &format!("{ctx}.consul_sd_configs[{i}].server"))?;
        ensure!(
            csd.scheme == "http" || csd.scheme == "https",
            "{ctx}.consul_sd_configs[{i}].scheme must be 'http' or 'https'"
        );
        ensure!(
            !csd.refresh_interval.is_zero(),
            "{ctx}.consul_sd_configs[{i}].refresh_interval must be > 0"
        );
        validate_auth_and_tls(
            &format!("{ctx}.consul_sd_configs[{i}]"),
            csd.basic_auth.as_ref(),
            None,
            None,
            csd.tls_config.as_ref(),
        )?;
    }

    CompiledRelabelConfig::compile(&sc.relabel_configs)
        .with_context(|| format!("{ctx}.relabel_configs"))?;
    CompiledRelabelConfig::compile(&sc.metric_relabel_configs)
        .with_context(|| format!("{ctx}.metric_relabel_configs"))?;
    Ok(())
}

fn validate_remote_write_config(idx: usize, rw: &RemoteWriteConfig) -> Result<()> {
    let ctx = format!("remote_write[{idx}]");
    validate_http_url(&rw.url, &format!("{ctx}.url"))?;
    ensure!(
        !rw.remote_timeout.is_zero(),
        "{ctx}.remote_timeout must be > 0"
    );
    ensure!(
        !rw.flush_interval.is_zero(),
        "{ctx}.flush_interval must be > 0"
    );
    ensure!(
        rw.max_block_samples >= 1,
        "{ctx}.max_block_samples must be >= 1"
    );
    ensure!(
        rw.max_block_bytes >= 1024,
        "{ctx}.max_block_bytes must be >= 1024"
    );
    ensure!(
        (1..=1024).contains(&rw.queues),
        "{ctx}.queues ({}) must be in 1..=1024",
        rw.queues
    );
    ensure!(
        rw.max_inmemory_blocks >= 1,
        "{ctx}.max_inmemory_blocks must be >= 1"
    );
    for (k, v) in &rw.headers {
        ensure!(!k.is_empty(), "{ctx}.headers contains empty header name");
        ensure_no_control_chars(k, &format!("{ctx}.headers key"))?;
        ensure_no_control_chars(v, &format!("{ctx}.headers value"))?;
    }
    if let Some(ref tl) = rw.tenant_label {
        ensure!(!tl.is_empty(), "{ctx}.tenant_label must not be empty");
        ensure_no_control_chars(tl, &format!("{ctx}.tenant_label"))?;
    }
    validate_auth_and_tls(
        &ctx,
        rw.basic_auth.as_ref(),
        rw.bearer_token.as_deref(),
        rw.bearer_token_file.as_deref(),
        rw.tls_config.as_ref(),
    )?;
    CompiledRelabelConfig::compile(&rw.write_relabel_configs)
        .with_context(|| format!("{ctx}.write_relabel_configs"))?;
    Ok(())
}

fn validate_stream_aggr_config(idx: usize, sa: &StreamAggrConfig) -> Result<()> {
    let ctx = format!("stream_aggr[{idx}]");
    ensure!(!sa.interval.is_zero(), "{ctx}.interval must be > 0");
    ensure!(!sa.outputs.is_empty(), "{ctx}.outputs must not be empty");
    ensure!(
        sa.by.is_empty() || sa.without.is_empty(),
        "{ctx}: cannot set both `by` and `without`"
    );
    for out in &sa.outputs {
        if let StreamAggrOutput::Quantiles(phis) = out {
            ensure!(!phis.is_empty(), "{ctx}: quantiles list must not be empty");
            for &phi in phis {
                ensure!(
                    phi.is_finite() && (0.0..=1.0).contains(&phi),
                    "{ctx}: quantile {phi} must be within [0.0, 1.0]"
                );
            }
        }
    }
    crate::stream_aggr::validate_match_expr(&sa.match_expr)
        .with_context(|| format!("{ctx}.match_expr"))?;
    Ok(())
}

fn validate_auth_and_tls(
    ctx: &str,
    basic_auth: Option<&BasicAuthConfig>,
    bearer_token: Option<&str>,
    bearer_token_file: Option<&Path>,
    tls: Option<&TlsConfig>,
) -> Result<()> {
    ensure!(
        !(bearer_token.is_some() && bearer_token_file.is_some()),
        "{ctx}: cannot set both bearer_token and bearer_token_file"
    );
    if let Some(tok) = bearer_token {
        ensure_no_control_chars(tok, &format!("{ctx}.bearer_token"))?;
    }
    if let Some(ba) = basic_auth {
        ensure!(
            !(ba.password.is_some() && ba.password_file.is_some()),
            "{ctx}.basic_auth: cannot set both password and password_file"
        );
        ensure!(
            !(!ba.username.is_empty() && ba.username_file.is_some()),
            "{ctx}.basic_auth: cannot set both username and username_file"
        );
        ensure_no_control_chars(&ba.username, &format!("{ctx}.basic_auth.username"))?;
        if let Some(ref p) = ba.password {
            ensure_no_control_chars(p, &format!("{ctx}.basic_auth.password"))?;
        }
    }
    if let Some(t) = tls {
        ensure!(
            t.cert_file.is_some() == t.key_file.is_some(),
            "{ctx}.tls_config: cert_file and key_file must both be set or both omitted"
        );
        if let Some(ref sn) = t.server_name {
            ensure_no_control_chars(sn, &format!("{ctx}.tls_config.server_name"))?;
        }
        if let Some(ref mv) = t.min_version {
            let norm = mv.trim().to_ascii_uppercase();
            ensure!(
                matches!(norm.as_str(), "TLS12" | "TLS1.2" | "TLS13" | "TLS1.3"),
                "{ctx}.tls_config.min_version {:?} unsupported (expected TLS12 or TLS13)",
                mv
            );
        }
    }
    Ok(())
}

/// Validate an HTTP/HTTPS URL cleanly without leaking credentials in error strings.
pub fn validate_http_url(raw: &str, field: &str) -> Result<Url> {
    ensure!(!raw.trim().is_empty(), "{field} must not be empty");
    ensure_no_control_chars(raw, field)?;
    let parsed = Url::parse(raw)
        .map_err(|_| anyhow::anyhow!("{field} is not a valid URL ({})", sanitize_url(raw)))?;
    ensure!(
        parsed.scheme() == "http" || parsed.scheme() == "https",
        "{field} must use http or https scheme"
    );
    ensure!(
        parsed.host_str().is_some(),
        "{field} must include a hostname"
    );
    Ok(parsed)
}

/// Strip userinfo (`user:pass@`) and query secret parameters from a URL for safe logging/status display.
pub fn sanitize_url(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(mut u) => {
            if !u.username().is_empty() || u.password().is_some() {
                let _ = u.set_username("***");
                let _ = u.set_password(Some("***"));
            }
            if u.query().is_some() {
                let redacted_pairs: Vec<(String, String)> = u
                    .query_pairs()
                    .map(|(k, v)| {
                        if is_sensitive_header(&k) {
                            (k.into_owned(), REDACTED.to_owned())
                        } else {
                            (k.into_owned(), v.into_owned())
                        }
                    })
                    .collect();
                u.query_pairs_mut().clear().extend_pairs(redacted_pairs);
            }
            u.to_string()
        }
        Err(_) => "<invalid-url>".to_owned(),
    }
}

fn is_sensitive_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.contains("auth")
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("passwd")
        || lower.contains("key")
        || lower.contains("cookie")
}

fn redact_auth(
    basic_auth: &mut Option<BasicAuthConfig>,
    bearer_token: &mut Option<String>,
    bearer_token_file: &mut Option<PathBuf>,
    tls: &mut Option<TlsConfig>,
) {
    if let Some(ba) = basic_auth {
        if ba.password.is_some() {
            ba.password = Some(REDACTED.to_owned());
        }
        if ba.password_file.is_some() {
            ba.password_file = Some(PathBuf::from(REDACTED));
        }
        if ba.username_file.is_some() {
            ba.username_file = Some(PathBuf::from(REDACTED));
        }
    }
    if bearer_token.is_some() {
        *bearer_token = Some(REDACTED.to_owned());
    }
    if bearer_token_file.is_some() {
        *bearer_token_file = Some(PathBuf::from(REDACTED));
    }
    if let Some(t) = tls {
        if t.key_file.is_some() {
            t.key_file = Some(PathBuf::from(REDACTED));
        }
        if t.cert_file.is_some() {
            t.cert_file = Some(PathBuf::from(REDACTED));
        }
        if t.ca_file.is_some() {
            t.ca_file = Some(PathBuf::from(REDACTED));
        }
    }
}

pub(crate) fn ensure_no_control_chars(s: &str, field: &str) -> Result<()> {
    if s.chars().any(|c| c.is_control()) {
        bail!("{field} must not contain control characters (CR/LF/NUL)");
    }
    Ok(())
}

/// Parse human-readable byte sizes such as `"4MiB"`, `"1GiB"`, `"512KB"`, `"10M"`, `"1048576"`.
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let s = raw.trim();
    ensure!(!s.is_empty(), "empty byte size");
    if let Ok(n) = s.parse::<u64>() {
        return Ok(n);
    }
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .with_context(|| format!("invalid byte size {raw:?}"))?;
    let (num_str, unit_raw) = s.split_at(split);
    let num: u64 = num_str
        .parse()
        .with_context(|| format!("invalid numeric value in byte size {raw:?}"))?;
    let mult: u64 = match unit_raw.trim().to_ascii_lowercase().as_str() {
        "b" => 1,
        "k" | "kb" => 1_000,
        "ki" | "kib" => 1_024,
        "m" | "mb" => 1_000_000,
        "mi" | "mib" => 1_024 * 1_024,
        "g" | "gb" => 1_000_000_000,
        "gi" | "gib" => 1_024 * 1_024 * 1_024,
        "t" | "tb" => 1_000_000_000_000,
        "ti" | "tib" => 1_024u64.pow(4),
        other => bail!("unknown byte size unit {other:?} in {raw:?}"),
    };
    num.checked_mul(mult)
        .with_context(|| format!("byte size overflow in {raw:?}"))
}

/// Parse Prometheus/humantime duration string (supports `ms`, `s`, `m`, `h`, `d`, `w`, `y`).
pub fn parse_duration_str(raw: &str) -> Result<Duration> {
    let s = raw.trim();
    ensure!(!s.is_empty(), "empty duration");
    humantime::parse_duration(s).with_context(|| format!("invalid duration {raw:?}"))
}

mod duration_serde {
    use super::*;
    use serde::de;

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&humantime::format_duration(*d).to_string())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Duration, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawDur {
            Str(String),
            Secs(u64),
        }
        match RawDur::deserialize(d)? {
            RawDur::Str(s) => parse_duration_str(&s).map_err(de::Error::custom),
            RawDur::Secs(n) => Ok(Duration::from_secs(n)),
        }
    }
}

mod opt_duration_serde {
    use super::*;
    use serde::de;

    pub fn serialize<S: Serializer>(
        d: &Option<Duration>,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match d {
            Some(dur) => s.serialize_some(&humantime::format_duration(*dur).to_string()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<Option<Duration>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawOptDur {
            Str(String),
            Secs(u64),
        }
        match Option::<RawOptDur>::deserialize(d)? {
            None => Ok(None),
            Some(RawOptDur::Str(s)) if s.trim().is_empty() => Ok(None),
            Some(RawOptDur::Str(s)) => parse_duration_str(&s).map(Some).map_err(de::Error::custom),
            Some(RawOptDur::Secs(n)) => Ok(Some(Duration::from_secs(n))),
        }
    }
}

mod byte_size_serde {
    use super::*;
    use serde::de;

    pub fn serialize<S: Serializer>(v: &u64, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_u64(*v)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<u64, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawSize {
            Num(u64),
            Str(String),
        }
        match RawSize::deserialize(d)? {
            RawSize::Num(n) => Ok(n),
            RawSize::Str(s) => parse_byte_size(&s).map_err(de::Error::custom),
        }
    }
}

mod opt_byte_size_serde {
    use super::*;
    use serde::de;

    pub fn serialize<S: Serializer>(v: &Option<u64>, s: S) -> std::result::Result<S::Ok, S::Error> {
        match v {
            Some(n) => s.serialize_some(n),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<Option<u64>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum RawSize {
            Num(u64),
            Str(String),
        }
        match Option::<RawSize>::deserialize(d)? {
            None => Ok(None),
            Some(RawSize::Num(n)) => Ok(Some(n)),
            Some(RawSize::Str(s)) if s.trim().is_empty() => Ok(None),
            Some(RawSize::Str(s)) => parse_byte_size(&s).map(Some).map_err(de::Error::custom),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_prometheus_compatible_yaml_and_redacts_secrets() {
        let yaml = r#"
http_addr: "127.0.0.1:8429"
grpc_addr: "127.0.0.1:4317"
spool_dir: "/tmp/zeroagent-spool"
io_engine: "auto"
admin_bearer_token: "super-secret-reload-token"
global:
  scrape_interval: 15s
  scrape_timeout: 10s
  external_labels:
    cluster: prod-a
cluster:
  members_count: 3
  member_num: 1
  replication_factor: 2
scrape_configs:
  - job_name: node
    static_configs:
      - targets: ["127.0.0.1:9100"]
    bearer_token: "scrape-secret-tok"
    relabel_configs:
      - source_labels: [__address__]
        target_label: instance
remote_write:
  - url: "https://alice:topsecret@zm.example.com/api/v1/write?api_key=leakme"
    protocol: v2
    max_disk_usage: 512MiB
    max_block_bytes: 4MiB
    tenant_label: tenant
    headers:
      Authorization: "Bearer header-secret"
      X-Custom: "ok"
    tls_config:
      ca_file: "/etc/certs/ca.pem"
      cert_file: "/etc/certs/client.crt"
      key_file: "/etc/certs/client.key"
    url_relabel_configs:
      - action: drop_metrics
        regex: ["go_gc_duration_seconds", "go_info"]
stream_aggr:
  - match: "http_requests_.*"
    interval: 30s
    by: [job, status]
    outputs: [sum_samples, avg, "quantiles(0.5, 0.95)"]
    drop_input: true
dedup_min_scrape_interval: 15s
cardinality:
  max_series_per_metric: 10000
  max_values_per_label: 5000
"#;
        let cfg = AgentConfig::from_yaml_str(yaml).expect("valid config");
        assert_eq!(cfg.remote_write[0].protocol, RemoteWriteProtocol::V2);
        assert_eq!(
            cfg.remote_write[0].effective_compression(),
            Compression::Zstd
        );
        assert_eq!(cfg.remote_write[0].max_disk_usage, 512 * 1024 * 1024);
        assert_eq!(cfg.remote_write[0].write_relabel_configs.len(), 1);
        assert_eq!(
            cfg.remote_write[0].write_relabel_configs[0].regex,
            "go_gc_duration_seconds|go_info"
        );
        assert_eq!(cfg.stream_aggr[0].outputs.len(), 3);

        let sanitized = cfg.sanitized_json().expect("sanitize");
        for leaked in [
            "super-secret-reload-token",
            "scrape-secret-tok",
            "topsecret",
            "leakme",
            "header-secret",
            "/etc/certs/client.key",
            "/etc/certs/ca.pem",
        ] {
            assert!(
                !sanitized.contains(leaked),
                "secret {leaked:?} leaked in sanitized_json: {sanitized}"
            );
        }
        assert!(sanitized.contains("X-Custom"));
    }

    #[test]
    fn validates_sharding_and_pod_name_parsing() {
        let c = ClusterConfig {
            members_count: 3,
            member_num: None,
            replication_factor: 2,
        };
        assert_eq!(c.resolve_member_num(Some("zeroagent-2")).unwrap(), 2);
        assert!(c.resolve_member_num(Some("zeroagent-3")).is_err());
        assert!(c.resolve_member_num(Some("zeroagent")).is_err());
        assert!(c.resolve_member_num(None).is_err());
    }

    #[test]
    fn rejects_invalid_configs() {
        // Timeout > interval
        let bad = "global:\n  scrape_interval: 5s\n  scrape_timeout: 10s\n";
        assert!(AgentConfig::from_yaml_str(bad).is_err());

        // Bad remote_write scheme
        let bad_rw = "remote_write:\n  - url: ftp://example.com/write\n";
        assert!(AgentConfig::from_yaml_str(bad_rw).is_err());

        // Control chars in header
        let bad_hdr = "remote_write:\n  - url: http://127.0.0.1:8428/api/v1/write\n    headers:\n      X-Test: \"bad\\r\\nInjected: 1\"\n";
        assert!(AgentConfig::from_yaml_str(bad_hdr).is_err());

        // Both by and without in stream_aggr
        let bad_sa =
            "stream_aggr:\n  - interval: 10s\n    by: [a]\n    without: [b]\n    outputs: [avg]\n";
        assert!(AgentConfig::from_yaml_str(bad_sa).is_err());
    }
}

//! Unified Service Discovery subsystem supporting all 6 providers:
//! Static, File, HTTP, DNS, Kubernetes, and Consul, with incremental diff updates,
//! relabeling, consistent-hash sharding, live `/api/v1/service-discovery` snapshots,
//! and zero-downtime hot reload preserving dynamic provider targets across reloads.

pub mod consul;
pub mod dns;
pub mod file;
pub mod http;
pub mod kubernetes;
pub mod static_sd;

use crate::config::{AgentConfig, GlobalConfig, ScrapeConfig, parse_duration_str};
use crate::model::{
    Label, fingerprint, fingerprint_canonical, get_label, hash_pair_into, normalize_labels,
    set_label,
};
use crate::relabel::CompiledRelabelConfig;
use crate::scrape::sharding::TargetSharder;
use crate::stats::AgentStats;
use anyhow::Result;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use serde::ser::SerializeMap as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::Xxh3;

/// Maximum response / file size accepted by any SD provider (16 MiB).
pub const MAX_SD_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Wire JSON/YAML target group format shared by `file_sd` and `http_sd`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RawTargetGroup {
    pub targets: Vec<String>,
    pub labels: BTreeMap<String, String>,
}

/// Canonical target group produced by any of the 6 SD providers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetGroup {
    pub source: String,
    pub targets: Vec<String>,
    pub labels: BTreeMap<String, String>,
}

/// Compact discovered-labels representation sharing one `Arc<BTreeMap<String, String>>`
/// per `TargetGroup` plus a per-target `__address__` string. Serializes as a flat sorted
/// JSON object byte-identical to `BTreeMap<String, String>` while cutting 20k-target RSS by >10x.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedDiscoveredLabels {
    pub base: Arc<BTreeMap<String, String>>,
    pub address: Box<str>,
}

impl SharedDiscoveredLabels {
    pub fn from_map(mut map: BTreeMap<String, String>) -> Self {
        let address = map
            .remove("__address__")
            .unwrap_or_default()
            .into_boxed_str();
        Self {
            base: Arc::new(map),
            address,
        }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        if key == "__address__" {
            return (!self.address.is_empty()).then_some(&self.address);
        }
        self.base.get(key).map(String::as_str)
    }
}

impl Serialize for SharedDiscoveredLabels {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let has_addr = !self.address.is_empty();
        let len = self.base.len() + usize::from(has_addr);
        let mut map = serializer.serialize_map(Some(len))?;
        let mut addr_emitted = !has_addr;
        for (k, v) in self.base.iter() {
            if !addr_emitted && k.as_str() > "__address__" {
                map.serialize_entry("__address__", &*self.address)?;
                addr_emitted = true;
            }
            map.serialize_entry(k, v)?;
        }
        if !addr_emitted {
            map.serialize_entry("__address__", &*self.address)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for SharedDiscoveredLabels {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let map = BTreeMap::<String, String>::deserialize(deserializer)?;
        Ok(Self::from_map(map))
    }
}

/// A fully relabeled, shard-owned target ready for scheduled scraping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTarget {
    pub job_name: String,
    pub target_hash: u64,
    pub scrape_url: String,
    pub discovered_labels: SharedDiscoveredLabels,
    pub labels: Vec<Label>,
    pub scrape_interval: Duration,
    pub scrape_timeout: Duration,
}

/// Serializable active target view for `/api/v1/service-discovery`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveDiscoveryTarget {
    pub job_name: Arc<str>,
    pub scrape_url: String,
    pub discovered_labels: SharedDiscoveredLabels,
    pub labels: BTreeMap<String, String>,
}

/// Serializable dropped target view for `/api/v1/service-discovery`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedDiscoveryTarget {
    pub job_name: Arc<str>,
    pub discovered_labels: SharedDiscoveredLabels,
    pub reason: Cow<'static, str>,
}

/// Per-job discovery snapshot.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobDiscoverySnapshot {
    pub job_name: String,
    pub active_count: usize,
    pub dropped_count: usize,
    pub active_targets: Vec<ActiveDiscoveryTarget>,
    pub dropped_targets: Arc<Vec<DroppedDiscoveryTarget>>,
}

/// Global service discovery snapshot served by `/api/v1/service-discovery`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiscoverySnapshot {
    pub total_active: usize,
    pub total_dropped: usize,
    pub jobs: Vec<JobDiscoverySnapshot>,
}

/// Incremental diff emitted whenever a scrape job's resolved active target set changes.
#[derive(Debug, Clone)]
pub struct TargetDiff {
    pub job_name: String,
    pub added: Vec<DiscoveredTarget>,
    pub updated: Vec<DiscoveredTarget>,
    pub removed: Vec<u64>,
}

/// Evaluate raw [`TargetGroup`]s for a [`ScrapeConfig`] through `relabel_configs`,
/// Rendezvous [`TargetSharder`], `__*` meta-label extraction, and `target_limit`.
pub fn process_target_groups(
    job: &ScrapeConfig,
    global: &GlobalConfig,
    sharder: &TargetSharder,
    relabel: &CompiledRelabelConfig,
    groups: &[TargetGroup],
) -> (Vec<DiscoveredTarget>, Vec<DroppedDiscoveryTarget>) {
    let refs: Vec<&TargetGroup> = groups.iter().collect();
    process_target_group_refs(job, global, sharder, relabel, &refs)
}

fn process_target_group_refs(
    job: &ScrapeConfig,
    global: &GlobalConfig,
    sharder: &TargetSharder,
    relabel: &CompiledRelabelConfig,
    groups: &[&TargetGroup],
) -> (Vec<DiscoveredTarget>, Vec<DroppedDiscoveryTarget>) {
    let default_interval = job.scrape_interval.unwrap_or(global.scrape_interval);
    let default_timeout = job.scrape_timeout.unwrap_or(global.scrape_timeout);
    // Format `humantime` ONCE per refresh instead of 40,000 times!
    let default_interval_str = humantime::format_duration(default_interval).to_string();
    let default_timeout_str = humantime::format_duration(default_timeout).to_string();
    let job_name_arc: Arc<str> = Arc::from(job.job_name.as_str());
    let is_sharded =
        sharder.members_count() > 1 && sharder.replication_factor() < sharder.members_count();

    let mut active = Vec::new();
    let mut dropped = Vec::new();
    let mut seen_hashes = hashbrown::HashSet::new();
    let mut shard_key_buf = String::with_capacity(128);
    let mut url_buf = String::with_capacity(128);
    let mut labels_scratch: Vec<Label> = Vec::with_capacity(16);

    for group in groups {
        if group.targets.is_empty() {
            continue;
        }
        // Build shared per-group discovered label base ONCE per `TargetGroup`.
        let mut base_map = BTreeMap::new();
        for (k, v) in &group.labels {
            if !k.is_empty() && !v.is_empty() && k != "__address__" {
                base_map.insert(k.clone(), v.clone());
            }
        }
        base_map
            .entry("job".to_owned())
            .or_insert_with(|| job.job_name.clone());
        base_map
            .entry("__scheme__".to_owned())
            .or_insert_with(|| job.scheme.clone());
        base_map
            .entry("__metrics_path__".to_owned())
            .or_insert_with(|| job.metrics_path.clone());
        base_map
            .entry("__scrape_interval__".to_owned())
            .or_insert_with(|| default_interval_str.clone());
        base_map
            .entry("__scrape_timeout__".to_owned())
            .or_insert_with(|| default_timeout_str.clone());
        for (pk, pvals) in &job.params {
            if let Some(first) = pvals.first() {
                base_map
                    .entry(format!("__param_{pk}"))
                    .or_insert_with(|| first.clone());
            }
        }
        let base_arc = Arc::new(base_map);

        if relabel.is_empty() {
            // Fast path: no relabel rules — compute group-invariant scheme, path, interval,
            // timeout, params, and exported base labels ONCE per `TargetGroup`!
            let scheme = base_arc
                .get("__scheme__")
                .map(String::as_str)
                .unwrap_or(&job.scheme);
            let scheme_valid = scheme == "http" || scheme == "https";
            let metrics_path_raw = base_arc
                .get("__metrics_path__")
                .map(String::as_str)
                .unwrap_or(&job.metrics_path);
            let metrics_path: Cow<'_, str> = if metrics_path_raw.starts_with('/') {
                Cow::Borrowed(metrics_path_raw)
            } else {
                Cow::Owned(format!("/{metrics_path_raw}"))
            };
            let scrape_interval = base_arc
                .get("__scrape_interval__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_interval);
            let scrape_timeout = base_arc
                .get("__scrape_timeout__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_timeout)
                .min(scrape_interval);

            let mut params = job.params.clone();
            for (k, v) in base_arc.iter() {
                if let Some(pk) = k.strip_prefix("__param_")
                    && !pk.is_empty()
                {
                    let vals = params.entry(pk.to_owned()).or_default();
                    if vals.is_empty() {
                        vals.push(v.clone());
                    } else {
                        vals[0] = v.clone();
                    }
                }
            }

            let mut base_exported: Vec<Label> = base_arc
                .iter()
                .filter(|(k, _)| !k.starts_with("__"))
                .map(|(k, v)| Label::new(k.as_str(), v.as_str()))
                .collect();
            if get_label(&base_exported, "job").is_none() {
                set_label(&mut base_exported, "job", job.job_name.as_str());
            }
            normalize_labels(&mut base_exported);
            let base_has_instance = get_label(&base_exported, "instance").is_some();
            let base_fp_if_has_instance =
                base_has_instance.then(|| fingerprint_canonical(&base_exported));

            for raw_target in &group.targets {
                let target_addr = raw_target.trim();
                if target_addr.is_empty() {
                    continue;
                }
                if !scheme_valid {
                    dropped.push(DroppedDiscoveryTarget {
                        job_name: Arc::clone(&job_name_arc),
                        discovered_labels: SharedDiscoveredLabels {
                            base: Arc::clone(&base_arc),
                            address: target_addr.into(),
                        },
                        reason: Cow::Borrowed("invalid_scheme"),
                    });
                    continue;
                }

                // Zero-Url::parse fast URL construction for standard `host:port` targets;
                // run sharding BEFORE any expensive URL parse or `Vec<Label>` cloning!
                let simple_url = try_format_simple_scrape_url(
                    scheme,
                    target_addr,
                    &metrics_path,
                    &params,
                    &mut url_buf,
                );
                let scrape_url_ref: &str = if simple_url {
                    url_buf.as_str()
                } else {
                    match build_scrape_url(scheme, target_addr, &metrics_path, &params) {
                        Ok(u) => {
                            url_buf = u;
                            url_buf.as_str()
                        }
                        Err(_) => {
                            dropped.push(DroppedDiscoveryTarget {
                                job_name: Arc::clone(&job_name_arc),
                                discovered_labels: SharedDiscoveredLabels {
                                    base: Arc::clone(&base_arc),
                                    address: target_addr.into(),
                                },
                                reason: Cow::Borrowed("invalid_url"),
                            });
                            continue;
                        }
                    }
                };

                let label_fp = match base_fp_if_has_instance {
                    Some(fp) => fp,
                    None => fingerprint_with_inserted_instance(&base_exported, target_addr),
                };
                let target_hash =
                    compute_target_hash_with_fp(&job.job_name, scrape_url_ref, label_fp);
                if !seen_hashes.insert(target_hash) {
                    continue;
                }

                if is_sharded {
                    shard_key_buf.clear();
                    let _ = write!(
                        &mut shard_key_buf,
                        "{}|{}|{:016x}",
                        job.job_name, scrape_url_ref, target_hash
                    );
                    if !sharder.owns(&shard_key_buf) {
                        dropped.push(DroppedDiscoveryTarget {
                            job_name: Arc::clone(&job_name_arc),
                            discovered_labels: SharedDiscoveredLabels {
                                base: Arc::clone(&base_arc),
                                address: target_addr.into(),
                            },
                            reason: Cow::Borrowed("sharding"),
                        });
                        continue;
                    }
                }

                if job.target_limit > 0 && active.len() >= job.target_limit {
                    dropped.push(DroppedDiscoveryTarget {
                        job_name: Arc::clone(&job_name_arc),
                        discovered_labels: SharedDiscoveredLabels {
                            base: Arc::clone(&base_arc),
                            address: target_addr.into(),
                        },
                        reason: Cow::Borrowed("target_limit"),
                    });
                    continue;
                }

                let mut labels = base_exported.clone();
                if !base_has_instance {
                    let pos = labels
                        .binary_search_by(|l| l.name.as_str().cmp("instance"))
                        .unwrap_or_else(|p| p);
                    labels.insert(pos, Label::new("instance", target_addr));
                }

                active.push(DiscoveredTarget {
                    job_name: job.job_name.clone(),
                    target_hash,
                    scrape_url: scrape_url_ref.to_owned(),
                    discovered_labels: SharedDiscoveredLabels {
                        base: Arc::clone(&base_arc),
                        address: target_addr.into(),
                    },
                    labels,
                    scrape_interval,
                    scrape_timeout,
                });
            }
            continue;
        }

        // General path when `relabel_configs` is non-empty.
        for raw_target in &group.targets {
            let target_addr = raw_target.trim();
            if target_addr.is_empty() {
                continue;
            }

            labels_scratch.clear();
            labels_scratch.reserve(base_arc.len() + 1);
            let mut addr_inserted = false;
            for (k, v) in base_arc.iter() {
                if !addr_inserted && k.as_str() > "__address__" {
                    labels_scratch.push(Label::new("__address__", target_addr));
                    addr_inserted = true;
                }
                labels_scratch.push(Label::new(k.as_str(), v.as_str()));
            }
            if !addr_inserted {
                labels_scratch.push(Label::new("__address__", target_addr));
            }

            if !relabel.apply(&mut labels_scratch) {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: Arc::clone(&job_name_arc),
                    discovered_labels: SharedDiscoveredLabels {
                        base: Arc::clone(&base_arc),
                        address: target_addr.into(),
                    },
                    reason: Cow::Borrowed("relabel"),
                });
                continue;
            }

            let Some(address) = get_label(&labels_scratch, "__address__").map(str::to_owned) else {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: Arc::clone(&job_name_arc),
                    discovered_labels: SharedDiscoveredLabels {
                        base: Arc::clone(&base_arc),
                        address: target_addr.into(),
                    },
                    reason: Cow::Borrowed("missing_address"),
                });
                continue;
            };
            let scheme = get_label(&labels_scratch, "__scheme__")
                .unwrap_or(&job.scheme)
                .to_owned();
            if scheme != "http" && scheme != "https" {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: Arc::clone(&job_name_arc),
                    discovered_labels: SharedDiscoveredLabels {
                        base: Arc::clone(&base_arc),
                        address: target_addr.into(),
                    },
                    reason: Cow::Borrowed("invalid_scheme"),
                });
                continue;
            }
            let metrics_path_raw = get_label(&labels_scratch, "__metrics_path__")
                .unwrap_or(&job.metrics_path)
                .to_owned();
            let metrics_path = if metrics_path_raw.starts_with('/') {
                metrics_path_raw
            } else {
                format!("/{metrics_path_raw}")
            };

            let scrape_interval = get_label(&labels_scratch, "__scrape_interval__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_interval);
            let scrape_timeout = get_label(&labels_scratch, "__scrape_timeout__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_timeout)
                .min(scrape_interval);

            let mut params = job.params.clone();
            for l in &labels_scratch {
                if let Some(pk) = l.name.strip_prefix("__param_")
                    && !pk.is_empty()
                {
                    let vals = params.entry(pk.to_owned()).or_default();
                    if vals.is_empty() {
                        vals.push(l.value.clone());
                    } else {
                        vals[0] = l.value.clone();
                    }
                }
            }

            if get_label(&labels_scratch, "instance").is_none() {
                set_label(&mut labels_scratch, "instance", address.as_str());
            }
            if get_label(&labels_scratch, "job").is_none() {
                set_label(&mut labels_scratch, "job", job.job_name.as_str());
            }

            let simple_url = try_format_simple_scrape_url(
                &scheme,
                &address,
                &metrics_path,
                &params,
                &mut url_buf,
            );
            let scrape_url_ref: &str = if simple_url {
                url_buf.as_str()
            } else {
                match build_scrape_url(&scheme, &address, &metrics_path, &params) {
                    Ok(u) => {
                        url_buf = u;
                        url_buf.as_str()
                    }
                    Err(_) => {
                        dropped.push(DroppedDiscoveryTarget {
                            job_name: Arc::clone(&job_name_arc),
                            discovered_labels: SharedDiscoveredLabels {
                                base: Arc::clone(&base_arc),
                                address: target_addr.into(),
                            },
                            reason: Cow::Borrowed("invalid_url"),
                        });
                        continue;
                    }
                }
            };

            labels_scratch.retain(|l| !l.name.starts_with("__"));
            normalize_labels(&mut labels_scratch);

            let target_hash = compute_target_hash_with_fp(
                &job.job_name,
                scrape_url_ref,
                fingerprint(&labels_scratch),
            );
            if !seen_hashes.insert(target_hash) {
                continue;
            }

            if is_sharded {
                shard_key_buf.clear();
                let _ = write!(
                    &mut shard_key_buf,
                    "{}|{}|{:016x}",
                    job.job_name, scrape_url_ref, target_hash
                );
                if !sharder.owns(&shard_key_buf) {
                    dropped.push(DroppedDiscoveryTarget {
                        job_name: Arc::clone(&job_name_arc),
                        discovered_labels: SharedDiscoveredLabels {
                            base: Arc::clone(&base_arc),
                            address: target_addr.into(),
                        },
                        reason: Cow::Borrowed("sharding"),
                    });
                    continue;
                }
            }

            if job.target_limit > 0 && active.len() >= job.target_limit {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: Arc::clone(&job_name_arc),
                    discovered_labels: SharedDiscoveredLabels {
                        base: Arc::clone(&base_arc),
                        address: target_addr.into(),
                    },
                    reason: Cow::Borrowed("target_limit"),
                });
                continue;
            }

            active.push(DiscoveredTarget {
                job_name: job.job_name.clone(),
                target_hash,
                scrape_url: scrape_url_ref.to_owned(),
                discovered_labels: SharedDiscoveredLabels {
                    base: Arc::clone(&base_arc),
                    address: target_addr.into(),
                },
                labels: labels_scratch.clone(),
                scrape_interval,
                scrape_timeout,
            });
        }
    }

    (active, dropped)
}

/// Zero-`Url::parse` fast formatter for standard lowercase `host:port` targets with no query
/// params and simple `/metrics` paths, guaranteed byte-identical to `reqwest::Url::parse`.
fn try_format_simple_scrape_url(
    scheme: &str,
    address: &str,
    metrics_path: &str,
    params: &BTreeMap<String, Vec<String>>,
    out: &mut String,
) -> bool {
    if !params.is_empty()
        || address.starts_with("http://")
        || address.starts_with("https://")
        || !metrics_path.starts_with('/')
    {
        return false;
    }
    if metrics_path.contains("/.")
        || metrics_path.contains("//")
        || !metrics_path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
    {
        return false;
    }

    let (host, port_opt) = match address.rsplit_once(':') {
        Some((h, p)) if !h.contains(':') => (h, Some(p)),
        None => (address, None),
        _ => return false,
    };
    if host.is_empty() || host.starts_with('.') || host.ends_with('.') || host.contains("..") {
        return false;
    }
    // Lowercase DNS / IPv4 host only (avoiding Url::parse lowercasing or punycode edge cases).
    if !host
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
    {
        return false;
    }
    // Reject all-numeric last segment unless valid 4-octet decimal IPv4 (no leading zeros).
    let last_label = host.rsplit('.').next().unwrap_or("");
    if !last_label.is_empty() && last_label.bytes().all(|b| b.is_ascii_digit()) {
        let mut octets = 0usize;
        for part in host.split('.') {
            octets += 1;
            if part.is_empty() || (part.len() > 1 && part.starts_with('0')) {
                return false;
            }
            if part.parse::<u8>().is_err() {
                return false;
            }
        }
        if octets != 4 {
            return false;
        }
    }

    if let Some(p) = port_opt {
        if p.is_empty() || p.starts_with('0') {
            return false;
        }
        let Ok(port) = p.parse::<u16>() else {
            return false;
        };
        if (scheme == "http" && port == 80) || (scheme == "https" && port == 443) {
            return false;
        }
    }

    out.clear();
    out.push_str(scheme);
    out.push_str("://");
    out.push_str(address);
    out.push_str(metrics_path);
    true
}

fn fingerprint_with_inserted_instance(sorted_base: &[Label], instance_val: &str) -> u64 {
    let mut hasher = Xxh3::new();
    let mut inserted = false;
    for l in sorted_base {
        if !inserted && l.name.as_str() > "instance" {
            hash_pair_into(&mut hasher, b"instance", instance_val.as_bytes());
            inserted = true;
        }
        hash_pair_into(&mut hasher, l.name.as_bytes(), l.value.as_bytes());
    }
    if !inserted {
        hash_pair_into(&mut hasher, b"instance", instance_val.as_bytes());
    }
    hasher.digest()
}

fn build_scrape_url(
    scheme: &str,
    address: &str,
    metrics_path: &str,
    params: &BTreeMap<String, Vec<String>>,
) -> Result<String> {
    let base = if address.starts_with("http://") || address.starts_with("https://") {
        address.trim_end_matches('/').to_owned()
    } else {
        format!("{scheme}://{address}")
    };
    let mut url = reqwest::Url::parse(&format!("{base}{metrics_path}"))?;
    if !params.is_empty() {
        let mut qp = url.query_pairs_mut();
        for (k, vals) in params {
            for v in vals {
                qp.append_pair(k, v);
            }
        }
    }
    Ok(url.to_string())
}

#[inline]
fn compute_target_hash_with_fp(job_name: &str, scrape_url: &str, fp: u64) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(job_name.as_bytes());
    hasher.update(&[0u8]);
    hasher.update(scrape_url.as_bytes());
    hasher.update(&[0u8]);
    hasher.update(&fp.to_le_bytes());
    hasher.digest()
}

fn expected_dynamic_provider_keys(sc: &ScrapeConfig) -> hashbrown::HashSet<String> {
    let mut keys = hashbrown::HashSet::with_capacity(
        sc.file_sd_configs.len()
            + sc.http_sd_configs.len()
            + sc.dns_sd_configs.len()
            + sc.kubernetes_sd_configs.len()
            + sc.consul_sd_configs.len(),
    );
    for idx in 0..sc.file_sd_configs.len() {
        keys.insert(format!("file:{idx}"));
    }
    for idx in 0..sc.http_sd_configs.len() {
        keys.insert(format!("http:{idx}"));
    }
    for idx in 0..sc.dns_sd_configs.len() {
        keys.insert(format!("dns:{idx}"));
    }
    for idx in 0..sc.kubernetes_sd_configs.len() {
        keys.insert(format!("k8s:{idx}"));
    }
    for idx in 0..sc.consul_sd_configs.len() {
        keys.insert(format!("consul:{idx}"));
    }
    keys
}

struct JobSdState {
    job: ScrapeConfig,
    relabel: CompiledRelabelConfig,
    providers: HashMap<String, Vec<TargetGroup>>,
    active: HashMap<u64, DiscoveredTarget>,
    dropped: Arc<Vec<DroppedDiscoveryTarget>>,
}

struct ManagerInner {
    global: GlobalConfig,
    sharder: TargetSharder,
    jobs: BTreeMap<String, JobSdState>,
}

/// Manages all 6 SD providers across all configured scrape jobs, emitting incremental
/// [`TargetDiff`]s and maintaining a live `Arc<DiscoverySnapshot>` for `/api/v1/service-discovery`.
pub struct DiscoveryManager {
    inner: Arc<Mutex<ManagerInner>>,
    snapshot: Arc<RwLock<Arc<DiscoverySnapshot>>>,
    stats: Arc<AgentStats>,
    diff_tx: mpsc::UnboundedSender<TargetDiff>,
    generation_cancel: Mutex<Option<watch::Sender<bool>>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl DiscoveryManager {
    /// Start a [`DiscoveryManager`] for the given [`AgentConfig`].
    pub fn start(
        cfg: &AgentConfig,
        stats: Arc<AgentStats>,
        diff_tx: mpsc::UnboundedSender<TargetDiff>,
    ) -> Result<Arc<Self>> {
        let sharder = TargetSharder::from_config(&cfg.cluster)?;
        let mgr = Arc::new(Self {
            inner: Arc::new(Mutex::new(ManagerInner {
                global: cfg.global.clone(),
                sharder,
                jobs: BTreeMap::new(),
            })),
            snapshot: Arc::new(RwLock::new(Arc::new(DiscoverySnapshot::default()))),
            stats,
            diff_tx,
            generation_cancel: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });
        mgr.apply_config(cfg)?;
        Ok(mgr)
    }

    /// Return an O(1) shared `Arc<DiscoverySnapshot>` for `/api/v1/targets` and `/api/v1/service-discovery`.
    pub fn snapshot_arc(&self) -> Arc<DiscoverySnapshot> {
        Arc::clone(&*self.snapshot.read())
    }

    /// Return a cloned live snapshot for `GET /api/v1/service-discovery`.
    pub fn snapshot(&self) -> DiscoverySnapshot {
        (**self.snapshot.read()).clone()
    }

    /// Hot-reload all service discovery providers from a validated [`AgentConfig`],
    /// preserving existing dynamic provider snapshots until the first fresh poll arrives
    /// so reloads NEVER drop active targets to 0 or emit a global `STALE_NAN` storm.
    pub fn reload(&self, cfg: &AgentConfig) -> Result<()> {
        self.stop_provider_tasks();
        self.apply_config(cfg)
    }

    fn stop_provider_tasks(&self) {
        if let Some(cancel) = self.generation_cancel.lock().take() {
            let _ = cancel.send(true);
        }
        let handles = std::mem::take(&mut *self.tasks.lock());
        for h in handles {
            h.abort();
        }
    }

    fn apply_config(&self, cfg: &AgentConfig) -> Result<()> {
        let sharder = TargetSharder::from_config(&cfg.cluster)?;
        let mut compiled_jobs = BTreeMap::new();
        for sc in &cfg.scrape_configs {
            let relabel = CompiledRelabelConfig::compile(&sc.relabel_configs)?;
            compiled_jobs.insert(sc.job_name.clone(), (sc.clone(), relabel));
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        *self.generation_cancel.lock() = Some(cancel_tx);

        let mut initial_diffs = Vec::new();
        {
            let mut inner = self.inner.lock();
            inner.global = cfg.global.clone();
            inner.sharder = sharder;

            let old_job_names: Vec<String> = inner.jobs.keys().cloned().collect();
            for old_name in old_job_names {
                if !compiled_jobs.contains_key(&old_name)
                    && let Some(removed_job) = inner.jobs.remove(&old_name)
                {
                    let removed: Vec<u64> = removed_job.active.keys().copied().collect();
                    if !removed.is_empty() {
                        initial_diffs.push(TargetDiff {
                            job_name: old_name,
                            added: Vec::new(),
                            updated: Vec::new(),
                            removed,
                        });
                    }
                }
            }

            for (job_name, (sc, relabel)) in compiled_jobs {
                let prev_state = inner.jobs.remove(&job_name);
                let (prev_active, prev_providers) = match prev_state {
                    Some(prev) => (prev.active, prev.providers),
                    None => (HashMap::new(), HashMap::new()),
                };

                // Preserve still-configured dynamic provider snapshots across reload until
                // each newly spawned provider task completes its first fresh poll!
                let expected_dyn = expected_dynamic_provider_keys(&sc);
                let mut providers = HashMap::with_capacity(expected_dyn.len() + 1);
                for (k, v) in prev_providers {
                    if k != "static" && expected_dyn.contains(&k) {
                        providers.insert(k, v);
                    }
                }
                if !sc.static_configs.is_empty() {
                    providers.insert(
                        "static".to_owned(),
                        static_sd::discover_static(&sc.static_configs),
                    );
                }

                let mut state = JobSdState {
                    job: sc,
                    relabel,
                    providers,
                    active: prev_active,
                    dropped: Arc::new(Vec::new()),
                };
                if let Some(diff) = recompute_job_locked(&mut state, &inner.global, &inner.sharder)
                {
                    initial_diffs.push(diff);
                }
                inner.jobs.insert(job_name, state);
            }

            refresh_snapshot_and_stats(&inner, &self.snapshot, &self.stats);
        }

        for diff in initial_diffs {
            let _ = self.diff_tx.send(diff);
        }

        // Spawn dynamic SD provider loops for File, HTTP, DNS, Kubernetes, and Consul.
        let mut spawned = Vec::new();
        for sc in &cfg.scrape_configs {
            let job_name = sc.job_name.clone();

            for (idx, fsd) in sc.file_sd_configs.iter().cloned().enumerate() {
                let provider_key = format!("file:{idx}");
                let inner = Arc::clone(&self.inner);
                let snapshot = Arc::clone(&self.snapshot);
                let stats = Arc::clone(&self.stats);
                let diff_tx = self.diff_tx.clone();
                let mut rx = cancel_rx.clone();
                let jn = job_name.clone();
                spawned.push(tokio::spawn(async move {
                    let mut watcher = file::FileSdWatcher::new();
                    let poll_period = fsd.refresh_interval.min(Duration::from_secs(5));
                    loop {
                        match watcher.poll(&fsd) {
                            Ok(Some(groups)) => {
                                update_provider_groups(
                                    &inner,
                                    &snapshot,
                                    &stats,
                                    &diff_tx,
                                    &jn,
                                    &provider_key,
                                    groups,
                                );
                            }
                            Ok(None) => {}
                            Err(err) => {
                                tracing::warn!(job = %jn, error = %err, "file_sd poll failed");
                            }
                        }
                        if sleep_cancel(&mut rx, poll_period).await {
                            break;
                        }
                    }
                }));
            }

            for (idx, hsd) in sc.http_sd_configs.iter().cloned().enumerate() {
                let provider_key = format!("http:{idx}");
                let inner = Arc::clone(&self.inner);
                let snapshot = Arc::clone(&self.snapshot);
                let stats = Arc::clone(&self.stats);
                let diff_tx = self.diff_tx.clone();
                let mut rx = cancel_rx.clone();
                let jn = job_name.clone();
                spawned.push(tokio::spawn(async move {
                    let client = match http::HttpSdClient::new(&hsd) {
                        Ok(c) => c,
                        Err(err) => {
                            tracing::warn!(job = %jn, error = %err, "http_sd init failed");
                            return;
                        }
                    };
                    loop {
                        match client.fetch().await {
                            Ok(groups) => {
                                update_provider_groups(
                                    &inner,
                                    &snapshot,
                                    &stats,
                                    &diff_tx,
                                    &jn,
                                    &provider_key,
                                    groups,
                                );
                            }
                            Err(err) => {
                                tracing::warn!(job = %jn, error = %err, "http_sd fetch failed");
                            }
                        }
                        if sleep_cancel(&mut rx, hsd.refresh_interval).await {
                            break;
                        }
                    }
                }));
            }

            for (idx, dsd) in sc.dns_sd_configs.iter().cloned().enumerate() {
                let provider_key = format!("dns:{idx}");
                let inner = Arc::clone(&self.inner);
                let snapshot = Arc::clone(&self.snapshot);
                let stats = Arc::clone(&self.stats);
                let diff_tx = self.diff_tx.clone();
                let mut rx = cancel_rx.clone();
                let jn = job_name.clone();
                spawned.push(tokio::spawn(async move {
                    loop {
                        match dns::discover_dns_once(&dsd).await {
                            Ok(groups) => {
                                update_provider_groups(
                                    &inner,
                                    &snapshot,
                                    &stats,
                                    &diff_tx,
                                    &jn,
                                    &provider_key,
                                    groups,
                                );
                            }
                            Err(err) => {
                                tracing::warn!(job = %jn, error = %err, "dns_sd fetch failed");
                            }
                        }
                        if sleep_cancel(&mut rx, dsd.refresh_interval).await {
                            break;
                        }
                    }
                }));
            }

            for (idx, ksd) in sc.kubernetes_sd_configs.iter().cloned().enumerate() {
                let provider_key = format!("k8s:{idx}");
                let inner = Arc::clone(&self.inner);
                let snapshot = Arc::clone(&self.snapshot);
                let stats = Arc::clone(&self.stats);
                let diff_tx = self.diff_tx.clone();
                let mut rx = cancel_rx.clone();
                let jn = job_name.clone();
                spawned.push(tokio::spawn(async move {
                    let client = match kubernetes::KubernetesSdClient::new(&ksd) {
                        Ok(c) => c,
                        Err(err) => {
                            tracing::warn!(job = %jn, error = %err, "kubernetes_sd init failed");
                            return;
                        }
                    };
                    loop {
                        match client.list().await {
                            Ok((groups, rv)) => {
                                update_provider_groups(
                                    &inner,
                                    &snapshot,
                                    &stats,
                                    &diff_tx,
                                    &jn,
                                    &provider_key,
                                    groups,
                                );
                                if let Some(rv) = rv {
                                    tokio::select! {
                                        biased;
                                        _ = wait_cancel(&mut rx) => break,
                                        watch_res = client.watch_once(&rv) => {
                                            if let Err(err) = watch_res {
                                                tracing::debug!(job = %jn, error = %err, "kubernetes_sd watch fell back to resync");
                                                if sleep_cancel(&mut rx, Duration::from_secs(5)).await {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    continue;
                                }
                            }
                            Err(err) => {
                                tracing::warn!(job = %jn, error = %err, "kubernetes_sd list failed");
                            }
                        }
                        if sleep_cancel(&mut rx, Duration::from_secs(15)).await {
                            break;
                        }
                    }
                }));
            }

            for (idx, csd) in sc.consul_sd_configs.iter().cloned().enumerate() {
                let provider_key = format!("consul:{idx}");
                let inner = Arc::clone(&self.inner);
                let snapshot = Arc::clone(&self.snapshot);
                let stats = Arc::clone(&self.stats);
                let diff_tx = self.diff_tx.clone();
                let mut rx = cancel_rx.clone();
                let jn = job_name.clone();
                spawned.push(tokio::spawn(async move {
                    let client = match consul::ConsulSdClient::new(&csd) {
                        Ok(c) => c,
                        Err(err) => {
                            tracing::warn!(job = %jn, error = %err, "consul_sd init failed");
                            return;
                        }
                    };
                    loop {
                        match client.fetch().await {
                            Ok(groups) => {
                                update_provider_groups(
                                    &inner,
                                    &snapshot,
                                    &stats,
                                    &diff_tx,
                                    &jn,
                                    &provider_key,
                                    groups,
                                );
                            }
                            Err(err) => {
                                tracing::warn!(job = %jn, error = %err, "consul_sd fetch failed");
                            }
                        }
                        if sleep_cancel(&mut rx, csd.refresh_interval).await {
                            break;
                        }
                    }
                }));
            }
        }

        *self.tasks.lock() = spawned;
        Ok(())
    }

    /// Cleanly stop all service discovery background tasks.
    pub async fn shutdown(&self) {
        if let Some(cancel) = self.generation_cancel.lock().take() {
            let _ = cancel.send(true);
        }
        let handles = std::mem::take(&mut *self.tasks.lock());
        for h in handles {
            h.abort();
            let _ = h.await;
        }
    }
}

fn update_provider_groups(
    inner: &Arc<Mutex<ManagerInner>>,
    snapshot: &Arc<RwLock<Arc<DiscoverySnapshot>>>,
    stats: &Arc<AgentStats>,
    diff_tx: &mpsc::UnboundedSender<TargetDiff>,
    job_name: &str,
    provider_key: &str,
    groups: Vec<TargetGroup>,
) {
    let maybe_diff = {
        let mut guard = inner.lock();
        let global = guard.global.clone();
        let sharder = guard.sharder;
        let diff = if let Some(state) = guard.jobs.get_mut(job_name) {
            state.providers.insert(provider_key.to_owned(), groups);
            recompute_job_locked(state, &global, &sharder)
        } else {
            None
        };
        refresh_snapshot_and_stats(&guard, snapshot, stats);
        diff
    };
    if let Some(diff) = maybe_diff {
        let _ = diff_tx.send(diff);
    }
}

fn recompute_job_locked(
    state: &mut JobSdState,
    global: &GlobalConfig,
    sharder: &TargetSharder,
) -> Option<TargetDiff> {
    // Borrow `TargetGroup` slices without cloning any `TargetGroup` or `BTreeMap`!
    let mut keys: Vec<&String> = state.providers.keys().collect();
    keys.sort();
    let total_groups: usize = keys
        .iter()
        .filter_map(|k| state.providers.get(*k))
        .map(Vec::len)
        .sum();
    let mut group_refs: Vec<&TargetGroup> = Vec::with_capacity(total_groups);
    for k in keys {
        if let Some(gs) = state.providers.get(k) {
            group_refs.extend(gs.iter());
        }
    }

    let (next_list, dropped) =
        process_target_group_refs(&state.job, global, sharder, &state.relabel, &group_refs);
    let mut next_map: HashMap<u64, DiscoveredTarget> = HashMap::with_capacity(next_list.len());
    for t in next_list {
        next_map.insert(t.target_hash, t);
    }

    let mut added = Vec::new();
    let mut updated = Vec::new();
    let mut removed = Vec::new();

    for (&h, next_t) in &next_map {
        match state.active.get(&h) {
            None => added.push(next_t.clone()),
            Some(old_t) if old_t != next_t => updated.push(next_t.clone()),
            Some(_) => {}
        }
    }
    for &h in state.active.keys() {
        if !next_map.contains_key(&h) {
            removed.push(h);
        }
    }

    state.active = next_map;
    state.dropped = Arc::new(dropped);

    if added.is_empty() && updated.is_empty() && removed.is_empty() {
        None
    } else {
        Some(TargetDiff {
            job_name: state.job.job_name.clone(),
            added,
            updated,
            removed,
        })
    }
}

fn refresh_snapshot_and_stats(
    inner: &ManagerInner,
    snapshot: &Arc<RwLock<Arc<DiscoverySnapshot>>>,
    stats: &Arc<AgentStats>,
) {
    let mut jobs = Vec::with_capacity(inner.jobs.len());
    let mut total_active = 0usize;
    let mut total_dropped = 0usize;

    for (job_name, state) in &inner.jobs {
        let jn_arc: Arc<str> = Arc::from(job_name.as_str());
        let mut active_targets: Vec<ActiveDiscoveryTarget> = state
            .active
            .values()
            .map(|t| ActiveDiscoveryTarget {
                job_name: Arc::clone(&jn_arc),
                scrape_url: t.scrape_url.clone(),
                discovered_labels: t.discovered_labels.clone(),
                labels: t
                    .labels
                    .iter()
                    .map(|l| (l.name.clone(), l.value.clone()))
                    .collect(),
            })
            .collect();
        active_targets.sort_by(|a, b| a.scrape_url.cmp(&b.scrape_url));

        let active_count = active_targets.len();
        let dropped_count = state.dropped.len();
        total_active += active_count;
        total_dropped += dropped_count;

        jobs.push(JobDiscoverySnapshot {
            job_name: job_name.clone(),
            active_count,
            dropped_count,
            active_targets,
            dropped_targets: Arc::clone(&state.dropped),
        });
    }

    stats
        .active_targets
        .store(total_active as u64, Ordering::Relaxed);
    stats
        .dropped_targets
        .store(total_dropped as u64, Ordering::Relaxed);

    *snapshot.write() = Arc::new(DiscoverySnapshot {
        total_active,
        total_dropped,
        jobs,
    });
}

async fn wait_cancel(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

async fn sleep_cancel(rx: &mut watch::Receiver<bool>, d: Duration) -> bool {
    if *rx.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = wait_cancel(rx) => true,
        _ = tokio::time::sleep(d) => *rx.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ClusterConfig, FileSdConfig, RelabelAction, RelabelConfig, StaticConfig};

    #[test]
    fn process_target_groups_applies_relabel_sharding_and_target_limit() {
        let job = ScrapeConfig {
            job_name: "app".into(),
            target_limit: 5,
            relabel_configs: vec![RelabelConfig {
                action: RelabelAction::Drop,
                source_labels: vec!["env".into()],
                regex: "dev".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let global = GlobalConfig::default();
        let sharder = TargetSharder::new(1, 0, 1).unwrap();
        let relabel = CompiledRelabelConfig::compile(&job.relabel_configs).unwrap();

        let mut dev_labels = BTreeMap::new();
        dev_labels.insert("env".into(), "dev".into());
        let mut prod_labels = BTreeMap::new();
        prod_labels.insert("env".into(), "prod".into());

        let groups = vec![
            TargetGroup {
                source: "static:0".into(),
                targets: vec!["10.0.0.1:9100".into()],
                labels: dev_labels,
            },
            TargetGroup {
                source: "static:1".into(),
                targets: vec!["10.0.0.2:9100".into(), "10.0.0.3:9100".into()],
                labels: prod_labels,
            },
        ];

        let (active, dropped) = process_target_groups(&job, &global, &sharder, &relabel, &groups);
        assert_eq!(active.len(), 2);
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].reason, "relabel");
        assert!(active.iter().all(|t| t.scrape_url.starts_with("http://")));
        assert!(
            active
                .iter()
                .all(|t| get_label(&t.labels, "instance").is_some())
        );
    }

    #[test]
    fn fast_url_builder_matches_reqwest_url_parse_identically() {
        let cases = [
            ("http", "10.0.0.1:9100", "/metrics"),
            ("https", "node-01.prod.internal:9443", "/custom/metrics"),
            ("http", "127.0.0.1:8080", "/metrics"),
            ("http", "localhost:80", "/metrics"),
            ("https", "example.com:443", "/metrics"),
            ("http", "UPPER.Host:9100", "/metrics"),
        ];
        let empty = BTreeMap::new();
        let mut buf = String::new();
        for (scheme, addr, path) in cases {
            let expected = build_scrape_url(scheme, addr, path, &empty).unwrap();
            if try_format_simple_scrape_url(scheme, addr, path, &empty, &mut buf) {
                assert_eq!(buf, expected, "mismatch for {scheme}://{addr}{path}");
            }
        }
    }

    #[tokio::test]
    async fn discovery_manager_emits_incremental_diffs_and_reloads_cleanly() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let stats = Arc::new(AgentStats::new());
        let mut cfg = AgentConfig {
            cluster: ClusterConfig {
                members_count: 1,
                member_num: Some(0),
                replication_factor: 1,
            },
            scrape_configs: vec![ScrapeConfig {
                job_name: "j1".into(),
                static_configs: vec![StaticConfig {
                    targets: vec!["127.0.0.1:9100".into()],
                    labels: BTreeMap::new(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };

        let mgr = DiscoveryManager::start(&cfg, Arc::clone(&stats), tx).unwrap();
        let diff1 = rx.recv().await.unwrap();
        assert_eq!(diff1.job_name, "j1");
        assert_eq!(diff1.added.len(), 1);
        assert_eq!(mgr.snapshot().total_active, 1);

        // Reload replacing target -> diff has 1 added and 1 removed!
        cfg.scrape_configs[0].static_configs[0].targets = vec!["127.0.0.1:9101".into()];
        mgr.reload(&cfg).unwrap();
        let diff2 = rx.recv().await.unwrap();
        assert_eq!(diff2.added.len(), 1);
        assert_eq!(diff2.removed.len(), 1);
        assert_eq!(mgr.snapshot().total_active, 1);

        mgr.shutdown().await;
    }

    #[tokio::test]
    async fn reload_preserves_active_dynamic_file_sd_targets_without_stale_storm() {
        let dir = tempfile::tempdir().unwrap();
        let sd_path = dir.path().join("targets.json");
        std::fs::write(
            &sd_path,
            r#"[{"targets":["10.0.0.1:9100","10.0.0.2:9100","10.0.0.3:9100"],"labels":{"env":"prod"}}]"#,
        )
        .unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        let stats = Arc::new(AgentStats::new());
        let cfg = AgentConfig {
            cluster: ClusterConfig {
                members_count: 1,
                member_num: Some(0),
                replication_factor: 1,
            },
            scrape_configs: vec![ScrapeConfig {
                job_name: "file-job".into(),
                file_sd_configs: vec![FileSdConfig {
                    files: vec![sd_path.to_string_lossy().into_owned()],
                    refresh_interval: Duration::from_secs(5),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };

        let mgr = DiscoveryManager::start(&cfg, Arc::clone(&stats), tx).unwrap();

        // Wait for initial file_sd discovery of all 3 targets.
        let init_diff = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for file_sd initial targets")
            .unwrap();
        assert_eq!(init_diff.added.len(), 3);
        assert!(init_diff.removed.is_empty());
        assert_eq!(mgr.snapshot_arc().total_active, 3);

        // Reload identical config 3 times: active targets MUST NEVER drop to 0 and NO removal diff may be emitted!
        for _ in 0..3 {
            mgr.reload(&cfg).unwrap();
            assert_eq!(
                mgr.snapshot_arc().total_active,
                3,
                "active targets dropped to 0 immediately after reload!"
            );
            assert_eq!(
                stats.active_targets.load(Ordering::Relaxed),
                3,
                "stats.active_targets dropped immediately after reload!"
            );
            // Allow background file_sd initial poll to run and verify zero spurious removals arrive.
            tokio::time::sleep(Duration::from_millis(40)).await;
            while let Ok(diff) = rx.try_recv() {
                assert!(
                    diff.removed.is_empty(),
                    "spurious TargetDiff removal emitted on hot reload (would trigger STALE_NAN storm!): {diff:?}"
                );
            }
        }

        mgr.shutdown().await;
    }
}

//! Unified Service Discovery subsystem supporting all 6 providers:
//! Static, File, HTTP, DNS, Kubernetes, and Consul, with incremental diff updates,
//! relabeling, consistent-hash sharding, live `/api/v1/service-discovery` snapshots,
//! and zero-downtime hot reload.

pub mod consul;
pub mod dns;
pub mod file;
pub mod http;
pub mod kubernetes;
pub mod static_sd;

use crate::config::{AgentConfig, GlobalConfig, ScrapeConfig, parse_duration_str};
use crate::model::{Label, fingerprint, get_label, normalize_labels, set_label};
use crate::relabel::CompiledRelabelConfig;
use crate::scrape::sharding::TargetSharder;
use crate::stats::AgentStats;
use anyhow::Result;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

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

/// A fully relabeled, shard-owned target ready for scheduled scraping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTarget {
    pub job_name: String,
    pub target_hash: u64,
    pub scrape_url: String,
    pub discovered_labels: BTreeMap<String, String>,
    pub labels: Vec<Label>,
    pub scrape_interval: Duration,
    pub scrape_timeout: Duration,
}

/// Serializable active target view for `/api/v1/service-discovery`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveDiscoveryTarget {
    pub job_name: String,
    pub scrape_url: String,
    pub discovered_labels: BTreeMap<String, String>,
    pub labels: BTreeMap<String, String>,
}

/// Serializable dropped target view for `/api/v1/service-discovery`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedDiscoveryTarget {
    pub job_name: String,
    pub discovered_labels: BTreeMap<String, String>,
    pub reason: String,
}

/// Per-job discovery snapshot.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobDiscoverySnapshot {
    pub job_name: String,
    pub active_count: usize,
    pub dropped_count: usize,
    pub active_targets: Vec<ActiveDiscoveryTarget>,
    pub dropped_targets: Vec<DroppedDiscoveryTarget>,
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
    let default_interval = job.scrape_interval.unwrap_or(global.scrape_interval);
    let default_timeout = job.scrape_timeout.unwrap_or(global.scrape_timeout);
    let mut active = Vec::new();
    let mut dropped = Vec::new();
    let mut seen_hashes = hashbrown::HashSet::new();

    for group in groups {
        for raw_target in &group.targets {
            let target_addr = raw_target.trim();
            if target_addr.is_empty() {
                continue;
            }

            let mut discovered = BTreeMap::new();
            for (k, v) in &group.labels {
                if !k.is_empty() && !v.is_empty() {
                    discovered.insert(k.clone(), v.clone());
                }
            }
            discovered
                .entry("job".to_owned())
                .or_insert_with(|| job.job_name.clone());
            discovered.insert("__address__".to_owned(), target_addr.to_owned());
            discovered
                .entry("__scheme__".to_owned())
                .or_insert_with(|| job.scheme.clone());
            discovered
                .entry("__metrics_path__".to_owned())
                .or_insert_with(|| job.metrics_path.clone());
            discovered
                .entry("__scrape_interval__".to_owned())
                .or_insert_with(|| humantime::format_duration(default_interval).to_string());
            discovered
                .entry("__scrape_timeout__".to_owned())
                .or_insert_with(|| humantime::format_duration(default_timeout).to_string());
            for (pk, pvals) in &job.params {
                if let Some(first) = pvals.first() {
                    discovered
                        .entry(format!("__param_{pk}"))
                        .or_insert_with(|| first.clone());
                }
            }

            let mut labels: Vec<Label> = discovered
                .iter()
                .map(|(k, v)| Label::new(k.as_str(), v.as_str()))
                .collect();

            if !relabel.apply(&mut labels) {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "relabel".to_owned(),
                });
                continue;
            }

            let Some(address) = get_label(&labels, "__address__").map(str::to_owned) else {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "missing_address".to_owned(),
                });
                continue;
            };
            let scheme = get_label(&labels, "__scheme__")
                .unwrap_or(&job.scheme)
                .to_owned();
            if scheme != "http" && scheme != "https" {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "invalid_scheme".to_owned(),
                });
                continue;
            }
            let metrics_path_raw = get_label(&labels, "__metrics_path__")
                .unwrap_or(&job.metrics_path)
                .to_owned();
            let metrics_path = if metrics_path_raw.starts_with('/') {
                metrics_path_raw
            } else {
                format!("/{metrics_path_raw}")
            };

            let scrape_interval = get_label(&labels, "__scrape_interval__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_interval);
            let scrape_timeout = get_label(&labels, "__scrape_timeout__")
                .and_then(|s| parse_duration_str(s).ok())
                .filter(|d| !d.is_zero())
                .unwrap_or(default_timeout)
                .min(scrape_interval);

            // Build query parameters combining `job.params` and relabeled `__param_*`.
            let mut params = job.params.clone();
            for l in &labels {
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

            // Default `instance` to `__address__` if not set during relabeling.
            if get_label(&labels, "instance").is_none() {
                set_label(&mut labels, "instance", address.as_str());
            }
            if get_label(&labels, "job").is_none() {
                set_label(&mut labels, "job", job.job_name.as_str());
            }

            let Ok(scrape_url) = build_scrape_url(&scheme, &address, &metrics_path, &params) else {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "invalid_url".to_owned(),
                });
                continue;
            };

            // Strip remaining internal `__*` labels from exported metric labels.
            labels.retain(|l| !l.name.starts_with("__"));
            normalize_labels(&mut labels);

            // Deterministic target identity hash for deduplication, diffing, and sharding.
            let target_hash = compute_target_hash(&job.job_name, &scrape_url, &labels);
            if !seen_hashes.insert(target_hash) {
                continue;
            }

            let shard_key = format!("{}|{}|{:016x}", job.job_name, scrape_url, target_hash);
            if !sharder.owns(&shard_key) {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "sharding".to_owned(),
                });
                continue;
            }

            if job.target_limit > 0 && active.len() >= job.target_limit {
                dropped.push(DroppedDiscoveryTarget {
                    job_name: job.job_name.clone(),
                    discovered_labels: discovered,
                    reason: "target_limit".to_owned(),
                });
                continue;
            }

            active.push(DiscoveredTarget {
                job_name: job.job_name.clone(),
                target_hash,
                scrape_url,
                discovered_labels: discovered,
                labels,
                scrape_interval,
                scrape_timeout,
            });
        }
    }

    (active, dropped)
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

fn compute_target_hash(job_name: &str, scrape_url: &str, labels: &[Label]) -> u64 {
    let fp = fingerprint(labels);
    let mut key = Vec::with_capacity(job_name.len() + scrape_url.len() + 16);
    key.extend_from_slice(job_name.as_bytes());
    key.push(0);
    key.extend_from_slice(scrape_url.as_bytes());
    key.push(0);
    key.extend_from_slice(&fp.to_le_bytes());
    xxh3_64(&key)
}

struct JobSdState {
    job: ScrapeConfig,
    relabel: CompiledRelabelConfig,
    providers: HashMap<String, Vec<TargetGroup>>,
    active: HashMap<u64, DiscoveredTarget>,
    dropped: Vec<DroppedDiscoveryTarget>,
}

struct ManagerInner {
    global: GlobalConfig,
    sharder: TargetSharder,
    jobs: BTreeMap<String, JobSdState>,
}

/// Manages all 6 SD providers across all configured scrape jobs, emitting incremental
/// [`TargetDiff`]s and maintaining a live [`DiscoverySnapshot`] for `/api/v1/service-discovery`.
pub struct DiscoveryManager {
    inner: Arc<Mutex<ManagerInner>>,
    snapshot: Arc<RwLock<DiscoverySnapshot>>,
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
            snapshot: Arc::new(RwLock::new(DiscoverySnapshot::default())),
            stats,
            diff_tx,
            generation_cancel: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });
        mgr.apply_config(cfg)?;
        Ok(mgr)
    }

    /// Return a live snapshot for `GET /api/v1/service-discovery`.
    pub fn snapshot(&self) -> DiscoverySnapshot {
        self.snapshot.read().clone()
    }

    /// Hot-reload all service discovery providers from a validated [`AgentConfig`],
    /// cancelling previous provider loops and emitting exact incremental diffs for changed/removed jobs.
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

        // Reconcile job table: emit removals for deleted jobs, initialize static groups immediately.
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
                let prev_active = inner
                    .jobs
                    .remove(&job_name)
                    .map(|j| j.active)
                    .unwrap_or_default();
                let mut providers = HashMap::new();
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
                    dropped: Vec::new(),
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
    snapshot: &Arc<RwLock<DiscoverySnapshot>>,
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
    let mut combined = Vec::new();
    let mut keys: Vec<&String> = state.providers.keys().collect();
    keys.sort();
    for k in keys {
        if let Some(gs) = state.providers.get(k) {
            combined.extend(gs.iter().cloned());
        }
    }

    let (next_list, dropped) =
        process_target_groups(&state.job, global, sharder, &state.relabel, &combined);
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
    state.dropped = dropped;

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
    snapshot: &Arc<RwLock<DiscoverySnapshot>>,
    stats: &Arc<AgentStats>,
) {
    let mut jobs = Vec::with_capacity(inner.jobs.len());
    let mut total_active = 0usize;
    let mut total_dropped = 0usize;

    for (job_name, state) in &inner.jobs {
        let mut active_targets: Vec<ActiveDiscoveryTarget> = state
            .active
            .values()
            .map(|t| ActiveDiscoveryTarget {
                job_name: t.job_name.clone(),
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
            dropped_targets: state.dropped.clone(),
        });
    }

    stats
        .active_targets
        .store(total_active as u64, Ordering::Relaxed);
    stats
        .dropped_targets
        .store(total_dropped as u64, Ordering::Relaxed);

    *snapshot.write() = DiscoverySnapshot {
        total_active,
        total_dropped,
        jobs,
    };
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
    use crate::config::{ClusterConfig, RelabelAction, RelabelConfig, StaticConfig};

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
}

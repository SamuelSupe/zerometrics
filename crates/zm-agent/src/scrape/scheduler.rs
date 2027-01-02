//! Staggered pull scrape scheduler with keep-alive HTTP client pooling, `honor_labels` /
//! `honor_timestamps`, `metric_relabel_configs`, automatic scrape meta-metrics,
//! `STALE_NAN` staleness emission on series/target disappearance, and live `/api/v1/targets` state.

use crate::AgentPipeline;
use crate::config::{AgentConfig, ScrapeConfig};
use crate::http_util::{
    HttpAuth, build_http_client, now_ms, read_bounded_response, sanitize_reqwest_error,
};
use crate::model::{
    AgentBatch, FingerprintBuildHasher, FlatBatch, FlatLabel, Label, STALE_NAN, SeriesSample,
    fingerprint_canonical, get_label, is_canonical, normalize_labels, set_label, slice_in,
};
use crate::relabel::CompiledRelabelConfig;
use crate::scrape::parser_proto::parse_proto_exposition;
use crate::scrape::parser_text::{
    DEFAULT_MAX_SCRAPE_BYTES, ScrapeParseLimits, parse_text_exposition,
};
use crate::sd::{DiscoveredTarget, SharedDiscoveredLabels, TargetDiff};
use crate::stats::AgentStats;
use anyhow::{Result, ensure};
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use reqwest::header::{ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

const SCRAPE_ACCEPT_HEADER: &str = "application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.8,application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.6,text/plain;version=0.0.4;escaping=allow-utf-8;q=0.5,*/*;q=0.1";

/// Live health state of a scrape target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetHealth {
    Unknown,
    Up,
    Down,
}

/// Live scrape status exported on `GET /api/v1/targets`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetStatus {
    pub job_name: String,
    pub scrape_url: String,
    pub health: TargetHealth,
    pub discovered_labels: SharedDiscoveredLabels,
    pub labels: BTreeMap<String, String>,
    pub last_scrape_ts_ms: Option<i64>,
    pub last_scrape_duration_ms: f64,
    pub last_error: Option<String>,
    pub samples_scraped: u64,
    pub samples_post_relabel: u64,
    pub series_added: u64,
    pub scrape_interval_ms: u64,
    pub scrape_timeout_ms: u64,
}

struct CompiledJobRuntime {
    cfg: ScrapeConfig,
    client: reqwest::Client,
    auth: HttpAuth,
    metric_relabel: CompiledRelabelConfig,
    limits: ScrapeParseLimits,
    max_body_bytes: usize,
}

impl CompiledJobRuntime {
    fn from_config(cfg: &ScrapeConfig, global_timeout: Duration) -> Result<Self> {
        let timeout = cfg.scrape_timeout.unwrap_or(global_timeout);
        let client = build_http_client(timeout, cfg.tls_config.as_ref(), None, None)?;
        let auth = HttpAuth::new(
            cfg.basic_auth.clone(),
            cfg.bearer_token.clone(),
            cfg.bearer_token_file.clone(),
        );
        let metric_relabel = CompiledRelabelConfig::compile(&cfg.metric_relabel_configs)?;
        let limits = ScrapeParseLimits {
            sample_limit: cfg.sample_limit,
            label_limit: cfg.label_limit,
            label_name_length_limit: cfg.label_name_length_limit,
            label_value_length_limit: cfg.label_value_length_limit,
            max_exemplars: 0,
        };
        let max_body_bytes = if cfg.body_size_limit == 0 {
            DEFAULT_MAX_SCRAPE_BYTES
        } else {
            (cfg.body_size_limit as usize).min(256 * 1024 * 1024)
        };
        Ok(Self {
            cfg: cfg.clone(),
            client,
            auth,
            metric_relabel,
            limits,
            max_body_bytes,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetSignal {
    Running,
    Removed,
    Shutdown,
}

struct RunningTarget {
    signal_tx: watch::Sender<TargetSignal>,
    handle: JoinHandle<()>,
}

/// Manages staggered scrape loops for all active targets and publishes live [`TargetStatus`].
pub struct ScrapeScheduler {
    jobs: Arc<RwLock<HashMap<String, Arc<CompiledJobRuntime>>>>,
    statuses: Arc<RwLock<HashMap<u64, TargetStatus>>>,
    running: Arc<Mutex<HashMap<u64, RunningTarget>>>,
    pipeline: Arc<RwLock<Arc<AgentPipeline>>>,
    stats: Arc<AgentStats>,
    diff_task: Mutex<Option<JoinHandle<()>>>,
}

impl ScrapeScheduler {
    /// Start the scheduler consuming incremental [`TargetDiff`]s from [`crate::sd::DiscoveryManager`].
    pub fn start(
        cfg: &AgentConfig,
        pipeline: Arc<RwLock<Arc<AgentPipeline>>>,
        stats: Arc<AgentStats>,
        mut diff_rx: mpsc::UnboundedReceiver<TargetDiff>,
    ) -> Result<Arc<Self>> {
        let compiled = compile_jobs(cfg)?;
        let sched = Arc::new(Self {
            jobs: Arc::new(RwLock::new(compiled)),
            statuses: Arc::new(RwLock::new(HashMap::new())),
            running: Arc::new(Mutex::new(HashMap::new())),
            pipeline,
            stats,
            diff_task: Mutex::new(None),
        });

        let sched_bg = Arc::clone(&sched);
        let handle = tokio::spawn(async move {
            while let Some(diff) = diff_rx.recv().await {
                sched_bg.apply_diff(diff);
            }
        });
        *sched.diff_task.lock() = Some(handle);
        Ok(sched)
    }

    /// Hot-reload compiled per-job scrape clients, auth configs, limits, and `metric_relabel_configs`.
    pub fn reload_jobs(&self, cfg: &AgentConfig) -> Result<()> {
        let compiled = compile_jobs(cfg)?;
        *self.jobs.write() = compiled;
        Ok(())
    }

    /// Apply an incremental [`TargetDiff`] adding, updating, or removing targets (emitting
    /// `STALE_NAN` for removed targets!).
    pub fn apply_diff(&self, diff: TargetDiff) {
        for hash in diff.removed {
            self.stop_target(hash, TargetSignal::Removed);
            self.statuses.write().remove(&hash);
        }
        for target in diff.updated {
            self.stop_target(target.target_hash, TargetSignal::Shutdown);
            self.spawn_target(target);
        }
        for target in diff.added {
            self.spawn_target(target);
        }
    }

    /// Return a sorted list of live [`TargetStatus`] entries for `GET /api/v1/targets`.
    pub fn statuses(&self) -> Vec<TargetStatus> {
        let mut out: Vec<TargetStatus> = self.statuses.read().values().cloned().collect();
        out.sort_by(|a, b| {
            a.job_name
                .cmp(&b.job_name)
                .then_with(|| a.scrape_url.cmp(&b.scrape_url))
        });
        out
    }

    /// Gracefully stop all active scrape loops without emitting spurious shutdown staleness.
    pub async fn shutdown(&self) {
        let diff_handle = self.diff_task.lock().take();
        if let Some(h) = diff_handle {
            h.abort();
            let _ = h.await;
        }
        let targets: Vec<RunningTarget> = {
            let mut guard = self.running.lock();
            guard.drain().map(|(_, rt)| rt).collect()
        };
        for rt in &targets {
            let _ = rt.signal_tx.send(TargetSignal::Shutdown);
        }
        for rt in targets {
            let _ = tokio::time::timeout(Duration::from_secs(2), rt.handle).await;
        }
    }

    fn stop_target(&self, hash: u64, signal: TargetSignal) {
        if let Some(rt) = self.running.lock().remove(&hash) {
            let _ = rt.signal_tx.send(signal);
            // Let the task emit staleness markers on `Removed`, or exit promptly on `Shutdown`.
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_secs(2), rt.handle).await;
            });
        }
    }

    fn spawn_target(&self, target: DiscoveredTarget) {
        let hash = target.target_hash;
        let initial_status = TargetStatus {
            job_name: target.job_name.clone(),
            scrape_url: target.scrape_url.clone(),
            health: TargetHealth::Unknown,
            discovered_labels: target.discovered_labels.clone(),
            labels: target
                .labels
                .iter()
                .map(|l| (l.name.clone(), l.value.clone()))
                .collect(),
            last_scrape_ts_ms: None,
            last_scrape_duration_ms: 0.0,
            last_error: None,
            samples_scraped: 0,
            samples_post_relabel: 0,
            series_added: 0,
            scrape_interval_ms: target.scrape_interval.as_millis() as u64,
            scrape_timeout_ms: target.scrape_timeout.as_millis() as u64,
        };
        self.statuses.write().insert(hash, initial_status);

        let (signal_tx, signal_rx) = watch::channel(TargetSignal::Running);
        let jobs = Arc::clone(&self.jobs);
        let statuses = Arc::clone(&self.statuses);
        let pipeline = Arc::clone(&self.pipeline);
        let stats = Arc::clone(&self.stats);

        let handle = tokio::spawn(async move {
            target_scrape_loop(target, jobs, statuses, pipeline, stats, signal_rx).await;
        });

        let prev = self
            .running
            .lock()
            .insert(hash, RunningTarget { signal_tx, handle });
        if let Some(old) = prev {
            let _ = old.signal_tx.send(TargetSignal::Shutdown);
        }
    }
}

fn compile_jobs(cfg: &AgentConfig) -> Result<HashMap<String, Arc<CompiledJobRuntime>>> {
    let mut map = HashMap::with_capacity(cfg.scrape_configs.len());
    for sc in &cfg.scrape_configs {
        let rt = CompiledJobRuntime::from_config(sc, cfg.global.scrape_timeout)?;
        map.insert(sc.job_name.clone(), Arc::new(rt));
    }
    Ok(map)
}

#[derive(Clone, Copy)]
struct TrackedSeries {
    slab_off: u32,
    slab_len: u32,
    last_seen_gen: u64,
}

#[inline]
fn write_varint_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn read_varint_u32(slice: &[u8], pos: &mut usize) -> Option<u32> {
    let mut val = 0u32;
    let mut shift = 0u32;
    while *pos < slice.len() && shift < 35 {
        let b = slice[*pos];
        *pos += 1;
        val |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
    }
    None
}

fn encode_legacy_labels_to_slab(labels: &[Label], slab: &mut Vec<u8>) -> Option<(u32, u32)> {
    let start = u32::try_from(slab.len()).ok()?;
    write_varint_u32(labels.len() as u32, slab);
    for l in labels {
        write_varint_u32(l.name.len() as u32, slab);
        slab.extend_from_slice(l.name.as_bytes());
        write_varint_u32(l.value.len() as u32, slab);
        slab.extend_from_slice(l.value.as_bytes());
    }
    let len = u32::try_from(slab.len()).ok()?.checked_sub(start)?;
    Some((start, len))
}

fn encode_flat_labels_to_slab(
    bytes: &[u8],
    labels: &[FlatLabel],
    slab: &mut Vec<u8>,
) -> Option<(u32, u32)> {
    let start = u32::try_from(slab.len()).ok()?;
    write_varint_u32(labels.len() as u32, slab);
    for l in labels {
        let n = slice_in(bytes, l.name_off, l.name_len);
        let v = slice_in(bytes, l.val_off, l.val_len);
        write_varint_u32(n.len() as u32, slab);
        slab.extend_from_slice(n);
        write_varint_u32(v.len() as u32, slab);
        slab.extend_from_slice(v);
    }
    let len = u32::try_from(slab.len()).ok()?.checked_sub(start)?;
    Some((start, len))
}

fn decode_slab_to_legacy_labels(slab: &[u8], off: u32, len: u32) -> Vec<Label> {
    let start = off as usize;
    let end = start.saturating_add(len as usize);
    let Some(data) = slab.get(start..end) else {
        return Vec::new();
    };
    let mut pos = 0usize;
    let Some(count) = read_varint_u32(data, &mut pos) else {
        return Vec::new();
    };
    let mut labels = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let Some(nlen) = read_varint_u32(data, &mut pos) else {
            break;
        };
        let nend = pos.saturating_add(nlen as usize);
        let Some(nb) = data.get(pos..nend) else {
            break;
        };
        pos = nend;
        let Some(vlen) = read_varint_u32(data, &mut pos) else {
            break;
        };
        let vend = pos.saturating_add(vlen as usize);
        let Some(vb) = data.get(pos..vend) else {
            break;
        };
        pos = vend;
        if let (Ok(ns), Ok(vs)) = (std::str::from_utf8(nb), std::str::from_utf8(vb)) {
            labels.push(Label::new(ns, vs));
        }
    }
    labels
}

fn decode_slab_into_flat(
    slab: &[u8],
    off: u32,
    len: u32,
    fp: u64,
    ts_ms: i64,
    flat: &mut FlatBatch,
) {
    let start = off as usize;
    let end = start.saturating_add(len as usize);
    let Some(data) = slab.get(start..end) else {
        return;
    };
    let mut pos = 0usize;
    let Some(count) = read_varint_u32(data, &mut pos) else {
        return;
    };
    let label_start = flat.labels.len();
    flat.labels.reserve(count as usize);
    for _ in 0..count {
        let Some(nlen) = read_varint_u32(data, &mut pos) else {
            break;
        };
        let nend = pos.saturating_add(nlen as usize);
        let Some(nb) = data.get(pos..nend) else {
            break;
        };
        pos = nend;
        let Some(vlen) = read_varint_u32(data, &mut pos) else {
            break;
        };
        let vend = pos.saturating_add(vlen as usize);
        let Some(vb) = data.get(pos..vend) else {
            break;
        };
        pos = vend;
        let Some((no, nl)) = flat.push_bytes(nb) else {
            flat.labels.truncate(label_start);
            return;
        };
        let Some((vo, vl)) = flat.push_bytes(vb) else {
            flat.labels.truncate(label_start);
            return;
        };
        flat.labels.push(FlatLabel {
            name_off: no,
            name_len: nl,
            val_off: vo,
            val_len: vl,
        });
    }
    let kept = flat.labels.len() - label_start;
    if kept > 0
        && let (Ok(ls), Ok(ll)) = (u32::try_from(label_start), u32::try_from(kept))
    {
        flat.push_canonical_sample(ls, ll, fp, STALE_NAN, ts_ms, 0);
    }
}

/// Generation-stamped staleness tracker storing all per-target series labels inside a single
/// compact contiguous byte slab (eliminating hundreds of thousands of `Vec<Label>` + `String`
/// heap allocations) while caching computed fingerprints directly onto [`FlatBatch`] samples.
#[derive(Default)]
struct StalenessTracker {
    generation: u64,
    slab: Vec<u8>,
    dead_bytes: usize,
    series: HashMap<u64, TrackedSeries, FingerprintBuildHasher>,
}

impl StalenessTracker {
    #[inline]
    fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    fn maybe_compact_slab(&mut self) {
        if self.dead_bytes <= 64 * 1024 || self.dead_bytes * 2 < self.slab.len() {
            return;
        }
        let live_est = self.slab.len().saturating_sub(self.dead_bytes);
        let mut new_slab = Vec::with_capacity(live_est);
        for entry in self.series.values_mut() {
            let start = entry.slab_off as usize;
            let end = start.saturating_add(entry.slab_len as usize);
            if let Some(slice) = self.slab.get(start..end)
                && let Ok(new_off) = u32::try_from(new_slab.len())
            {
                new_slab.extend_from_slice(slice);
                entry.slab_off = new_off;
            }
        }
        self.slab = new_slab;
        self.dead_bytes = 0;
    }

    /// Record all series in `batch`, propagating `cached_fp` onto `batch.flat` samples,
    /// emitting `STALE_NAN` for vanished series if `track_staleness` is enabled, and
    /// returning `scrape_series_added`.
    fn observe_scrape(
        &mut self,
        batch: &mut AgentBatch,
        scrape_ts_ms: i64,
        track_staleness: bool,
    ) -> u64 {
        self.generation = self.generation.wrapping_add(1);
        if self.generation == 0 {
            self.generation = 1;
        }
        let cur_gen = self.generation;
        let prev_len = self.series.len();
        if prev_len == 0 {
            self.series
                .reserve(batch.sample_count().saturating_add(batch.histograms.len()));
        }

        let use_flat_output = !batch.flat.is_empty() || batch.samples.is_empty();
        let mut seen_from_prev = 0usize;
        let mut series_added = 0u64;

        // 1. Flat hot path: compute fingerprint ONCE and cache it on `batch.flat.samples[i].cached_fp`!
        let flat_len = batch.flat.len();
        for i in 0..flat_len {
            let fp = batch.flat.sample_fingerprint_and_cache(i);
            if let Some(entry) = self.series.get_mut(&fp) {
                if entry.last_seen_gen != cur_gen {
                    entry.last_seen_gen = cur_gen;
                    seen_from_prev += 1;
                }
            } else {
                series_added += 1;
                let ls = batch.flat.sample_labels(i);
                if let Some((slab_off, slab_len)) =
                    encode_flat_labels_to_slab(&batch.flat.bytes, ls, &mut self.slab)
                {
                    self.series.insert(
                        fp,
                        TrackedSeries {
                            slab_off,
                            slab_len,
                            last_seen_gen: cur_gen,
                        },
                    );
                }
            }
        }

        // 2. Legacy `batch.samples` compatibility path.
        for s in &batch.samples {
            let fp = fingerprint_canonical(&s.labels);
            if let Some(entry) = self.series.get_mut(&fp) {
                if entry.last_seen_gen != cur_gen {
                    entry.last_seen_gen = cur_gen;
                    seen_from_prev += 1;
                }
            } else {
                series_added += 1;
                if let Some((slab_off, slab_len)) =
                    encode_legacy_labels_to_slab(&s.labels, &mut self.slab)
                {
                    self.series.insert(
                        fp,
                        TrackedSeries {
                            slab_off,
                            slab_len,
                            last_seen_gen: cur_gen,
                        },
                    );
                }
            }
        }

        // 3. Histograms.
        for h in &batch.histograms {
            let fp = fingerprint_canonical(&h.labels);
            if let Some(entry) = self.series.get_mut(&fp) {
                if entry.last_seen_gen != cur_gen {
                    entry.last_seen_gen = cur_gen;
                    seen_from_prev += 1;
                }
            } else {
                series_added += 1;
                if let Some((slab_off, slab_len)) =
                    encode_legacy_labels_to_slab(&h.labels, &mut self.slab)
                {
                    self.series.insert(
                        fp,
                        TrackedSeries {
                            slab_off,
                            slab_len,
                            last_seen_gen: cur_gen,
                        },
                    );
                }
            }
        }

        // Only scan the tracker when at least one previously active series did not reappear!
        if seen_from_prev < prev_len {
            let slab = &self.slab;
            let dead = &mut self.dead_bytes;
            self.series.retain(|&fp, entry| {
                if entry.last_seen_gen != cur_gen {
                    *dead = dead.saturating_add(entry.slab_len as usize);
                    if track_staleness {
                        if use_flat_output {
                            decode_slab_into_flat(
                                slab,
                                entry.slab_off,
                                entry.slab_len,
                                fp,
                                scrape_ts_ms,
                                &mut batch.flat,
                            );
                        } else {
                            let labels =
                                decode_slab_to_legacy_labels(slab, entry.slab_off, entry.slab_len);
                            if !labels.is_empty() {
                                batch.samples.push(SeriesSample {
                                    labels,
                                    value: STALE_NAN,
                                    ts_ms: scrape_ts_ms,
                                    start_ts_ms: 0,
                                });
                            }
                        }
                    }
                    false
                } else {
                    true
                }
            });
            self.maybe_compact_slab();
        }

        series_added
    }

    fn drain_stale_into(&mut self, batch: &mut AgentBatch, ts_ms: i64) {
        if self.series.is_empty() {
            return;
        }
        let slab = std::mem::take(&mut self.slab);
        batch.flat.samples.reserve(self.series.len());
        for (fp, entry) in self.series.drain() {
            decode_slab_into_flat(
                &slab,
                entry.slab_off,
                entry.slab_len,
                fp,
                ts_ms,
                &mut batch.flat,
            );
        }
        self.dead_bytes = 0;
    }
}

async fn target_scrape_loop(
    target: DiscoveredTarget,
    jobs: Arc<RwLock<HashMap<String, Arc<CompiledJobRuntime>>>>,
    statuses: Arc<RwLock<HashMap<u64, TargetStatus>>>,
    pipeline: Arc<RwLock<Arc<AgentPipeline>>>,
    stats: Arc<AgentStats>,
    mut signal_rx: watch::Receiver<TargetSignal>,
) {
    let interval_ms = (target.scrape_interval.as_millis() as u64).max(10);
    // Deterministic staggered phase offset spreading targets evenly across the scrape interval.
    let phase_ms = xxh3_64(target.scrape_url.as_bytes()) % interval_ms;
    if phase_ms > 0
        && sleep_until_signal(&mut signal_rx, Duration::from_millis(phase_ms)).await
            != TargetSignal::Running
    {
        return;
    }

    let mut tracker = StalenessTracker::default();
    let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        let sig = *signal_rx.borrow();
        if sig != TargetSignal::Running {
            if sig == TargetSignal::Removed && !tracker.is_empty() {
                emit_staleness_for_all(&mut tracker, now_ms(), &pipeline);
            }
            return;
        }

        let job_opt = jobs.read().get(&target.job_name).cloned();
        if let Some(job) = job_opt {
            execute_single_scrape(&target, &job, &statuses, &pipeline, &stats, &mut tracker).await;
        }

        tokio::select! {
            biased;
            _ = wait_signal_change(&mut signal_rx) => {
                let next = *signal_rx.borrow();
                if next == TargetSignal::Removed && !tracker.is_empty() {
                    emit_staleness_for_all(&mut tracker, now_ms(), &pipeline);
                }
                if next != TargetSignal::Running {
                    return;
                }
            }
            _ = ticker.tick() => {}
        }
    }
}

async fn execute_single_scrape(
    target: &DiscoveredTarget,
    job: &CompiledJobRuntime,
    statuses: &Arc<RwLock<HashMap<u64, TargetStatus>>>,
    pipeline: &Arc<RwLock<Arc<AgentPipeline>>>,
    stats: &Arc<AgentStats>,
    tracker: &mut StalenessTracker,
) {
    let start = Instant::now();
    let scrape_ts_ms = now_ms();
    stats.scrapes_total.fetch_add(1, Ordering::Relaxed);

    let outcome = scrape_and_parse(target, job, scrape_ts_ms).await;
    let elapsed_secs = start.elapsed().as_secs_f64();

    match outcome {
        Ok(mut batch) => {
            let samples_scraped = (batch.sample_count() + batch.histograms.len()) as u64;
            let mut relabel_dropped = 0u64;

            // Single-pass batch target-label merge on `batch.flat` (0 per-sample allocs!).
            batch
                .flat
                .merge_target_labels_batch(&target.labels, job.cfg.honor_labels);

            if job.metric_relabel.is_empty() {
                for s in &mut batch.samples {
                    merge_target_labels(&mut s.labels, &target.labels, job.cfg.honor_labels);
                }
                for h in &mut batch.histograms {
                    merge_target_labels(&mut h.labels, &target.labels, job.cfg.honor_labels);
                }
                for e in &mut batch.exemplars {
                    merge_target_labels(&mut e.series_labels, &target.labels, job.cfg.honor_labels);
                }
            } else {
                relabel_dropped += job.metric_relabel.apply_flat(&mut batch.flat) as u64;
                batch.samples.retain_mut(|s| {
                    merge_target_labels(&mut s.labels, &target.labels, job.cfg.honor_labels);
                    if job.metric_relabel.apply(&mut s.labels) {
                        true
                    } else {
                        relabel_dropped += 1;
                        false
                    }
                });
                batch.histograms.retain_mut(|h| {
                    merge_target_labels(&mut h.labels, &target.labels, job.cfg.honor_labels);
                    if job.metric_relabel.apply(&mut h.labels) {
                        true
                    } else {
                        relabel_dropped += 1;
                        false
                    }
                });
                batch.exemplars.retain_mut(|e| {
                    merge_target_labels(&mut e.series_labels, &target.labels, job.cfg.honor_labels);
                    job.metric_relabel.apply(&mut e.series_labels)
                });
            }

            if relabel_dropped > 0 {
                stats
                    .relabel_dropped_samples_total
                    .fetch_add(relabel_dropped, Ordering::Relaxed);
            }

            let samples_post_relabel = (batch.sample_count() + batch.histograms.len()) as u64;

            // Track active series in compact byte slab & propagate cached fingerprints into `batch.flat`!
            let series_added = tracker.observe_scrape(
                &mut batch,
                scrape_ts_ms,
                job.cfg.track_timestamps_staleness,
            );

            // Append Prometheus automatic scrape meta-metrics.
            append_scrape_meta_metrics(
                &mut batch,
                &target.labels,
                scrape_ts_ms,
                1.0,
                elapsed_secs,
                samples_scraped,
                samples_post_relabel,
                series_added,
            );

            stats
                .scraped_samples_total
                .fetch_add(samples_post_relabel, Ordering::Relaxed);

            let pipe = Arc::clone(&*pipeline.read());
            pipe.ingest_owned(batch);

            if let Some(st) = statuses.write().get_mut(&target.target_hash) {
                st.health = TargetHealth::Up;
                st.last_scrape_ts_ms = Some(scrape_ts_ms);
                st.last_scrape_duration_ms = elapsed_secs * 1000.0;
                st.last_error = None;
                st.samples_scraped = samples_scraped;
                st.samples_post_relabel = samples_post_relabel;
                st.series_added = series_added;
            }
        }
        Err(err) => {
            stats.scrapes_failed_total.fetch_add(1, Ordering::Relaxed);
            let mut batch = AgentBatch::new();

            // Failed scrape after a previously healthy scrape -> mark prior series stale!
            if job.cfg.track_timestamps_staleness && !tracker.is_empty() {
                tracker.drain_stale_into(&mut batch, scrape_ts_ms);
            }

            append_scrape_meta_metrics(
                &mut batch,
                &target.labels,
                scrape_ts_ms,
                0.0,
                elapsed_secs,
                0,
                0,
                0,
            );
            let pipe = Arc::clone(&*pipeline.read());
            pipe.ingest_owned(batch);

            if let Some(st) = statuses.write().get_mut(&target.target_hash) {
                st.health = TargetHealth::Down;
                st.last_scrape_ts_ms = Some(scrape_ts_ms);
                st.last_scrape_duration_ms = elapsed_secs * 1000.0;
                st.last_error = Some(err.to_string());
                st.samples_scraped = 0;
                st.samples_post_relabel = 0;
                st.series_added = 0;
            }
        }
    }
}

fn emit_staleness_for_all(
    tracker: &mut StalenessTracker,
    ts_ms: i64,
    pipeline: &Arc<RwLock<Arc<AgentPipeline>>>,
) {
    let mut batch = AgentBatch::new();
    tracker.drain_stale_into(&mut batch, ts_ms);
    if !batch.is_empty() {
        let pipe = Arc::clone(&*pipeline.read());
        pipe.ingest_owned(batch);
    }
}

async fn scrape_and_parse(
    target: &DiscoveredTarget,
    job: &CompiledJobRuntime,
    scrape_ts_ms: i64,
) -> Result<AgentBatch> {
    let mut req = job
        .client
        .get(&target.scrape_url)
        .timeout(target.scrape_timeout)
        .header(ACCEPT, SCRAPE_ACCEPT_HEADER);

    if job.cfg.enable_compression {
        req = req.header(ACCEPT_ENCODING, "zstd, gzip");
    } else {
        req = req.header(ACCEPT_ENCODING, "identity");
    }
    if let Some(auth_val) = job.auth.authorization_header()? {
        req = req.header(AUTHORIZATION, auth_val);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("scrape request failed: {}", sanitize_reqwest_error(&e)))?;

    ensure!(
        resp.status().is_success(),
        "scrape returned HTTP {}",
        resp.status().as_u16()
    );

    let content_type = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let content_encoding = resp
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let body = read_bounded_response(resp, job.max_body_bytes).await?;

    if content_type.contains("protobuf")
        || content_type.contains("io.prometheus.client.metricfamily")
    {
        parse_proto_exposition(
            &body,
            content_encoding.as_deref(),
            scrape_ts_ms,
            job.cfg.honor_timestamps,
            &job.limits,
            job.max_body_bytes,
        )
    } else {
        let is_openmetrics = content_type.contains("openmetrics");
        parse_text_exposition(
            &body,
            content_encoding.as_deref(),
            is_openmetrics,
            scrape_ts_ms,
            job.cfg.honor_timestamps,
            &job.limits,
            job.max_body_bytes,
        )
    }
}

/// Merge target labels onto a scraped sample's labels honoring Prometheus `honor_labels` semantics.
///
/// When `sample_labels` is already canonical (the common case from `parser_text` / `parser_proto`),
/// inserts target labels in sorted position via binary search so no trailing `sort_by` is needed.
pub fn merge_target_labels(sample_labels: &mut Vec<Label>, target_labels: &[Label], honor: bool) {
    if target_labels.is_empty() {
        return;
    }
    if is_canonical(sample_labels) {
        sample_labels.reserve(target_labels.len());
        for tl in target_labels {
            if tl.name.is_empty() || tl.value.is_empty() {
                continue;
            }
            match sample_labels.binary_search_by(|l| l.name.as_str().cmp(tl.name.as_str())) {
                Ok(pos) => {
                    if !honor {
                        // Rename colliding scraped label to `exported_<name>` and apply target label!
                        let existing =
                            std::mem::replace(&mut sample_labels[pos].value, tl.value.clone());
                        let exported_name = format!("exported_{}", tl.name);
                        if let Err(exp_pos) = sample_labels
                            .binary_search_by(|l| l.name.as_str().cmp(exported_name.as_str()))
                        {
                            sample_labels.insert(
                                exp_pos,
                                Label {
                                    name: exported_name,
                                    value: existing,
                                },
                            );
                        }
                    }
                }
                Err(pos) => {
                    sample_labels.insert(
                        pos,
                        Label {
                            name: tl.name.clone(),
                            value: tl.value.clone(),
                        },
                    );
                }
            }
        }
        return;
    }

    for tl in target_labels {
        if tl.name.is_empty() || tl.value.is_empty() {
            continue;
        }
        if let Some(existing) = get_label(sample_labels, &tl.name).map(str::to_owned) {
            if !honor {
                // Rename colliding scraped label to `exported_<name>` and apply target label!
                let exported_name = format!("exported_{}", tl.name);
                if get_label(sample_labels, &exported_name).is_none() {
                    set_label(sample_labels, exported_name, existing);
                }
                set_label(sample_labels, tl.name.as_str(), tl.value.as_str());
            }
        } else {
            set_label(sample_labels, tl.name.as_str(), tl.value.as_str());
        }
    }
    normalize_labels(sample_labels);
}

#[allow(clippy::too_many_arguments)]
fn append_scrape_meta_metrics(
    batch: &mut AgentBatch,
    target_labels: &[Label],
    ts_ms: i64,
    up: f64,
    duration_secs: f64,
    samples_scraped: u64,
    samples_post_relabel: u64,
    series_added: u64,
) {
    let entries = [
        ("up", up),
        ("scrape_duration_seconds", duration_secs),
        ("scrape_samples_scraped", samples_scraped as f64),
        (
            "scrape_samples_post_metric_relabeling",
            samples_post_relabel as f64,
        ),
        ("scrape_series_added", series_added as f64),
    ];
    let Some((nk_off, nk_len)) = batch.flat.push_bytes(b"__name__") else {
        return;
    };
    let mut base_tgt: smallvec::SmallVec<[FlatLabel; 8]> =
        smallvec::SmallVec::with_capacity(target_labels.len());
    for tl in target_labels {
        if tl.name.is_empty() || tl.value.is_empty() || tl.name == "__name__" {
            continue;
        }
        if let (Some((no, nl)), Some((vo, vl))) = (
            batch.flat.push_bytes(tl.name.as_bytes()),
            batch.flat.push_bytes(tl.value.as_bytes()),
        ) {
            base_tgt.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
    }
    for (name, value) in entries {
        let Some((vo, vl)) = batch.flat.push_bytes(name.as_bytes()) else {
            continue;
        };
        let label_start = batch.flat.labels.len();
        batch.flat.labels.push(FlatLabel {
            name_off: nk_off,
            name_len: nk_len,
            val_off: vo,
            val_len: vl,
        });
        batch.flat.labels.extend_from_slice(&base_tgt);
        batch.flat.finish_sample(label_start, value, ts_ms, 0);
    }
}

async fn wait_signal_change(rx: &mut watch::Receiver<TargetSignal>) {
    if *rx.borrow() != TargetSignal::Running {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() != TargetSignal::Running {
            return;
        }
    }
}

async fn sleep_until_signal(rx: &mut watch::Receiver<TargetSignal>, d: Duration) -> TargetSignal {
    let cur = *rx.borrow();
    if cur != TargetSignal::Running {
        return cur;
    }
    tokio::select! {
        biased;
        _ = wait_signal_change(rx) => *rx.borrow(),
        _ = tokio::time::sleep(d) => *rx.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{FileSdConfig, RemoteWriteConfig, RemoteWriteProtocol, StaticConfig};
    use crate::model::{is_stale_nan, metric_name};
    use crate::remotewrite::{RemoteWriteOptions, decompress_payload};
    use crate::sd::DiscoveryManager;
    use axum::Router;
    use axum::body::Bytes;
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use prost::Message as _;
    use std::sync::atomic::AtomicUsize;
    use tempfile::tempdir;
    use tokio::net::TcpListener;

    #[test]
    fn honor_labels_false_renames_colliding_label_to_exported() {
        let mut sample = vec![
            Label::new("__name__", "http_total"),
            Label::new("job", "app_from_exporter"),
        ];
        let target = vec![
            Label::new("job", "scrape_job"),
            Label::new("instance", "i1"),
        ];
        merge_target_labels(&mut sample, &target, false);
        assert_eq!(get_label(&sample, "job"), Some("scrape_job"));
        assert_eq!(
            get_label(&sample, "exported_job"),
            Some("app_from_exporter")
        );
        assert_eq!(get_label(&sample, "instance"), Some("i1"));

        // honor_labels=true preserves scraped label.
        let mut sample2 = vec![
            Label::new("__name__", "http_total"),
            Label::new("job", "app_from_exporter"),
        ];
        merge_target_labels(&mut sample2, &target, true);
        assert_eq!(get_label(&sample2, "job"), Some("app_from_exporter"));
        assert_eq!(get_label(&sample2, "exported_job"), None);
    }

    #[tokio::test]
    async fn scheduler_scrapes_target_emits_meta_metrics_and_stale_nan_on_vanish() {
        let phase = Arc::new(AtomicUsize::new(0));
        let phase_c = Arc::clone(&phase);
        let exporter = Router::new().route(
            "/metrics",
            get(move || {
                let p = phase_c.load(Ordering::Acquire);
                async move {
                    if p == 0 {
                        (
                            StatusCode::OK,
                            [(CONTENT_TYPE, "application/openmetrics-text; version=1.0.0")],
                            "demo_gauge{id=\"a\"} 10\ndemo_gauge{id=\"b\"} 20\n# EOF\n",
                        )
                    } else {
                        // Series id="b" vanished!
                        (
                            StatusCode::OK,
                            [(CONTENT_TYPE, "application/openmetrics-text; version=1.0.0")],
                            "demo_gauge{id=\"a\"} 11\n# EOF\n",
                        )
                    }
                }
            }),
        );
        let exp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exp_addr = exp_listener.local_addr().unwrap();
        let exp_handle = tokio::spawn(async move {
            let _ = axum::serve(exp_listener, exporter).await;
        });

        let received = Arc::new(Mutex::new(Vec::<(String, Option<String>, f64)>::new()));
        let rx_c = Arc::clone(&received);
        let rw_srv = Router::new().route(
            "/api/v1/write",
            post(move |body: Bytes| {
                let rx = Arc::clone(&rx_c);
                async move {
                    if let Ok(raw) =
                        decompress_payload(&body, crate::config::Compression::Snappy, 8 << 20)
                        && let Ok(req) = zm_core::wire::WriteRequest::decode(raw.as_slice())
                    {
                        let mut guard = rx.lock();
                        for ts in req.timeseries {
                            let name = ts
                                .labels
                                .iter()
                                .find(|l| l.name == "__name__")
                                .map(|l| l.value.clone())
                                .unwrap_or_default();
                            let id = ts
                                .labels
                                .iter()
                                .find(|l| l.name == "id")
                                .map(|l| l.value.clone());
                            for s in ts.samples {
                                guard.push((name.clone(), id.clone(), s.value));
                            }
                        }
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let rw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rw_addr = rw_listener.local_addr().unwrap();
        let rw_handle = tokio::spawn(async move {
            let _ = axum::serve(rw_listener, rw_srv).await;
        });

        let dir = tempdir().unwrap();
        let mut cfg = AgentConfig {
            spool_dir: dir.path().join("spool"),
            scrape_configs: vec![ScrapeConfig {
                job_name: "demo".into(),
                scrape_interval: Some(Duration::from_millis(80)),
                scrape_timeout: Some(Duration::from_millis(60)),
                static_configs: vec![StaticConfig {
                    targets: vec![exp_addr.to_string()],
                    labels: BTreeMap::new(),
                }],
                ..Default::default()
            }],
            remote_write: vec![RemoteWriteConfig {
                url: format!("http://{rw_addr}/api/v1/write"),
                protocol: RemoteWriteProtocol::V1,
                flush_interval: Duration::from_millis(25),
                queues: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        cfg.global.scrape_interval = Duration::from_millis(80);
        cfg.global.scrape_timeout = Duration::from_millis(60);

        let stats = Arc::new(AgentStats::new());
        let pipeline = Arc::new(
            AgentPipeline::from_config_with_options(
                &cfg,
                Arc::clone(&stats),
                RemoteWriteOptions {
                    retry_min_backoff: Duration::from_millis(20),
                    retry_max_backoff: Duration::from_millis(50),
                    shutdown_grace: Duration::from_secs(1),
                },
            )
            .unwrap(),
        );
        let pipe_lock = Arc::new(RwLock::new(Arc::clone(&pipeline)));
        let (diff_tx, diff_rx) = mpsc::unbounded_channel();
        let sched =
            ScrapeScheduler::start(&cfg, Arc::clone(&pipe_lock), Arc::clone(&stats), diff_rx)
                .unwrap();
        let dm = DiscoveryManager::start(&cfg, Arc::clone(&stats), diff_tx).unwrap();

        // Wait until first scrape delivers `up` and `demo_gauge{id="b"}`.
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let has_b = received.lock().iter().any(|(n, id, v)| {
                    n == "demo_gauge" && id.as_deref() == Some("b") && *v == 20.0
                });
                let has_up = received
                    .lock()
                    .iter()
                    .any(|(n, _, v)| n == "up" && *v == 1.0);
                if has_b && has_up {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("initial scrape did not arrive");

        // Switch exporter to drop series id="b" -> scheduler must emit STALE_NAN for id="b"!
        phase.store(1, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let has_stale_b = received.lock().iter().any(|(n, id, v)| {
                    n == "demo_gauge" && id.as_deref() == Some("b") && is_stale_nan(*v)
                });
                if has_stale_b {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected STALE_NAN when series vanished");

        // Now remove the target via SD reload -> scheduler must emit STALE_NAN for id="a"!
        cfg.scrape_configs[0].static_configs[0].targets.clear();
        dm.reload(&cfg).unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let has_stale_a = received.lock().iter().any(|(n, id, v)| {
                    n == "demo_gauge" && id.as_deref() == Some("a") && is_stale_nan(*v)
                });
                if has_stale_a {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected STALE_NAN when target vanished");

        let _ = metric_name(&[]);
        dm.shutdown().await;
        sched.shutdown().await;
        pipeline.shutdown().await;
        exp_handle.abort();
        rw_handle.abort();
    }

    #[test]
    fn staleness_tracker_steady_state_duplicates_and_vanish() {
        let mut tracker = StalenessTracker::default();
        let mk = |id: &str, v: f64| SeriesSample {
            labels: vec![Label::new("__name__", "demo_metric"), Label::new("id", id)],
            value: v,
            ts_ms: 1_000,
            start_ts_ms: 0,
        };

        // Scrape 1: 2 new series.
        let mut b1 = AgentBatch::new();
        b1.samples.push(mk("a", 1.0));
        b1.samples.push(mk("b", 2.0));
        let added1 = tracker.observe_scrape(&mut b1, 1_000, true);
        assert_eq!(added1, 2);
        assert_eq!(b1.samples.len(), 2);

        // Scrape 2: steady-state with duplicate sample for "a" -> 0 added, 0 stale!
        let mut b2 = AgentBatch::new();
        b2.samples.push(mk("a", 1.1));
        b2.samples.push(mk("a", 1.2));
        b2.samples.push(mk("b", 2.1));
        let added2 = tracker.observe_scrape(&mut b2, 2_000, true);
        assert_eq!(added2, 0);
        assert_eq!(b2.samples.len(), 3);

        // Scrape 3: "b" vanishes, "c" appears -> 1 added, 1 STALE_NAN emitted for "b".
        let mut b3 = AgentBatch::new();
        b3.samples.push(mk("a", 1.3));
        b3.samples.push(mk("c", 3.0));
        let added3 = tracker.observe_scrape(&mut b3, 3_000, true);
        assert_eq!(added3, 1);
        assert_eq!(b3.samples.len(), 3);
        let stale = b3
            .samples
            .iter()
            .find(|s| is_stale_nan(s.value))
            .expect("expected STALE_NAN for vanished series b");
        assert_eq!(get_label(&stale.labels, "id"), Some("b"));
    }

    #[tokio::test]
    async fn scheduler_file_sd_hot_reload_preserves_target_with_zero_stale_nan() {
        let exporter = Router::new().route(
            "/metrics",
            get(|| async {
                (
                    StatusCode::OK,
                    [(CONTENT_TYPE, "application/openmetrics-text; version=1.0.0")],
                    "reload_gauge{id=\"x\"} 42\n# EOF\n",
                )
            }),
        );
        let exp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exp_addr = exp_listener.local_addr().unwrap();
        let exp_handle = tokio::spawn(async move {
            let _ = axum::serve(exp_listener, exporter).await;
        });

        let received = Arc::new(Mutex::new(Vec::<(String, f64)>::new()));
        let rx_c = Arc::clone(&received);
        let rw_srv = Router::new().route(
            "/api/v1/write",
            post(move |body: Bytes| {
                let rx = Arc::clone(&rx_c);
                async move {
                    if let Ok(raw) =
                        decompress_payload(&body, crate::config::Compression::Snappy, 8 << 20)
                        && let Ok(req) = zm_core::wire::WriteRequest::decode(raw.as_slice())
                    {
                        let mut guard = rx.lock();
                        for ts in req.timeseries {
                            let name = ts
                                .labels
                                .iter()
                                .find(|l| l.name == "__name__")
                                .map(|l| l.value.clone())
                                .unwrap_or_default();
                            for s in ts.samples {
                                guard.push((name.clone(), s.value));
                            }
                        }
                    }
                    StatusCode::NO_CONTENT
                }
            }),
        );
        let rw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rw_addr = rw_listener.local_addr().unwrap();
        let rw_handle = tokio::spawn(async move {
            let _ = axum::serve(rw_listener, rw_srv).await;
        });

        let dir = tempdir().unwrap();
        let sd_path = dir.path().join("targets.json");
        std::fs::write(
            &sd_path,
            format!(r#"[{{"targets":["{exp_addr}"],"labels":{{"env":"prod"}}}}]"#),
        )
        .unwrap();

        let cfg = AgentConfig {
            spool_dir: dir.path().join("spool"),
            scrape_configs: vec![ScrapeConfig {
                job_name: "file-reload-job".into(),
                scrape_interval: Some(Duration::from_millis(100)),
                scrape_timeout: Some(Duration::from_millis(100)),
                file_sd_configs: vec![FileSdConfig {
                    files: vec![sd_path.to_string_lossy().into_owned()],
                    refresh_interval: Duration::from_secs(5),
                }],
                ..Default::default()
            }],
            remote_write: vec![RemoteWriteConfig {
                url: format!("http://{rw_addr}/api/v1/write"),
                protocol: RemoteWriteProtocol::V1,
                compression: Some(crate::config::Compression::Snappy),
                flush_interval: Duration::from_millis(30),
                max_block_samples: 50,
                ..Default::default()
            }],
            ..Default::default()
        };

        let stats = Arc::new(AgentStats::new());
        let pipeline = Arc::new(
            AgentPipeline::from_config_with_options(
                &cfg,
                Arc::clone(&stats),
                RemoteWriteOptions::default(),
            )
            .unwrap(),
        );
        let pipe_lock = Arc::new(RwLock::new(Arc::clone(&pipeline)));
        let (diff_tx, diff_rx) = mpsc::unbounded_channel();
        let sched =
            ScrapeScheduler::start(&cfg, Arc::clone(&pipe_lock), Arc::clone(&stats), diff_rx)
                .unwrap();
        let dm = DiscoveryManager::start(&cfg, Arc::clone(&stats), diff_tx).unwrap();

        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let ok = received
                    .lock()
                    .iter()
                    .any(|(n, v)| n == "reload_gauge" && *v == 42.0);
                if ok {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("initial file_sd scrape did not arrive");

        // Trigger 3 consecutive hot reloads -> target MUST stay active (never 0) and emit 0 STALE_NAN!
        for _ in 0..3 {
            sched.reload_jobs(&cfg).unwrap();
            dm.reload(&cfg).unwrap();
            assert_eq!(dm.snapshot_arc().total_active, 1);
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
        pipeline.flush_fanout();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let stale_samples: Vec<(String, f64)> = received
            .lock()
            .iter()
            .filter(|(_, v)| is_stale_nan(*v))
            .cloned()
            .collect();
        assert!(
            stale_samples.is_empty(),
            "hot reload of live file_sd target emitted spurious STALE_NAN samples: {stale_samples:?}"
        );

        dm.shutdown().await;
        sched.shutdown().await;
        pipeline.shutdown().await;
        exp_handle.abort();
        rw_handle.abort();
    }
}

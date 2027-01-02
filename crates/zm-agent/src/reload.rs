//! Serialized live hot configuration reload (`SIGHUP` + `POST /-/reload`) with strict
//! validate-before-swap, optional bearer authentication, 4 MiB cap, live `log_level` hook,
//! and atomic reload telemetry (`zeroagent_config_last_reload_successful`,
//! `zeroagent_config_reloads_total`).

use crate::AgentPipeline;
use crate::config::AgentConfig;
use crate::http_util::{constant_time_eq, read_secret_file, validate_log_filter};
use crate::remotewrite::RemoteWriteOptions;
use crate::scrape::scheduler::ScrapeScheduler;
use crate::scrape::sharding::TargetSharder;
use crate::sd::DiscoveryManager;
use crate::stats::AgentStats;
use anyhow::Result;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use tokio::sync::mpsc;

/// Strict maximum body or config file size accepted during live hot reload (4 MiB).
pub const MAX_RELOAD_BYTES: usize = 4 * 1024 * 1024;

type LogFilterHook = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;

static LOG_FILTER_HOOK: OnceLock<LogFilterHook> = OnceLock::new();
static ACTIVE_LOG_FILTER: LazyLock<RwLock<String>> =
    LazyLock::new(|| RwLock::new("info".to_owned()));

/// Register the process-wide `tracing_subscriber::reload` handler (called once by `zeroagent` main).
pub fn register_log_filter_handler(handler: LogFilterHook) {
    let _ = LOG_FILTER_HOOK.set(handler);
}

/// Return the currently active log filter string.
pub fn active_log_filter() -> String {
    ACTIVE_LOG_FILTER.read().clone()
}

/// Validate and apply a live log filter string via the registered `tracing_subscriber::reload` handle.
pub fn apply_log_filter(filter: &str) -> Result<()> {
    validate_log_filter(filter)?;
    if let Some(hook) = LOG_FILTER_HOOK.get() {
        hook(filter)?;
    }
    *ACTIVE_LOG_FILTER.write() = filter.trim().to_owned();
    Ok(())
}

/// Structured status snapshot of the most recent reload state.
#[derive(Debug, Clone, Serialize)]
pub struct ReloadStatusInfo {
    pub config_path: Option<String>,
    pub reloads_total: u64,
    pub reload_errors_total: u64,
    pub last_reload_successful: bool,
    pub last_error: Option<String>,
    pub active_log_level: String,
}

/// Unified live `zeroagent` runtime owning config, SD, pull scraper, edge pipeline,
/// reload mutex, and readiness state.
pub struct AgentRuntime {
    reload_lock: tokio::sync::Mutex<()>,
    config_path: RwLock<Option<PathBuf>>,
    config: Arc<RwLock<AgentConfig>>,
    pipeline: Arc<RwLock<Arc<AgentPipeline>>>,
    discovery: Arc<DiscoveryManager>,
    scheduler: Arc<ScrapeScheduler>,
    stats: Arc<AgentStats>,
    ready: Arc<AtomicBool>,
    last_reload_error: Mutex<Option<String>>,
}

impl AgentRuntime {
    /// Start the full collector runtime (Pipeline + ScrapeScheduler + DiscoveryManager).
    pub fn start(cfg: AgentConfig, config_path: Option<PathBuf>) -> Result<Arc<Self>> {
        Self::start_with_options(cfg, config_path, RemoteWriteOptions::default())
    }

    /// Start the runtime with custom [`RemoteWriteOptions`] (useful for deterministic tests).
    pub fn start_with_options(
        cfg: AgentConfig,
        config_path: Option<PathBuf>,
        rw_opts: RemoteWriteOptions,
    ) -> Result<Arc<Self>> {
        cfg.validate()?;
        if let Some(ref lvl) = cfg.log_level {
            validate_log_filter(lvl)?;
        }
        let _ = TargetSharder::from_config(&cfg.cluster)?;

        let stats = Arc::new(AgentStats::new());
        let pipeline = Arc::new(AgentPipeline::from_config_with_options(
            &cfg,
            Arc::clone(&stats),
            rw_opts,
        )?);
        let pipe_lock = Arc::new(RwLock::new(Arc::clone(&pipeline)));
        let (diff_tx, diff_rx) = mpsc::unbounded_channel();

        let scheduler =
            ScrapeScheduler::start(&cfg, Arc::clone(&pipe_lock), Arc::clone(&stats), diff_rx)?;
        let discovery = DiscoveryManager::start(&cfg, Arc::clone(&stats), diff_tx)?;

        if let Some(ref lvl) = cfg.log_level {
            let _ = apply_log_filter(lvl);
        }

        Ok(Arc::new(Self {
            reload_lock: tokio::sync::Mutex::new(()),
            config_path: RwLock::new(config_path),
            config: Arc::new(RwLock::new(cfg)),
            pipeline: pipe_lock,
            discovery,
            scheduler,
            stats,
            ready: Arc::new(AtomicBool::new(true)),
            last_reload_error: Mutex::new(None),
        }))
    }

    pub fn config(&self) -> AgentConfig {
        self.config.read().clone()
    }

    pub fn pipeline_handle(&self) -> Arc<RwLock<Arc<AgentPipeline>>> {
        Arc::clone(&self.pipeline)
    }

    pub fn pipeline(&self) -> Arc<AgentPipeline> {
        Arc::clone(&*self.pipeline.read())
    }

    pub fn discovery(&self) -> &Arc<DiscoveryManager> {
        &self.discovery
    }

    pub fn scheduler(&self) -> &Arc<ScrapeScheduler> {
        &self.scheduler
    }

    pub fn stats(&self) -> &Arc<AgentStats> {
        &self.stats
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn reload_status(&self) -> ReloadStatusInfo {
        ReloadStatusInfo {
            config_path: self
                .config_path
                .read()
                .as_ref()
                .map(|p| p.display().to_string()),
            reloads_total: self.stats.config_reloads_total.load(Ordering::Relaxed),
            reload_errors_total: self
                .stats
                .config_reload_errors_total
                .load(Ordering::Relaxed),
            last_reload_successful: self
                .stats
                .config_last_reload_success
                .load(Ordering::Relaxed)
                == 1,
            last_error: self.last_reload_error.lock().clone(),
            active_log_level: active_log_filter(),
        }
    }

    /// Verify optional bearer auth for `POST /-/reload` when `admin_bearer_token` or
    /// `auth_token_file` is configured.
    pub fn authorize_reload(
        &self,
        headers: &HeaderMap,
    ) -> std::result::Result<(), (StatusCode, String)> {
        let cfg = self.config.read().clone();
        let expected = if let Some(ref path) = cfg.auth_token_file {
            match read_secret_file(path) {
                Ok(tok) if !tok.is_empty() => Some(tok),
                Ok(_) => None,
                Err(err) => {
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("failed reading auth_token_file: {err}"),
                    ));
                }
            }
        } else {
            cfg.admin_bearer_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };

        let Some(expected_tok) = expected else {
            return Ok(());
        };

        let provided = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| {
                raw.strip_prefix("Bearer ")
                    .or_else(|| raw.strip_prefix("bearer "))
            })
            .map(str::trim);

        match provided {
            Some(tok) if constant_time_eq(tok.as_bytes(), expected_tok.as_bytes()) => Ok(()),
            _ => Err((
                StatusCode::UNAUTHORIZED,
                "invalid or missing Bearer token for /-/reload".to_owned(),
            )),
        }
    }

    /// Reload configuration from the configured YAML file on disk (`SIGHUP` or empty `POST /-/reload`).
    pub async fn reload_from_disk(&self) -> std::result::Result<(), (StatusCode, String)> {
        let _guard = self.reload_lock.lock().await;
        let path = self.config_path.read().clone().ok_or_else(|| {
            self.record_failure("no config file path configured for disk reload");
            (
                StatusCode::BAD_REQUEST,
                "no config file path configured; provide a YAML/JSON body to POST /-/reload"
                    .to_owned(),
            )
        })?;
        let raw = read_bounded_reload_file(&path).inspect_err(|e| {
            self.record_failure(&e.1);
        })?;
        self.apply_raw_reload_locked(&raw).await
    }

    /// Reload configuration from an HTTP request body (empty body triggers disk reload).
    pub async fn reload_from_http(
        &self,
        headers: &HeaderMap,
        body: &Bytes,
    ) -> std::result::Result<(), (StatusCode, String)> {
        self.authorize_reload(headers)?;
        if body.len() > MAX_RELOAD_BYTES {
            self.record_failure("reload body exceeds 4 MiB limit");
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "reload payload exceeds {} MiB limit",
                    MAX_RELOAD_BYTES >> 20
                ),
            ));
        }
        if body.iter().all(|b| b.is_ascii_whitespace()) {
            return self.reload_from_disk().await;
        }
        let _guard = self.reload_lock.lock().await;
        self.apply_raw_reload_locked(body).await
    }

    async fn apply_raw_reload_locked(
        &self,
        raw: &[u8],
    ) -> std::result::Result<(), (StatusCode, String)> {
        let text = std::str::from_utf8(raw).map_err(|_| {
            let msg = "reload payload is not valid UTF-8".to_owned();
            self.record_failure(&msg);
            (StatusCode::BAD_REQUEST, msg)
        })?;

        let current = self.config.read().clone();
        let mut next = parse_reload_payload(text, &current).map_err(|err| {
            let msg = format!("failed parsing reload config: {err}");
            self.record_failure(&msg);
            (StatusCode::BAD_REQUEST, msg)
        })?;

        // Preserve immutable listener / storage paths across live hot reloads.
        preserve_immutable_fields(&mut next, &current);

        // Strict validate-before-swap (schema, URLs, regexes, sharding bounds, log filter).
        if let Err(err) = validate_reload_candidate(&next) {
            let msg = format!("invalid reload configuration: {err}");
            self.record_failure(&msg);
            return Err((StatusCode::UNPROCESSABLE_ENTITY, msg));
        }

        // Determine if Remote Write fanout needs rebuilding.
        let rw_changed = serde_json::to_string(&current.remote_write).ok()
            != serde_json::to_string(&next.remote_write).ok();

        let pipe = self.pipeline();
        if let Err(err) = pipe
            .reload_from_config(&next, rw_changed, &current.remote_write)
            .await
        {
            let msg = format!("failed applying pipeline reload: {err}");
            self.record_failure(&msg);
            return Err((StatusCode::INTERNAL_SERVER_ERROR, msg));
        }

        // Update scrape jobs BEFORE discovery emits diffs for newly added/updated jobs.
        if let Err(err) = self.scheduler.reload_jobs(&next) {
            let msg = format!("failed reloading scrape jobs: {err}");
            self.record_failure(&msg);
            return Err((StatusCode::INTERNAL_SERVER_ERROR, msg));
        }
        if let Err(err) = self.discovery.reload(&next) {
            let msg = format!("failed reloading service discovery: {err}");
            self.record_failure(&msg);
            return Err((StatusCode::INTERNAL_SERVER_ERROR, msg));
        }

        if let Some(ref lvl) = next.log_level
            && let Err(err) = apply_log_filter(lvl)
        {
            let msg = format!("failed applying live log_level: {err}");
            self.record_failure(&msg);
            return Err((StatusCode::UNPROCESSABLE_ENTITY, msg));
        }

        *self.config.write() = next;
        self.record_success();
        Ok(())
    }

    fn record_success(&self) {
        self.stats
            .config_reloads_total
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .config_last_reload_success
            .store(1, Ordering::Relaxed);
        *self.last_reload_error.lock() = None;
    }

    fn record_failure(&self, err: &str) {
        self.stats
            .config_reloads_total
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .config_reload_errors_total
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .config_last_reload_success
            .store(0, Ordering::Relaxed);
        *self.last_reload_error.lock() = Some(err.to_owned());
    }

    /// Gracefully shut down SD, Scraper, and Edge Pipeline (flushing all spooled queues).
    pub async fn shutdown(&self) {
        self.set_ready(false);
        self.discovery.shutdown().await;
        self.scheduler.shutdown().await;
        let pipe = self.pipeline();
        pipe.shutdown().await;
    }
}

fn read_bounded_reload_file(path: &Path) -> std::result::Result<Vec<u8>, (StatusCode, String)> {
    let file = std::fs::File::open(path).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("failed opening config file {}: {e}", path.display()),
        )
    })?;
    let meta = file.metadata().map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("failed stating config file {}: {e}", path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("config path {} is not a regular file", path.display()),
        ));
    }
    if meta.len() > MAX_RELOAD_BYTES as u64 {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "config file {} exceeds {} MiB reload limit",
                path.display(),
                MAX_RELOAD_BYTES >> 20
            ),
        ));
    }
    let mut raw = Vec::with_capacity((meta.len() as usize).min(MAX_RELOAD_BYTES));
    file.take((MAX_RELOAD_BYTES + 1) as u64)
        .read_to_end(&mut raw)
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                format!("failed reading config file {}: {e}", path.display()),
            )
        })?;
    if raw.len() > MAX_RELOAD_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "config file {} exceeds {} MiB reload limit",
                path.display(),
                MAX_RELOAD_BYTES >> 20
            ),
        ));
    }
    Ok(raw)
}

/// Parse either a full `AgentConfig` YAML/JSON document OR a lightweight partial patch
/// (e.g. `{"log_level": "debug"}`) merged onto `current`.
fn parse_reload_payload(text: &str, current: &AgentConfig) -> Result<AgentConfig> {
    let val: serde_yaml_ng::Value = serde_yaml_ng::from_str(text)?;
    if let Some(map) = val.as_mapping() {
        // If body only specifies `log_level` (partial runtime patch from UI), merge cleanly!
        let only_log_level =
            map.len() == 1 && map.contains_key(serde_yaml_ng::Value::String("log_level".into()));
        if only_log_level {
            let mut next = current.clone();
            next.log_level = map
                .get(serde_yaml_ng::Value::String("log_level".into()))
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            return Ok(next);
        }
    }
    let cfg: AgentConfig = serde_yaml_ng::from_value(val)?;
    Ok(cfg)
}

fn preserve_immutable_fields(next: &mut AgentConfig, current: &AgentConfig) {
    next.http_addr = current.http_addr;
    next.grpc_addr = current.grpc_addr;
    next.graphite_addr = current.graphite_addr;
    next.opentsdb_addr = current.opentsdb_addr;
    next.spool_dir = current.spool_dir.clone();
    next.io_engine = current.io_engine.clone();
}

fn validate_reload_candidate(cfg: &AgentConfig) -> Result<()> {
    cfg.validate()?;
    if let Some(ref lvl) = cfg.log_level {
        validate_log_filter(lvl)?;
    }
    let _ = TargetSharder::from_config(&cfg.cluster)?;
    Ok(())
}

/// Axum HTTP handler for `POST /-/reload`.
pub async fn handle_http_reload(
    runtime: Arc<AgentRuntime>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match runtime.reload_from_http(&headers, &body).await {
        Ok(()) => {
            let json = serde_json::json!({
                "status": "success",
                "reload": runtime.reload_status(),
            });
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                json.to_string(),
            )
                .into_response()
        }
        Err((status, msg)) => {
            let json = serde_json::json!({
                "status": "error",
                "error": msg,
                "reload": runtime.reload_status(),
            });
            (
                status,
                [(header::CONTENT_TYPE, "application/json")],
                json.to_string(),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ScrapeConfig, StaticConfig};
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    #[tokio::test]
    async fn hot_reload_validates_enforces_auth_updates_targets_and_log_level() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("zeroagent.yaml");
        let spool_dir = dir.path().join("spool");

        let initial_yaml = format!(
            r#"
spool_dir: "{}"
log_level: info
admin_bearer_token: "reload-secret-xyz"
scrape_configs:
  - job_name: app
    static_configs:
      - targets: ["127.0.0.1:9100"]
"#,
            spool_dir.display()
        );
        std::fs::write(&cfg_path, &initial_yaml).unwrap();

        let cfg = AgentConfig::from_file(&cfg_path).unwrap();
        let rt = AgentRuntime::start(cfg, Some(cfg_path.clone())).unwrap();
        assert_eq!(rt.discovery().snapshot().total_active, 1);

        // Unauthorized reload rejected with 401.
        let empty_headers = HeaderMap::new();
        let res = rt.reload_from_http(&empty_headers, &Bytes::new()).await;
        assert_eq!(res.unwrap_err().0, StatusCode::UNAUTHORIZED);

        // Authorized reload with invalid config rejected (422) keeping previous config live!
        let mut auth_headers = HeaderMap::new();
        auth_headers.insert(
            header::AUTHORIZATION,
            "Bearer reload-secret-xyz".parse().unwrap(),
        );
        let bad_body = Bytes::from_static(b"log_level: not_a_valid_level\n");
        let res = rt.reload_from_http(&auth_headers, &bad_body).await;
        assert_eq!(res.unwrap_err().0, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!rt.reload_status().last_reload_successful);
        assert_eq!(rt.discovery().snapshot().total_active, 1);

        // Update file on disk adding a second target and switching log_level -> debug, then trigger disk reload!
        let updated_yaml = format!(
            r#"
spool_dir: "{}"
log_level: debug
admin_bearer_token: "reload-secret-xyz"
scrape_configs:
  - job_name: app
    static_configs:
      - targets: ["127.0.0.1:9100", "127.0.0.1:9101"]
"#,
            spool_dir.display()
        );
        std::fs::write(&cfg_path, &updated_yaml).unwrap();
        rt.reload_from_http(&auth_headers, &Bytes::new())
            .await
            .unwrap();

        assert!(rt.reload_status().last_reload_successful);
        assert_eq!(rt.reload_status().active_log_level, "debug");
        assert_eq!(rt.discovery().snapshot().total_active, 2);
        let prom = rt.pipeline().render_metrics();
        assert!(prom.contains("zeroagent_config_last_reload_successful 1\n"));
        assert!(prom.contains("zeroagent_config_reloads_total 2\n"));

        let _ = (
            ScrapeConfig::default(),
            StaticConfig::default(),
            BTreeMap::<String, String>::new(),
        );
        rt.shutdown().await;
    }

    #[tokio::test]
    async fn hot_reload_swaps_remote_write_targets_safely_releasing_spool_lock() {
        let dir = tempdir().unwrap();
        let cfg_path = dir.path().join("rw.yaml");
        let spool_dir = dir.path().join("spool");

        let yaml1 = format!(
            r#"
spool_dir: "{}"
remote_write:
  - url: "http://127.0.0.1:18428/api/v1/write"
    bearer_token: "tok-v1"
    protocol: v2
"#,
            spool_dir.display()
        );
        std::fs::write(&cfg_path, &yaml1).unwrap();
        let cfg = AgentConfig::from_file(&cfg_path).unwrap();
        let rt = AgentRuntime::start(cfg, Some(cfg_path.clone())).unwrap();
        assert_eq!(rt.pipeline().remotewrite_statuses().len(), 1);

        // Rotate token on the SAME URL (must cleanly release .spool.lock and reopen ZMSPOOL1!).
        let yaml2 = format!(
            r#"
spool_dir: "{}"
remote_write:
  - url: "http://127.0.0.1:18428/api/v1/write"
    bearer_token: "tok-v2"
    protocol: v2
"#,
            spool_dir.display()
        );
        std::fs::write(&cfg_path, &yaml2).unwrap();
        rt.reload_from_disk().await.unwrap();
        assert!(rt.reload_status().last_reload_successful);
        assert_eq!(rt.pipeline().remotewrite_statuses().len(), 1);

        rt.shutdown().await;
    }
}

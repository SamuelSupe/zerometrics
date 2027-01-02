//! Live hot configuration reload (`SIGHUP` + `POST /-/reload`) with strict validate-before-swap.
use super::{
    access::{Access, Backend},
    *,
};
use crate::config::{
    CardinalityConfig, Config, ExemplarConfig, RuntimeControls, validate_log_filter,
};
use crate::tenant::{Auth, AuthMode, NodeResources};
use parking_lot::RwLock;
use serde::Deserialize;
use std::fmt::Write as _;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, OnceLock};

/// Hard ceiling (4 MiB) on both HTTP reload request bodies and disk config reloads.
pub const MAX_RELOAD_BYTES: usize = 4 << 20;

type LogFilterHook = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;

static LOG_FILTER_HOOK: OnceLock<LogFilterHook> = OnceLock::new();
static ACTIVE_LOG_FILTER: LazyLock<RwLock<String>> = LazyLock::new(|| RwLock::new(String::new()));

/// Register the process-wide tracing reload handler (invoked once by `zerometrics::runtime::init`).
pub fn register_log_filter_handler(handler: LogFilterHook) {
    let _ = LOG_FILTER_HOOK.set(handler);
}

/// Return the last successfully applied runtime log filter (if any).
pub fn active_log_filter() -> String {
    ACTIVE_LOG_FILTER.read().clone()
}

/// Validate and apply a live log filter string (e.g. `"debug"`, `"zm_http=debug,zm_storage=info"`).
pub fn apply_log_filter(filter: &str) -> Result<()> {
    validate_log_filter(filter)?;
    if let Some(hook) = LOG_FILTER_HOOK.get() {
        hook(filter)?;
    }
    *ACTIVE_LOG_FILTER.write() = filter.trim().to_owned();
    Ok(())
}

/// Thread-safe reload state and Prometheus telemetry counters.
pub struct ReloadState {
    reload_lock: Mutex<()>,
    config_path: RwLock<Option<PathBuf>>,
    last_ok: AtomicBool,
    last_success_ts: AtomicI64,
    reloads_total: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl ReloadState {
    pub fn new(config_path: Option<PathBuf>) -> Self {
        Self {
            reload_lock: Mutex::new(()),
            config_path: RwLock::new(config_path),
            last_ok: AtomicBool::new(true),
            last_success_ts: AtomicI64::new(now_ms() / 1000),
            reloads_total: AtomicU64::new(0),
            last_error: Mutex::new(None),
        }
    }

    pub fn set_config_path(&self, path: Option<PathBuf>) {
        *self.config_path.write() = path;
    }

    pub fn config_path(&self) -> Option<PathBuf> {
        self.config_path.read().clone()
    }

    pub fn last_ok(&self) -> bool {
        self.last_ok.load(Relaxed)
    }

    pub fn last_success_ts(&self) -> i64 {
        self.last_success_ts.load(Relaxed)
    }

    pub fn reloads_total(&self) -> u64 {
        self.reloads_total.load(Relaxed)
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().clone()
    }

    pub fn record_success(&self) {
        self.reloads_total.fetch_add(1, Relaxed);
        self.last_ok.store(true, Relaxed);
        self.last_success_ts.store(now_ms() / 1000, Relaxed);
        *self.last_error.lock() = None;
    }

    pub fn record_failure(&self, err: &str) {
        self.reloads_total.fetch_add(1, Relaxed);
        self.last_ok.store(false, Relaxed);
        *self.last_error.lock() = Some(err.to_owned());
    }

    pub fn prometheus_metrics(&self) -> String {
        let mut out = String::with_capacity(256);
        let _ = writeln!(
            out,
            "# TYPE zerometrics_config_last_reload_successful gauge\nzerometrics_config_last_reload_successful {}",
            u8::from(self.last_ok())
        );
        let _ = writeln!(
            out,
            "# TYPE zerometrics_config_last_reload_success_timestamp_seconds gauge\nzerometrics_config_last_reload_success_timestamp_seconds {}",
            self.last_success_ts()
        );
        let _ = writeln!(
            out,
            "# TYPE zerometrics_config_reloads_total counter\nzerometrics_config_reloads_total {}",
            self.reloads_total()
        );
        out
    }
}

/// Optional explicit JSON/YAML runtime patch body accepted by `POST /-/reload`.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReloadPatch {
    pub log_level: Option<String>,
    pub exemplars: Option<ExemplarConfig>,
    pub cardinality: Option<CardinalityConfig>,
    pub auth: Option<Auth>,
    pub node_resources: Option<NodeResources>,
    pub slow_query_ms: Option<u64>,
    pub query_timeout_ms: Option<u64>,
    pub query_history: Option<usize>,
    pub query_memory_mib: Option<usize>,
    pub query_max_series: Option<usize>,
    pub query_concurrency: Option<usize>,
    pub query_result_cache: Option<bool>,
    pub batch_queries: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct ReloadError {
    pub status: SC,
    pub message: String,
}

impl ReloadError {
    fn bad(msg: impl Display) -> Self {
        Self {
            status: SC::BAD_REQUEST,
            message: msg.to_string(),
        }
    }
    fn invalid(msg: impl Display) -> Self {
        Self {
            status: SC::UNPROCESSABLE_ENTITY,
            message: msg.to_string(),
        }
    }
    fn too_large(msg: impl Display) -> Self {
        Self {
            status: SC::PAYLOAD_TOO_LARGE,
            message: msg.to_string(),
        }
    }
}

fn read_bounded_file(path: &Path) -> Result<Vec<u8>, ReloadError> {
    let file = std::fs::File::open(path)
        .map_err(|e| ReloadError::bad(format!("failed to open {}: {e}", path.display())))?;
    let meta = file
        .metadata()
        .map_err(|e| ReloadError::bad(format!("failed to stat {}: {e}", path.display())))?;
    if !meta.is_file() {
        return Err(ReloadError::bad(format!(
            "config path {} is not a regular file",
            path.display()
        )));
    }
    if meta.len() > MAX_RELOAD_BYTES as u64 {
        return Err(ReloadError::too_large(format!(
            "config file {} exceeds {} MiB reload limit",
            path.display(),
            MAX_RELOAD_BYTES >> 20
        )));
    }
    let mut raw = Vec::with_capacity((meta.len() as usize).min(MAX_RELOAD_BYTES));
    file.take((MAX_RELOAD_BYTES + 1) as u64)
        .read_to_end(&mut raw)
        .map_err(|e| ReloadError::bad(format!("failed to read {}: {e}", path.display())))?;
    if raw.len() > MAX_RELOAD_BYTES {
        return Err(ReloadError::too_large(format!(
            "config file {} exceeds {} MiB reload limit",
            path.display(),
            MAX_RELOAD_BYTES >> 20
        )));
    }
    Ok(raw)
}

fn validate_transport_auth_mode(
    startup_mode: AuthMode,
    next_mode: AuthMode,
) -> Result<(), ReloadError> {
    let startup_mtls = startup_mode == AuthMode::TrustedGatewayMtls;
    let next_mtls = next_mode == AuthMode::TrustedGatewayMtls;
    if startup_mtls != next_mtls {
        return Err(ReloadError::invalid(
            "auth.mode cannot switch to/from trusted_gateway_mtls during live reload; restart required",
        ));
    }
    Ok(())
}

fn validate_node_resources(r: &NodeResources, min_tenants: usize) -> Result<()> {
    let ok_r = (1..=120_000).contains(&r.query_timeout_ms)
        && (1..=65_536).contains(&r.query_queue_capacity)
        && (1..=1000).contains(&r.query_history)
        && r.slow_query_ms <= 86_400_000
        && (1..=1024).contains(&r.archive_upload_concurrency)
        && (1..=1024).contains(&r.cold_read_concurrency)
        && r.index_cache_mib <= 65_536
        && r.disk_cache_gib <= 1_048_576
        && (1..=1024).contains(&r.archive_block_kib)
        && r.archive_range_kib <= 65_536
        && (1..=512).contains(&r.archive_target_mib)
        && r.max_open_tenants >= min_tenants.max(1);
    let durs = [
        r.max_temporary_read,
        r.gc_grace,
        r.deletion_grace,
        r.archive_max_wait,
    ];
    ensure!(
        ok_r && durs.iter().all(|t| t.as_millis() < i64::MAX as u128),
        "invalid node resources"
    );
    Ok(())
}

fn preserve_immutable_fields(next: &mut Config, current: &Config) {
    next.data_dir = current.data_dir.clone();
    next.http_addr = current.http_addr;
    next.grpc_addr = current.grpc_addr;
    next.wal = current.wal;
    next.io_engine = current.io_engine;
    next.verify_segments = current.verify_segments;
    next.segment_compression = current.segment_compression;
    next.expected_series = current.expected_series;
    next.checkpoint_points = current.checkpoint_points;
    next.zerolang = current.zerolang;
}

fn apply_patch_to_config(base: &Config, patch: ReloadPatch) -> Config {
    let mut next = base.clone();
    if let Some(level) = patch.log_level {
        next.log_level = Some(level);
    }
    if let Some(ex) = patch.exemplars {
        next.exemplars = ex;
    }
    if let Some(card) = patch.cardinality {
        next.cardinality = card;
    }
    if let Some(auth) = patch.auth {
        next.platform.auth = auth;
    }
    if let Some(nr) = patch.node_resources {
        next.platform.node_resources = nr;
    }
    if let Some(v) = patch.slow_query_ms {
        next.platform.node_resources.slow_query_ms = v;
    }
    if let Some(v) = patch.query_timeout_ms {
        next.platform.node_resources.query_timeout_ms = v;
    }
    if let Some(v) = patch.query_history {
        next.platform.node_resources.query_history = v;
    }
    if let Some(v) = patch.query_memory_mib {
        next.query_memory_mib = v;
    }
    if let Some(v) = patch.query_max_series {
        next.query_max_series = v;
    }
    if let Some(v) = patch.query_concurrency {
        next.query_concurrency = v;
    }
    if let Some(v) = patch.query_result_cache {
        next.query_result_cache = v;
    }
    if let Some(v) = patch.batch_queries {
        next.batch_queries = v;
    }
    next
}

fn parse_full_config_bytes(raw: &[u8]) -> Result<Config> {
    let val: serde_yaml_ng::Value = serde_yaml_ng::from_slice(raw)?;
    ensure!(
        ["backfill_window", "raw_retention", "raw_storage", "tiers"]
            .iter()
            .all(|k| val.get(*k).is_none()),
        "backfill_window, raw_retention, raw_storage and tiers belong under tenants[].policy"
    );
    Ok(serde_yaml_ng::from_value(val)?)
}

fn trim_body(body: Option<&[u8]>) -> Option<&[u8]> {
    let b = body?;
    let s = b.iter().position(|c| !c.is_ascii_whitespace())?;
    let e = b.iter().rposition(|c| !c.is_ascii_whitespace())? + 1;
    Some(&b[s..e])
}

/// Strict validate-before-swap config reload.
///
/// Supports BOTH:
/// - Reloading from `--config <path>` on disk when `body` is `None`/empty (`SIGHUP` or empty `POST /-/reload`)
/// - Explicit admin JSON/YAML runtime patch or full config when `body` is non-empty
///
/// Any parse or validation error leaves live state 100% untouched.
pub fn reload_config(access: &Access, body: Option<&[u8]>) -> Result<Value, ReloadError> {
    let _guard = access.reload.reload_lock.lock();
    reload_config_locked(access, body)
}

fn reload_config_locked(access: &Access, body: Option<&[u8]>) -> Result<Value, ReloadError> {
    if let Some(b) = body
        && b.len() > MAX_RELOAD_BYTES
    {
        return Err(ReloadError::too_large(format!(
            "reload payload exceeds {} MiB limit",
            MAX_RELOAD_BYTES >> 20
        )));
    }
    let raw = trim_body(body);
    match &access.backend {
        Backend::Local(local) => reload_local(access, local, raw),
        Backend::Cluster(hub) => reload_cluster(access, hub, raw),
    }
}

fn reload_local(
    access: &Access,
    local: &Arc<crate::tenant::local::Local>,
    raw: Option<&[u8]>,
) -> Result<Value, ReloadError> {
    let current = local.live_config();
    let mut next = if let Some(bytes) = raw {
        match serde_yaml_ng::from_slice::<ReloadPatch>(bytes) {
            Ok(patch) => apply_patch_to_config(&current, patch),
            Err(patch_err) => {
                let mut full = parse_full_config_bytes(bytes).map_err(|full_err| {
                    ReloadError::bad(format!(
                        "invalid reload payload (patch: {patch_err}; full config: {full_err})"
                    ))
                })?;
                if full.cluster_id.is_empty() {
                    full.cluster_id = current.cluster_id.clone();
                } else if !current.cluster_id.is_empty() && full.cluster_id != current.cluster_id {
                    return Err(ReloadError::invalid(
                        "cluster_id cannot be changed during live reload",
                    ));
                }
                preserve_immutable_fields(&mut full, &current);
                full
            }
        }
    } else {
        let path = access
            .reload
            .config_path()
            .ok_or_else(|| ReloadError::bad("no --config file path configured for reload"))?;
        let raw_file = read_bounded_file(&path)?;
        let mut loaded = parse_full_config_bytes(&raw_file)
            .map_err(|e| ReloadError::bad(format!("failed to parse config file: {e:#}")))?;
        if !current.cluster_id.is_empty() && loaded.cluster_id != current.cluster_id {
            return Err(ReloadError::invalid(
                "cluster_id cannot be changed during live reload",
            ));
        }
        preserve_immutable_fields(&mut loaded, &current);
        loaded
    };

    // Never allow switching to/from transport-level mTLS mode without restarting listener.
    validate_transport_auth_mode(access.platform().auth.mode, next.platform.auth.mode)?;

    // Keep auth mode / tenant header invariants explicit and validated before mutating live state.
    next.validate().map_err(ReloadError::invalid)?;
    next.platform
        .validate(&next.cluster_id, &next)
        .map_err(ReloadError::invalid)?;
    RuntimeControls::from_config(&next)
        .validate()
        .map_err(ReloadError::invalid)?;
    if let Some(level) = &next.log_level {
        validate_log_filter(level).map_err(ReloadError::invalid)?;
    }

    // Build and validate the replacement Verifier BEFORE mutating any live state.
    let current_verifier = access.verifier.read().clone();
    let next_verifier = current_verifier
        .reload(&next.platform.auth)
        .map_err(ReloadError::invalid)?;

    // Validation succeeded: atomically swap live state!
    let updated_tenants = local
        .update_runtime_config(&next)
        .map_err(ReloadError::invalid)?;
    *access.verifier.write() = Arc::new(next_verifier);
    *access.node_resources.write() = next.platform.node_resources.clone();
    access.rebalance_all();
    if let Some(level) = &next.log_level {
        let _ = apply_log_filter(level);
    }
    next.data_dir = "<redacted>".into();

    Ok(json!({
        "reloaded": true,
        "source": if raw.is_some() { "request" } else { "file" },
        "tenantsUpdated": updated_tenants,
        "logLevel": next.log_level,
        "exemplars": next.exemplars,
        "cardinality": next.cardinality,
        "slowQueryMs": next.platform.node_resources.slow_query_ms,
        "queryTimeoutMs": next.platform.node_resources.query_timeout_ms,
        "queryHistory": next.platform.node_resources.query_history,
    }))
}

fn reload_cluster(
    access: &Access,
    hub: &Arc<Hub>,
    raw: Option<&[u8]>,
) -> Result<Value, ReloadError> {
    let dep = hub.deployment();
    let mut next_nr = access.node_resources.read().clone();
    let mut next_log: Option<String> = None;
    let mut next_auth: Option<Auth> = None;

    let bytes = if let Some(b) = raw {
        b.to_vec()
    } else {
        let path = access
            .reload
            .config_path()
            .ok_or_else(|| ReloadError::bad("no --config file path configured for reload"))?;
        read_bounded_file(&path)?
    };

    if raw.is_some() {
        let patch: ReloadPatch = serde_yaml_ng::from_slice(&bytes)
            .map_err(|e| ReloadError::bad(format!("invalid cluster reload patch: {e}")))?;
        next_log = patch.log_level;
        next_auth = patch.auth;
        if let Some(nr) = patch.node_resources {
            next_nr = nr;
        }
        if let Some(v) = patch.slow_query_ms {
            next_nr.slow_query_ms = v;
        }
        if let Some(v) = patch.query_timeout_ms {
            next_nr.query_timeout_ms = v;
        }
        if let Some(v) = patch.query_history {
            next_nr.query_history = v;
        }
    } else {
        let val: serde_yaml_ng::Value = serde_yaml_ng::from_slice(&bytes)
            .map_err(|e| ReloadError::bad(format!("invalid YAML config: {e}")))?;
        if let Some(lvl) = val.get("log_level").and_then(|v| v.as_str()) {
            next_log = Some(lvl.to_owned());
        }
        if let Some(nr_val) = val.get("node_resources") {
            next_nr = serde_yaml_ng::from_value(nr_val.clone())
                .map_err(|e| ReloadError::bad(format!("invalid node_resources: {e}")))?;
        }
        if let Some(auth_val) = val.get("auth") {
            let parsed_auth: Auth = serde_yaml_ng::from_value(auth_val.clone())
                .map_err(|e| ReloadError::bad(format!("invalid auth config: {e}")))?;
            next_auth = Some(parsed_auth);
        }
    }

    // Validate before mutating live state.
    validate_node_resources(&next_nr, dep.platform.tenants.len()).map_err(ReloadError::invalid)?;
    if let Some(level) = &next_log {
        validate_log_filter(level).map_err(ReloadError::invalid)?;
    }
    let next_verifier = if let Some(auth) = &next_auth {
        validate_transport_auth_mode(hub.platform().auth.mode, auth.mode)?;
        if !auth.tenant_header.eq_ignore_ascii_case("X-Scope-OrgID") {
            return Err(ReloadError::invalid("invalid tenant header"));
        }
        let cur_v = access.verifier.read().clone();
        Some(cur_v.reload(auth).map_err(ReloadError::invalid)?)
    } else {
        None
    };

    if let Some(v) = next_verifier {
        *access.verifier.write() = Arc::new(v);
    }
    *access.node_resources.write() = next_nr.clone();
    if let Some(level) = &next_log {
        let _ = apply_log_filter(level);
    }

    Ok(json!({
        "reloaded": true,
        "source": if raw.is_some() { "request" } else { "file" },
        "logLevel": next_log,
        "slowQueryMs": next_nr.slow_query_ms,
        "queryTimeoutMs": next_nr.query_timeout_ms,
        "queryHistory": next_nr.query_history,
    }))
}

/// Execute reload under the single-flight reload mutex and update Prometheus reload telemetry atomically.
pub fn execute_reload(access: &Access, body: Option<&[u8]>) -> Result<Value, ReloadError> {
    let _guard = access.reload.reload_lock.lock();
    match reload_config_locked(access, body) {
        Ok(mut val) => {
            access.reload.record_success();
            if let Some(obj) = val.as_object_mut() {
                obj.insert("reloadsTotal".into(), json!(access.reload.reloads_total()));
                obj.insert(
                    "lastReloadSuccessTimestampSeconds".into(),
                    json!(access.reload.last_success_ts()),
                );
            }
            Ok(val)
        }
        Err(err) => {
            access.reload.record_failure(&err.message);
            Err(err)
        }
    }
}

/// `POST /-/reload` HTTP handler (authenticated with `Action::Platform`).
pub(super) async fn handle_reload(S(i): S<Inlet>, b: Bytes) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    if b.len() > MAX_RELOAD_BYTES {
        return error(
            SC::PAYLOAD_TOO_LARGE,
            "bad_data",
            format!(
                "reload payload exceeds {} MiB limit",
                MAX_RELOAD_BYTES >> 20
            ),
        );
    }
    let access = i.access.clone();
    let body = (!b.is_empty()).then_some(b);
    let job = spawn_blocking(move || execute_reload(&access, body.as_deref()));
    match job.await {
        Ok(Ok(val)) => {
            tracing::info!("configuration reloaded via HTTP /-/reload");
            success(val)
        }
        Ok(Err(e)) => {
            tracing::warn!(error = %e.message, "HTTP /-/reload rejected");
            error(e.status, "bad_data", e.message)
        }
        Err(e) => error(SC::INTERNAL_SERVER_ERROR, "internal", e),
    }
}

/// Spawn a Unix `SIGHUP` signal listener that reloads configuration from disk without restarting.
#[cfg(unix)]
pub(crate) fn spawn_sighup(access: Arc<Access>) -> Option<tokio::task::JoinHandle<()>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut sig = match signal(SignalKind::hangup()) {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(%err, "failed to install SIGHUP reload handler");
            return None;
        }
    };
    Some(tokio::spawn(async move {
        while sig.recv().await.is_some() {
            let a = access.clone();
            match spawn_blocking(move || execute_reload(&a, None)).await {
                Ok(Ok(_)) => tracing::info!("configuration reloaded via SIGHUP"),
                Ok(Err(e)) => tracing::warn!(error = %e.message, "SIGHUP config reload failed"),
                Err(e) => tracing::warn!(error = %e, "SIGHUP reload worker failed"),
            }
        }
    }))
}

#[cfg(not(unix))]
pub(crate) fn spawn_sighup(_access: Arc<Access>) -> Option<tokio::task::JoinHandle<()>> {
    None
}

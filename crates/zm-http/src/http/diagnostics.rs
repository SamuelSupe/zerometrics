use super::*;
use crate::tenant::{Service, Store};
use std::fmt::Write;

const REDACTED: &str = "<redacted>";

fn sanitize_url(url: &str) -> String {
    if url.is_empty() {
        return String::new();
    }
    if url.starts_with("file://") {
        return format!("file://{REDACTED}");
    }
    let Some((scheme, rest)) = url.split_once("://") else {
        return REDACTED.into();
    };
    let (before_frag, _) = rest.split_once('#').unwrap_or((rest, ""));
    let (base, has_query) = match before_frag.split_once('?') {
        Some((b, q)) => (b, !q.is_empty()),
        None => (before_frag, false),
    };
    let (authority, path) = match base.find('/') {
        Some(idx) => (&base[..idx], &base[idx..]),
        None => (base, ""),
    };
    // Strip any embedded userinfo (e.g. `user:pass@host`) from authority.
    let clean_host = match authority.rsplit_once('@') {
        Some((_, host)) => host,
        None => authority,
    };
    if clean_host.is_empty() {
        return format!("{scheme}://{REDACTED}");
    }
    if has_query {
        format!("{scheme}://{clean_host}{path}?{REDACTED}")
    } else {
        format!("{scheme}://{clean_host}{path}")
    }
}

fn sanitize_store(store: &mut Store, tenant_id: TenantId) {
    if !store.credential_ref.as_os_str().is_empty() {
        store.credential_ref = REDACTED.into();
    }
    if store.read_credential_ref.is_some() {
        store.read_credential_ref = Some(REDACTED.into());
    }
    if store.delete_credential_ref.is_some() {
        store.delete_credential_ref = Some(REDACTED.into());
    }
    if store.encryption_key_ref.is_some() {
        store.encryption_key_ref = Some(REDACTED.into());
    }
    if !store.endpoint.is_empty() {
        store.endpoint = sanitize_url(&store.endpoint);
    }
    if store.service == Service::Fs && !store.root.is_empty() {
        store.root = REDACTED.into();
    }
    store.allowed_tenants.retain(|id| *id == tenant_id);
    for prev in &mut store.previous {
        sanitize_store(prev, tenant_id);
    }
}

fn sanitize_config(mut cfg: Config, tenant_id: TenantId) -> Config {
    cfg.data_dir = REDACTED.into();
    if !cfg.platform.auth.key_ref.as_os_str().is_empty() {
        cfg.platform.auth.key_ref = REDACTED.into();
    }
    if !cfg.platform.auth.identity_dir.as_os_str().is_empty() {
        cfg.platform.auth.identity_dir = REDACTED.into();
    }
    if !cfg.platform.auth.jwks_url.is_empty() {
        cfg.platform.auth.jwks_url = sanitize_url(&cfg.platform.auth.jwks_url);
    }
    if cfg.platform.node_resources.disk_cache_dir.is_some() {
        cfg.platform.node_resources.disk_cache_dir = Some(REDACTED.into());
    }
    if cfg.platform.node_resources.backup_dir.is_some() {
        cfg.platform.node_resources.backup_dir = Some(REDACTED.into());
    }
    // Strictly scope tenant and object-store entries to the calling tenant.
    cfg.platform.tenants.retain(|t| t.id == tenant_id);
    let bound: BTreeSet<String> = cfg
        .platform
        .tenants
        .iter()
        .filter_map(|t| t.storage_binding.clone())
        .collect();
    cfg.platform
        .object_stores
        .retain(|name, _| bound.contains(name));
    for store in cfg.platform.object_stores.values_mut() {
        sanitize_store(store, tenant_id);
    }
    cfg
}

pub(super) async fn buildinfo() -> Response {
    let d = json!({"version": "3.17.0", "revision": "09044a3c117f4690a75518ae0ef591a9c7181939", "product": "ZeroMetrics", "zerometricsVersion": env!("CARGO_PKG_VERSION")});
    success(d)
}
pub(super) async fn tsdb(S(i): S<Inlet>, RawQuery(r): RawQuery) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    let p = api::Params::parse(r, Bytes::new());
    let limit = match p.limit() {
        Ok(0) => 10,
        Ok(n) => n.min(1000),
        Err(e) => return bad(e),
    };
    let status = i.db().snapshot().tsdb_status(limit);
    let o = i.db().overview();
    let mut val = serde_json::to_value(&status).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.insert("storage".into(), json!(o));
    }
    success(val)
}
pub(super) async fn cardinality(S(i): S<Inlet>) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    success(i.db().snapshot().cardinality_status())
}
pub(super) async fn tiers(S(i): S<Inlet>) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    success(i.db().rollup_stats())
}
pub(super) async fn config(S(i): S<Inlet>) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    let cfg = sanitize_config(i.access.live_config(), i.context().grant.tenant);
    success(json!({"yaml": serde_yaml_ng::to_string(&cfg).unwrap_or_default()}))
}
pub(super) async fn checkpoint(S(i): S<Inlet>) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    match i.db().checkpoint().await {
        Ok(id) => success(json!({"checkpoint": id})),
        Err(e) => unavail("unavailable", e),
    }
}
macro_rules! emit_metrics {
    ($t:expr; $($k:ident $n:literal => $v:expr),* $(,)?) => {{
        $(let _ = writeln!($t, concat!("# TYPE zerometrics_", $n, " ", stringify!($k), "\nzerometrics_", $n, " {}"), $v);)*
    }};
}
pub(super) async fn metrics(S(i): S<Inlet>) -> Response {
    if i.context().is_label_restricted() {
        return Denied::Forbidden.into_response();
    }
    let (db, u) = (i.db(), zm_core::io_uring::metrics());
    let (o, s) = (db.overview(), db.stats());
    let ((hits, cb, sh), (live, slow)) = (i.lane.cache.usage(), i.lane.tracker.lock().counts());
    let (idx, qb) = (db.catalog(|c| c.indexed_on_open()), db.query_block_bytes());
    let ns = |v: &AtomicU64| v.load(Relaxed) as f64 / 1e9;
    let ld = |v: &AtomicU64| v.load(Relaxed);
    let mut t = String::with_capacity(3500);
    let rs = i.access.reload_state();
    emit_metrics!(&mut t;
        gauge "up" => u8::from(db.ready()), gauge "uptime_seconds" => i.access.started.elapsed().as_secs_f64(), gauge "recovery_seconds" => o.startup_ms as f64 / 1000., gauge "series" => o.series, gauge "index_recovered_series" => idx,
        counter "samples_inserted_total" => o.written, gauge "samples_recovered" => o.recovered, gauge "samples_durable" => o.durable, counter "samples_rejected_total" => o.rejected, counter "samples_duplicate_total" => o.duplicates,
        counter "samples_late_total" => o.late, gauge "queue_requests" => o.queued, gauge "queue_bytes" => o.queued_bytes, counter "queue_rejections_total" => ld(&s.busy), gauge "wal_active_bytes" => o.wal_bytes,
        counter "wal_appended_bytes_total" => ld(&s.wal_appended), counter "group_wait_seconds_total" => ns(&s.group_wait_ns), gauge "group_wait_max_seconds" => ns(&s.group_wait_max_ns), counter "wal_syncs_total" => ld(&s.wal_syncs), counter "wal_sync_seconds_total" => ns(&s.wal_sync_ns), gauge "wal_sync_max_seconds" => ns(&s.wal_sync_max_ns),
        gauge "wal_periodic_gap_seconds" => ns(&s.wal_periodic_gap_ns), gauge "wal_periodic_max_gap_seconds" => ns(&s.wal_periodic_max_gap_ns), counter "wal_periodic_missed_total" => ld(&s.wal_periodic_missed), counter "commits_total" => ld(&s.commits), counter "commit_seconds_total" => ns(&s.commit_ns),
        gauge "commit_max_seconds" => ns(&s.commit_max_ns), gauge "rotation_max_seconds" => ns(&s.rotation_max_ns), gauge "checkpoint_pending" => o.pending_checkpoints, counter "checkpoints_total" => ld(&s.checkpoint_count), gauge "head_points" => o.head_points,
        gauge "head_bytes" => o.head_bytes, gauge "block_bytes" => o.block_bytes, gauge "block_points" => o.block_points, gauge "blocks" => o.blocks, counter "merges_total" => o.merges,
        gauge "merge_pending_bytes" => o.merge_pending_bytes, gauge "merge_oldest_seconds" => o.merge_oldest_ms as f64 / 1000., counter "queries_total" => ld(&s.queries), counter "batch_queries_total" => ld(&s.batch_queries), counter "batch_fallbacks_total" => ld(&s.batch_fallbacks),
        counter "query_block_hits_total" => ld(&s.query_block_hits), counter "query_block_misses_total" => ld(&s.query_block_misses), gauge "query_block_cache_bytes" => qb, counter "range_cache_hits_total" => hits, counter "range_cache_shift_hits_total" => sh,
        gauge "range_cache_bytes" => cb, gauge "queries_active" => live, counter "queries_slow_total" => slow, counter "storage_errors_total" => ld(&s.write_errors), counter "query_errors_total" => ld(&s.query_errors),
        counter "query_seconds_total" => ns(&s.query_ns), gauge "zerolang_enabled" => u8::from(crate::kernel::enabled()), gauge "io_uring_enabled" => u8::from(u.enabled), counter "io_uring_submissions_total" => u.submissions, counter "io_uring_enters_total" => u.enters,
        counter "io_uring_read_ops_total" => u.read_ops, counter "io_uring_read_bytes_total" => u.read_bytes, counter "io_uring_write_ops_total" => u.write_ops, counter "io_uring_write_bytes_total" => u.write_bytes, counter "io_uring_fsync_ops_total" => u.fsync_ops,
        counter "io_uring_fadvise_ops_total" => u.fadvise_ops, counter "io_uring_fallbacks_total" => u.fallbacks,
        gauge "config_last_reload_successful" => u8::from(rs.last_ok()),
        gauge "config_last_reload_success_timestamp_seconds" => rs.last_success_ts(),
        counter "config_reloads_total" => rs.reloads_total(),
        gauge "exemplars_stored_total" => o.exemplars_stored,
        counter "exemplars_ingested_total" => o.exemplars_ingested,
        counter "exemplars_dropped_total" => o.exemplars_dropped,
        counter "exemplars_rejected_total" => o.exemplars_rejected,
        counter "cardinality_rejected_metric_total" => ld(&s.cardinality_rejected_metric),
        counter "cardinality_rejected_label_total" => ld(&s.cardinality_rejected_label),
        counter "cardinality_rejected_shape_total" => ld(&s.cardinality_rejected_shape),
    );
    let hp = "zerometrics_wal_sync_duration_seconds";
    let _ = writeln!(t, "# TYPE {hp} histogram");
    for (lim, tot) in s.wal_sync_histogram() {
        let le = lim.map_or_else(|| "+Inf".into(), |ms| (ms as f64 / 1000.).to_string());
        let _ = writeln!(t, "{hp}_bucket{{le=\"{le}\"}} {tot}");
        if lim.is_none() {
            let _ = writeln!(t, "{hp}_count {tot}");
        }
    }
    let _ = writeln!(t, "{hp}_sum {}", ns(&s.wal_sync_ns));
    #[cfg(feature = "profile-kernels")]
    {
        t.push_str("# TYPE zerometrics_zerolang_calls_total counter\n");
        for (n, v) in crate::kernel::profile::calls() {
            let k = n.to_ascii_lowercase();
            let _ = writeln!(t, "zerometrics_zerolang_calls_total{{kernel=\"{k}\"}} {v}");
        }
    }
    for r in db.tiers() {
        let n = r
            .name
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n");
        let age = r
            .first_pending_end_ms
            .map_or(0, |t| now_ms().saturating_sub(t).max(0));
        let a = age as f64 / 1000.;
        let _ = write!(
            t,
            "zerometrics_tier_bytes{{tier=\"{n}\"}} {}\nzerometrics_tier_windows{{tier=\"{n}\"}} {}\nzerometrics_tier_pending_windows{{tier=\"{n}\"}} {}\nzerometrics_tier_eligible_windows{{tier=\"{n}\"}} {}\nzerometrics_tier_oldest_seconds{{tier=\"{n}\"}} {a}\n",
            r.bytes, r.windows, r.pending_windows, r.eligible_windows
        );
    }
    let ct = "text/plain; version=0.0.4; charset=utf-8";
    ([(header::CONTENT_TYPE, ct)], t).into_response()
}

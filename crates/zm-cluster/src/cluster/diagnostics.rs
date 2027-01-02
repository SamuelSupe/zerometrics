use super::{
    Gateway, Hub, autoscale,
    config::{ASYNC_FLUSH_BYTES, ASYNC_FLUSH_MS},
    discovery::{PeerRegistry, now_ms_u64},
    publication,
    ring::WriteMode,
    rpc::Network,
    snapshot::Images,
    volume::View,
};
use axum::{
    Json, Router,
    body::Bytes,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use parking_lot::RwLock;
use serde_json::{Value, json};
use std::{
    fmt::Write,
    sync::{Arc, atomic::Ordering::Relaxed},
};

pub(super) fn persistence(mode: WriteMode) -> Value {
    let b = mode.asynchronous();
    json!({
        "wal": mode.wal(), "acknowledgement": if b { "buffered" } else { "synchronous" },
        "sync_copies_at_ack": if b { 0 } else { mode.acks() }, "required_copies": mode.acks(),
        "flush_interval_ms": b.then_some(ASYNC_FLUSH_MS), "flush_bytes": b.then_some(ASYNC_FLUSH_BYTES),
    })
}

fn push_u64(out: &mut String, pfx: &str, rows: &[(&str, u64)]) {
    for &(n, v) in rows {
        let _ = writeln!(out, "{pfx}{n} {v}");
    }
}
fn push_secs(out: &mut String, name: &str, ns: u64) {
    let _ = writeln!(out, "zerometrics_{name} {:.9}", ns as f64 / 1e9);
}

fn common(net: &Network, role: &str) -> String {
    let mut text = format!(
        "zerometrics_cluster_info{{role=\"{role}\",version=\"{}\"}} 1\n",
        env!("CARGO_PKG_VERSION")
    );
    push_u64(&mut text, "zerometrics_", &net.metrics.common_prom());
    push_secs(
        &mut text,
        "commit_seconds_sum",
        net.metrics.commit_ns.load(Relaxed),
    );
    push_u64(
        &mut text,
        "zerometrics_",
        &[("zerolang_enabled", u64::from(crate::kernel::enabled()))],
    );
    #[cfg(feature = "profile-kernels")]
    for (n, c) in crate::kernel::profile::calls() {
        let k = n.to_ascii_lowercase();
        let _ = writeln!(
            text,
            "zerometrics_zerolang_calls_total{{kernel=\"{k}\"}} {c}"
        );
    }
    text
}

impl Network {
    pub(super) fn autoscale_status_sync(&self) -> Value {
        if let Some(local) = self.publication.get() {
            local.reshard_tracker().status_json(&self.cfg)
        } else {
            autoscale::status_for_deployment(&self.cfg)
        }
    }
    pub(super) fn discovery_snapshot_sync(&self) -> Value {
        if let Some(local) = self.publication.get() {
            local.peer_registry().snapshot_json()
        } else {
            PeerRegistry::from_deployment(&self.cfg).snapshot_json()
        }
    }
    pub async fn autoscale_status(&self) -> Value {
        self.autoscale_status_sync()
    }
    pub async fn discovery_snapshot(&self) -> Value {
        self.discovery_snapshot_sync()
    }
}

impl Hub {
    pub fn reshard_tracker(&self) -> Arc<autoscale::ReshardTracker> {
        if let Some(local) = publication::local_for_hub(self) {
            local.reshard_tracker()
        } else {
            self.fallback_reshard().clone()
        }
    }
    pub fn peer_registry(&self) -> Arc<PeerRegistry> {
        if let Some(local) = publication::local_for_hub(self) {
            local.peer_registry()
        } else {
            self.fallback_peers().clone()
        }
    }
    pub fn handle_scale(
        &self,
        req: autoscale::HttpScaleRequest,
    ) -> std::result::Result<(StatusCode, autoscale::HttpScaleResponse), (StatusCode, String)> {
        let cfg = self.deployment();
        let tracker = self.reshard_tracker();
        let peers = self.peer_registry();
        autoscale::handle_http_scale(&cfg, &tracker, &peers, req)
    }
    pub async fn autoscale_status(&self) -> Value {
        let cfg = self.deployment();
        self.reshard_tracker().status_json(&cfg)
    }
    pub async fn discovery_snapshot(&self) -> Value {
        self.peer_registry().snapshot_json()
    }
}

impl Gateway {
    pub fn status(&self) -> Value {
        let (net, layout, nodes) = (
            &self.client.net,
            self.client.current().ok(),
            self.client.node_status(),
        );
        if let Some(local) = net.publication.get() {
            local
                .peer_registry()
                .update_from_loads(&net.cfg, &nodes, now_ms_u64());
        }
        let (mut unavail, mut under, cfg) = (vec![], vec![], &net.cfg);
        if let Some(d) = &layout {
            for (slot, n, need) in self.client.coverage(d, &nodes) {
                if n < 3 {
                    under.push(slot);
                }
                if n < need {
                    unavail.push(slot);
                }
            }
        } else {
            unavail.extend(0..cfg.shard_count);
            under.extend(0..cfg.shard_count);
        }
        let auto = net.autoscale_status_sync();
        json!({
            "cluster_id": cfg.cluster_id, "node": net.id, "routing_version": cfg.routing_version,
            "generation": cfg.generation, "configuration_digest": super::snapshot::name(&cfg.digest),
            "persistence": persistence(cfg.write_mode), "w3_single_failure_slots": net.catalog.route.protected_slots(),
            "write_mode": cfg.write_mode, "read_copies": net.catalog.route.ring.reads(cfg.write_mode),
            "write_copies": cfg.write_mode.acks(), "shard_count": layout.as_ref().map_or(0, |d| d.route.ring.ranges.len()),
            "virtual_slots": cfg.shard_count, "ready": self.ready(),
            "complete": layout.is_some() && unavail.is_empty(), "unavailable": unavail,
            "under_replicated": under, "route": layout.as_ref().map(|d| &d.route), "members": nodes,
            "autoscale": auto,
            "reshard": auto,
            "discovery": net.discovery_snapshot_sync()
        })
    }
    pub fn prometheus(&self) -> String {
        let net = &self.client.net;
        let role = if net.id.starts_with("insert") {
            "zm-insert"
        } else {
            "zm-select"
        };
        let (mut text, st, s) = (common(net, role), self.status(), &self.stats);
        let len = |k| st[k].as_array().map_or(0, Vec::len) as u64;
        let rows = [
            ("shards_unavailable", len("unavailable")),
            ("shards_under_replicated", len("under_replicated")),
            ("samples_inserted_total", s.written.load(Relaxed)),
            ("duplicates_total", s.duplicates.load(Relaxed)),
            ("rejected_total", s.rejected.load(Relaxed)),
            ("late_total", s.late.load(Relaxed)),
            ("queries_total", s.queries.load(Relaxed)),
            ("query_errors_total", s.query_errors.load(Relaxed)),
            ("batch_queries_total", s.batch_queries.load(Relaxed)),
            ("batch_fallbacks_total", s.batch_fallbacks.load(Relaxed)),
            ("write_queue_bytes", s.queued_bytes.load(Relaxed) as u64),
        ];
        push_u64(&mut text, "zerometrics_", &rows);
        text
    }
}

fn storage_metrics(net: &Network, view: &View, images: &Images) -> String {
    let (mut text, m) = (common(net, "zm-storage"), &net.metrics);
    push_u64(&mut text, "zerometrics_storage_wal_", &m.wal_prom());
    for (n, c, ns) in [
        ("window_scan_wait", &m.window_waits, &m.window_wait_ns),
        (
            "checkpoint_wait",
            &m.checkpoint_waits,
            &m.checkpoint_wait_ns,
        ),
    ] {
        let _ = writeln!(text, "zerometrics_{n}_seconds_count {}", c.load(Relaxed));
        let _ = writeln!(
            text,
            "zerometrics_{n}_seconds_sum {:.9}",
            ns.load(Relaxed) as f64 / 1e9
        );
    }
    push_secs(
        &mut text,
        "storage_wal_append_seconds_total",
        m.journal_append_ns.load(Relaxed),
    );
    let key = "zerometrics_storage_wal_fdatasync_seconds";
    let _ = writeln!(text, "# TYPE {key} histogram");
    for (lim, cnt) in m.journal_fdatasync.cumulative() {
        let b = lim.map_or_else(|| "+Inf".into(), |ms| (ms as f64 / 1000.).to_string());
        let _ = writeln!(text, "{key}_bucket{{le=\"{b}\"}} {cnt}");
        if lim.is_none() {
            let _ = writeln!(text, "{key}_count {cnt}");
        }
    }
    push_secs(
        &mut text,
        "storage_wal_fdatasync_seconds_sum",
        m.journal_fdatasync_ns.load(Relaxed),
    );
    let (h, (wb, hits, miss)) = (view.health.read(), images.windows().usage());
    let (mut log, mut head, mut dmg, mut ret) = (0, 0, 0, 0);
    for s in h.slots.values() {
        (log, head) = (log + s.log_bytes, head + s.head_bytes);
        (dmg, ret) = (
            dmg + u64::from(s.damaged),
            ret + u64::from(s.retention_waiting),
        );
    }
    let rows = [
        ("clock_skewed", u64::from(!view.clock.valid())),
        ("read_snapshots", view.lease_count() as u64),
        ("query_block_cache_bytes", images.shared_bytes() as u64),
        ("window_cache_bytes", wb as u64),
        ("window_cache_hits_total", hits),
        ("window_cache_misses_total", miss),
        ("wal_resident_bytes", log),
        ("head_estimate_bytes", head),
        ("shards_unavailable", dmg),
        ("checkpoints_active", h.checkpointing as u64),
        ("retention_waiting_for_repair", ret),
        ("storage_used_bytes", h.used),
        ("storage_capacity_bytes", h.capacity),
        ("ring_revision", h.revision),
        ("checksum_failures_total", h.checksums_failed),
    ];
    push_u64(&mut text, "zerometrics_", &rows);
    text
}

pub fn storage(net: Arc<Network>, view: Arc<View>, images: Arc<Images>) -> anyhow::Result<Router> {
    let auth = Arc::new(RwLock::new(Arc::new(net.cfg.verifier()?)));
    let (n1, v1, n2, n3, n4) = (
        net.clone(),
        view.clone(),
        net.clone(),
        net.clone(),
        net.clone(),
    );
    let (v2, v3) = (view.clone(), view.clone());
    let auth_reload = auth.clone();
    let n5 = net.clone();
    let ready = move || async move {
        let live = n1.publication.get().is_some_and(|v| v.serves()) && n1.witnessed();
        let ok = live && v1.clock.valid() && v1.health.read().slots.values().all(|s| !s.damaged);
        if ok {
            (StatusCode::OK, "ready\n")
        } else {
            (StatusCode::SERVICE_UNAVAILABLE, "recovery pending\n")
        }
    };
    let status = move || {
        let (v2, n3) = (v2.clone(), n3.clone());
        async move {
            let mut data = serde_json::to_value(&*v2.health.read()).unwrap_or_else(|_| json!({}));
            if let Some(obj) = data.as_object_mut() {
                let auto = n3.autoscale_status().await;
                obj.insert("autoscale".into(), auto.clone());
                obj.insert("reshard".into(), auto);
                obj.insert("discovery".into(), n3.discovery_snapshot().await);
            }
            Json(json!({"status": "success", "data": data}))
        }
    };
    let scale = move |body: Bytes| {
        let n4 = n4.clone();
        async move {
            const MAX_SCALE_BODY: usize = 256 * 1024;
            if body.len() > MAX_SCALE_BODY {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({"status": "error", "errorType": "bad_data", "error": format!("scale payload exceeds {MAX_SCALE_BODY} bytes")})),
                )
                    .into_response();
            }
            let req: autoscale::HttpScaleRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"status": "error", "errorType": "bad_data", "error": e.to_string()})),
                    )
                        .into_response();
                }
            };
            let Some(local) = n4.publication.get() else {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"status": "error", "errorType": "unavailable", "error": "storage publication state unavailable"})),
                )
                    .into_response();
            };
            match autoscale::handle_http_scale(
                &n4.cfg,
                &local.reshard_tracker(),
                &local.peer_registry(),
                req,
            ) {
                Ok((code, resp)) => (code, Json(resp)).into_response(),
                Err((code, msg)) => {
                    let err_type = match code {
                        StatusCode::CONFLICT => "conflict",
                        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
                        _ => "bad_data",
                    };
                    (
                        code,
                        Json(json!({"status": "error", "errorType": err_type, "error": msg})),
                    )
                        .into_response()
                }
            }
        }
    };
    let reload = move |body: Bytes| {
        let (auth_reload, n5) = (auth_reload.clone(), n5.clone());
        async move {
            const MAX_RELOAD_BODY: usize = 1024 * 1024;
            if body.len() > MAX_RELOAD_BODY {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({"status": "error", "errorType": "bad_data", "error": format!("reload payload exceeds {MAX_RELOAD_BODY} bytes")})),
                )
                    .into_response();
            }
            if !body.is_empty() {
                let parsed: serde_yaml_ng::Value = match serde_yaml_ng::from_slice(&body) {
                    Ok(v) => v,
                    Err(e) => {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"status": "error", "errorType": "bad_data", "error": format!("invalid reload payload: {e}")})),
                        )
                            .into_response();
                    }
                };
                if let Some(level) = parsed.get("log_level").and_then(|v| v.as_str())
                    && let Err(e) = crate::config::validate_log_filter(level)
                {
                    return (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({"status": "error", "errorType": "bad_data", "error": e.to_string()})),
                    )
                        .into_response();
                }
                if let Some(auth_val) = parsed.get("auth") {
                    let next_auth: crate::tenant::Auth = match serde_yaml_ng::from_value(
                        auth_val.clone(),
                    ) {
                        Ok(a) => a,
                        Err(e) => {
                            return (
                                    StatusCode::BAD_REQUEST,
                                    Json(json!({"status": "error", "errorType": "bad_data", "error": format!("invalid auth config: {e}")})),
                                )
                                    .into_response();
                        }
                    };
                    let cur = auth_reload.read().clone();
                    match cur.reload(&next_auth) {
                        Ok(next_v) => *auth_reload.write() = Arc::new(next_v),
                        Err(e) => {
                            return (
                                StatusCode::UNPROCESSABLE_ENTITY,
                                Json(json!({"status": "error", "errorType": "bad_data", "error": e.to_string()})),
                            )
                                .into_response();
                        }
                    }
                }
            } else if let Ok(v) = n5.cfg.verifier() {
                *auth_reload.write() = Arc::new(v);
            }
            let r: Response =
                Json(json!({"status": "success", "data": {"reloaded": true}})).into_response();
            r
        }
    };
    let metrics = move || async move { storage_metrics(&net, &view, &images) };
    let guard = move |req: axum::extract::Request, next: axum::middleware::Next| {
        let (auth, view, net) = (auth.clone(), v3.clone(), n2.clone());
        async move {
            if !matches!(req.uri().path(), "/-/ready" | "/-/healthy") {
                use crate::tenant::auth::{Action, Denied};
                if !net.witnessed() || !net.publication.get().is_some_and(|v| v.serves()) {
                    return Err(Denied::Unavailable);
                }
                let verifier = auth.read().clone();
                let p = verifier.authenticate(req.headers(), Action::Platform)?;
                let r = view
                    .records
                    .read()
                    .get(&p.id)
                    .cloned()
                    .ok_or(Denied::Forbidden)?;
                p.bind(&net.cfg.cluster_id, r)?;
            }
            Ok::<_, crate::tenant::auth::Denied>(next.run(req).await)
        }
    };
    Ok(Router::new()
        .route("/-/healthy", get(|| async { "healthy\n" }))
        .route("/-/ready", get(ready))
        .route("/-/reload", post(reload))
        .route("/api/v1/status/cluster", get(status))
        .route("/api/v1/admin/cluster/scale", post(scale))
        .route("/metrics", get(metrics))
        .layer(axum::middleware::from_fn(guard)))
}

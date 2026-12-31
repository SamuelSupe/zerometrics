use super::{
    Gateway,
    config::{ASYNC_FLUSH_BYTES, ASYNC_FLUSH_MS},
    ring::WriteMode,
    rpc::{Metrics, Network},
    snapshot::Images,
    volume::View,
};
use axum::{Json, Router, http::StatusCode, routing::get};
use serde_json::{Value, json};
use std::{
    fmt::Write,
    sync::{Arc, atomic::Ordering::Relaxed},
};

pub(super) fn persistence(mode: WriteMode) -> Value {
    let buffered = mode.asynchronous();
    json!({
        "wal": mode.wal(),
        "acknowledgement": if buffered { "buffered" } else { "synchronous" },
        "sync_copies_at_ack": if buffered { 0 } else { mode.acks() },
        "required_copies": mode.acks(),
        "flush_interval_ms": buffered.then_some(ASYNC_FLUSH_MS),
        "flush_bytes": buffered.then_some(ASYNC_FLUSH_BYTES),
    })
}

fn common(net: &Network, role: &str) -> String {
    let Metrics {
        bytes,
        raw_bytes,
        window_bytes,
        failures,
        calls,
        snapshot_bytes,
        repair_inventory_bytes,
        repair_staged_bytes,
        incomplete,
        open_retries,
        degraded_reads,
        retired_scans,
        fanout,
        fallbacks,
        pushdowns,
        commits,
        commit_ns,
        rollups_blocked,
        ..
    } = &*net.metrics;
    let mut text = String::new();
    let _ = writeln!(
        text,
        "zerometrics_cluster_info{{role=\"{role}\",version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    for (name, m) in [
        ("rpc_bytes_total", bytes),
        ("raw_response_bytes_total", raw_bytes),
        ("window_response_bytes_total", window_bytes),
        ("window_folds_total", &net.metrics.window_folds),
        (
            "window_input_only_rows_total",
            &net.metrics.window_input_rows,
        ),
        ("cold_window_scans_total", &net.metrics.cold_window_scans),
        ("async_accepted_samples_total", &net.metrics.async_accepted),
        ("async_applied_samples_total", &net.metrics.async_applied),
        ("async_failed_samples_total", &net.metrics.async_failed),
        ("async_pending_samples", &net.metrics.async_pending),
        ("async_accepted_requests_total", &net.metrics.async_requests),
        (
            "async_pending_requests",
            &net.metrics.async_pending_requests,
        ),
        (
            "async_failed_requests_total",
            &net.metrics.async_failed_requests,
        ),
        ("label_reference_hits_total", &net.metrics.label_hits),
        ("label_reference_misses_total", &net.metrics.label_misses),
        (
            "label_reference_bytes_saved_total",
            &net.metrics.label_bytes_saved,
        ),
        ("handoff_sent_total", &net.metrics.handoff_sent),
        ("handoff_received_total", &net.metrics.handoff_received),
        ("handoff_committed_total", &net.metrics.handoff_committed),
        ("handoff_retired_total", &net.metrics.handoff_retired),
        ("rpc_failures_total", failures),
        ("rpc_calls_total", calls),
        ("rebalance_bytes_total", snapshot_bytes),
        ("repair_inventory_bytes_total", repair_inventory_bytes),
        ("repair_staged_bytes_total", repair_staged_bytes),
        ("incomplete_queries_total", incomplete),
        ("snapshot_open_retries_total", open_retries),
        ("degraded_read_vectors_total", degraded_reads),
        ("retired_scans_total", retired_scans),
        ("query_fanout_total", fanout),
        ("pushdown_fallbacks_total", fallbacks),
        ("pushdown_queries_total", pushdowns),
        ("retention_blocked_total", rollups_blocked),
        ("commit_seconds_count", commits),
    ] {
        let _ = writeln!(text, "zerometrics_{name} {}", m.load(Relaxed));
    }
    let _ = writeln!(
        text,
        "zerometrics_commit_seconds_sum {:.9}",
        commit_ns.load(Relaxed) as f64 / 1e9
    );
    let _ = writeln!(
        text,
        "zerometrics_zerolang_enabled {}",
        u8::from(crate::kernel::enabled())
    );
    #[cfg(feature = "profile-kernels")]
    for (name, count) in crate::kernel::profile::calls() {
        let name = name.to_ascii_lowercase();
        let _ = writeln!(
            text,
            "zerometrics_zerolang_calls_total{{kernel=\"{name}\"}} {count}"
        );
    }
    text
}
impl Gateway {
    pub fn status(&self) -> Value {
        let net = &self.client.net;
        let layout = self.client.current().ok();
        let nodes = self.client.node_status();
        let mut unavailable = vec![];
        let mut under = vec![];
        let cfg = &net.cfg;
        if let Some(d) = &layout {
            for (slot, n, needed) in self.client.coverage(d, &nodes) {
                if n < 3 {
                    under.push(slot);
                }
                if n < needed {
                    unavailable.push(slot);
                }
            }
        } else {
            unavailable.extend(0..cfg.shard_count);
            under.extend(0..cfg.shard_count);
        }
        json!({"cluster_id":cfg.cluster_id,"node":net.id,"routing_version":cfg.routing_version,"generation":cfg.generation,"configuration_digest":super::snapshot::name(&cfg.digest),
            "persistence":persistence(cfg.write_mode),"w3_single_failure_slots":net.catalog.route.protected_slots(),
            "write_mode":cfg.write_mode,"read_copies":net.catalog.route.ring.reads(cfg.write_mode),"write_copies":cfg.write_mode.acks(),
            "shard_count":layout.as_ref().map_or(0,|d|d.route.ring.ranges.len()),"virtual_slots":cfg.shard_count,
            "ready":self.ready(),"complete":layout.is_some()&&unavailable.is_empty(),"unavailable":unavailable,
            "under_replicated":under,"route":layout.as_ref().map(|d|&d.route),"members":nodes})
    }
    pub fn prometheus(&self) -> String {
        let net = &self.client.net;
        let role = if net.id.starts_with("insert") {
            "zm-insert"
        } else {
            "zm-select"
        };
        let mut text = common(net, role);
        let status = self.status();
        for (metric, field) in [
            ("shards_unavailable", "unavailable"),
            ("shards_under_replicated", "under_replicated"),
        ] {
            let _ = writeln!(
                text,
                "zerometrics_{metric} {}",
                status[field].as_array().map_or(0, Vec::len)
            );
        }
        let s = &self.stats;
        for (name, v) in [
            ("samples_inserted_total", &s.written),
            ("duplicates_total", &s.duplicates),
            ("rejected_total", &s.rejected),
            ("late_total", &s.late),
            ("queries_total", &s.queries),
            ("query_errors_total", &s.query_errors),
            ("batch_queries_total", &s.batch_queries),
            ("batch_fallbacks_total", &s.batch_fallbacks),
        ] {
            let _ = writeln!(text, "zerometrics_{name} {}", v.load(Relaxed));
        }
        let _ = writeln!(
            text,
            "zerometrics_write_queue_bytes {}",
            s.queued_bytes.load(Relaxed)
        );
        text
    }
}
fn storage_timings(text: &mut String, m: &Metrics) {
    for (name, value) in [
        ("buffered_entries_total", &m.journal_buffered),
        ("flushed_entries_total", &m.journal_flushed),
        ("pending_entries", &m.journal_pending),
        ("pending_bytes", &m.journal_pending_bytes),
        ("pending_since_ms", &m.journal_pending_since),
    ] {
        let _ = writeln!(
            text,
            "zerometrics_storage_wal_{name} {}",
            value.load(Relaxed)
        );
    }
    for (name, count, ns) in [
        ("window_scan_wait", &m.window_waits, &m.window_wait_ns),
        (
            "checkpoint_wait",
            &m.checkpoint_waits,
            &m.checkpoint_wait_ns,
        ),
    ] {
        let _ = writeln!(
            text,
            "zerometrics_{name}_seconds_count {}",
            count.load(Relaxed)
        );
        let _ = writeln!(
            text,
            "zerometrics_{name}_seconds_sum {:.9}",
            ns.load(Relaxed) as f64 / 1e9
        );
    }
    for (name, counter) in [("bytes", &m.journal_bytes), ("entries", &m.journal_entries)] {
        let _ = writeln!(
            text,
            "zerometrics_storage_wal_{name}_total {}",
            counter.load(Relaxed)
        );
    }
    let _ = writeln!(
        text,
        "zerometrics_storage_wal_append_seconds_total {:.9}",
        m.journal_append_ns.load(Relaxed) as f64 / 1e9
    );
    let _ = writeln!(
        text,
        "zerometrics_storage_wal_retiring_slots {}",
        m.journal_retiring_slots.load(Relaxed)
    );
    let key = "zerometrics_storage_wal_fdatasync_seconds";
    let _ = writeln!(text, "# TYPE {key} histogram");
    for (limit, count) in m.journal_fdatasync.cumulative() {
        let bound = limit.map_or_else(|| "+Inf".into(), |ms| (ms as f64 / 1000.).to_string());
        let _ = writeln!(text, "{key}_bucket{{le=\"{bound}\"}} {count}");
        if limit.is_none() {
            let _ = writeln!(text, "{key}_count {count}");
        }
    }
    let _ = writeln!(
        text,
        "{key}_sum {:.9}",
        m.journal_fdatasync_ns.load(Relaxed) as f64 / 1e9
    );
}

pub fn storage(net: Arc<Network>, view: Arc<View>, images: Arc<Images>) -> anyhow::Result<Router> {
    let auth = Arc::new(net.cfg.verifier()?);
    let access = view.clone();
    let live = view.clone();
    let authority = net.clone();
    let deployed = net.clone();
    let info = view.clone();
    let cluster = net.cfg.cluster_id.clone();
    Ok(
        Router::new()
            .route("/-/healthy", get(|| async { "healthy\n" }))
            .route(
                "/-/ready",
                get(move || async move {
                    if deployed.publication.get().is_some_and(|v| v.serves())
                        && deployed.witnessed()
                        && live.clock.valid()
                        && live.health.read().slots.values().all(|s| !s.damaged)
                    {
                        (StatusCode::OK, "ready\n")
                    } else {
                        (StatusCode::SERVICE_UNAVAILABLE, "recovery pending\n")
                    }
                }),
            )
            .route(
                "/api/v1/status/cluster",
                get(move || async move {
                    Json(json!({"status":"success","data":&*info.health.read()}))
                }),
            )
            .route(
                "/metrics",
                get(move || async move {
                    let mut text = common(&net, "zm-storage");
                    storage_timings(&mut text, &net.metrics);
                    let h = view.health.read();
                    let (window_bytes, hits, misses) = images.windows().usage();
                    for (name, n) in [
                        ("clock_skewed", u64::from(!view.clock.valid())),
                        ("read_snapshots", view.lease_count() as u64),
                        ("query_block_cache_bytes", images.shared_bytes() as u64),
                        ("window_cache_bytes", window_bytes as u64),
                        ("window_cache_hits_total", hits),
                        ("window_cache_misses_total", misses),
                        (
                            "wal_resident_bytes",
                            h.slots.values().map(|s| s.log_bytes).sum(),
                        ),
                        (
                            "head_estimate_bytes",
                            h.slots.values().map(|s| s.head_bytes).sum(),
                        ),
                        (
                            "shards_unavailable",
                            h.slots.values().filter(|s| s.damaged).count() as u64,
                        ),
                        ("checkpoints_active", h.checkpointing as u64),
                        (
                            "retention_waiting_for_repair",
                            h.slots.values().filter(|s| s.retention_waiting).count() as u64,
                        ),
                        ("storage_used_bytes", h.used),
                        ("storage_capacity_bytes", h.capacity),
                        ("ring_revision", h.revision),
                        ("checksum_failures_total", h.checksums_failed),
                    ] {
                        let _ = writeln!(text, "zerometrics_{name} {n}");
                    }
                    text
                }),
            )
            .layer(axum::middleware::from_fn(
                move |req: axum::extract::Request, next: axum::middleware::Next| {
                    let auth = auth.clone();
                    let access = access.clone();
                    let authority = authority.clone();
                    let cluster = cluster.clone();
                    async move {
                        if !matches!(req.uri().path(), "/-/ready" | "/-/healthy") {
                            use crate::tenant::auth::{Action, Denied};
                            // Readiness alone does not fence a cached platform
                            // token on an isolated storage's HTTP listener.
                            if !authority.witnessed()
                                || !authority.publication.get().is_some_and(|v| v.serves())
                            {
                                return Err(Denied::Unavailable);
                            }
                            let p = auth.authenticate(req.headers(), Action::Platform)?;
                            let r = access
                                .records
                                .read()
                                .get(&p.id)
                                .cloned()
                                .ok_or(Denied::Forbidden)?;
                            p.bind(&cluster, r)?;
                        }
                        Ok::<_, crate::tenant::auth::Denied>(next.run(req).await)
                    }
                },
            )),
    )
}

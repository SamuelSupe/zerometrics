//! Independent local volumes, gateway fan-out and a single PromQL evaluator.
mod admin;
mod archive;
pub mod autoscale;
mod client;
mod config;
mod diagnostics;
pub mod discovery;
mod indexed;
mod insert;
pub mod machine;
mod manifest;
pub mod merge;
mod metadata;
#[cfg(test)]
mod prop_tests;
mod publication;
mod repair;
mod ring;
pub mod routing;
mod rpc;
mod runtime;
pub mod select;
mod service;
pub mod snapshot;
mod tenants;
mod volume;
pub mod wire;

pub use crate::codec::Orders;
pub use admin::{AdminArgs, Op};
pub use autoscale::{
    HttpScaleNode, HttpScaleRequest, HttpScaleResponse, RebalancePlan, ReshardCoordinator,
    ReshardPhase, ReshardStatus, ReshardTracker, ScaleAction, ScaleOutcome, ScaleRequest,
    SlotTransfer, handle_http_scale, plan_rebalance, plan_rebalance_with_mode, plan_scale_add,
    plan_scale_remove,
};
pub use config::{Deployment, Node, NodeId, Shard};
pub use discovery::{
    DiscoveryConfig, DiscoveryMode, DiscoveryPollReport, PeerInfo, PeerRegistry, PeerRole,
    PeerState, ProbeOutcome,
};
pub use ring::{Loads, Range, Ring, Route, Spare, Transition, WriteMode};
pub use rpc::Network;
pub use runtime::{Args, BoxFuture, HttpBridge, Mode, Options, run_with_http};
pub use tenants::{Hub, LocalQueries};

use anyhow::{Context, Result, ensure};
use client::Client;
use rpc::{Metrics, Role};
use std::{
    fs::File,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};
use tokio::{sync::Semaphore, time::Instant};
use wire::{Digest, Scan, ScanResult};

pub(super) fn hash_id(s: &str) -> NodeId {
    xxhash_rust::xxh3::xxh3_64(s.as_bytes())
}
pub(super) fn hash_encoded<T: serde::Serialize>(v: &T) -> Result<Digest> {
    Ok(wire::sha256(&wire::encode(v)?))
}
pub(super) fn lock_file(path: &Path, msg: &str) -> Result<File> {
    let f = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    f.try_lock().with_context(|| msg.to_owned())?;
    Ok(f)
}

#[cfg(feature = "fault-injection")]
fn pause_before(root: &Path, stage: &str, index: u64) -> Result<()> {
    let pause = root.join(format!("PAUSE_BEFORE_{stage}"));
    if pause.try_exists()? {
        std::fs::write(root.join(format!("WAITING_FOR_{stage}")), index.to_string())?;
        let started = std::time::Instant::now();
        while pause.try_exists()? {
            ensure!(started.elapsed().as_secs() < 10, "{stage} timed out");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
    Ok(())
}

fn wall_ms() -> i64 {
    let now = crate::storage::now_ms();
    #[cfg(feature = "fault-injection")]
    if let Ok(delta) = std::env::var("ZM_TEST_CLOCK_MS") {
        if let Ok(off) = delta.parse::<i64>() {
            return now.saturating_add(off);
        }
        tracing::warn!(%delta, "ignoring invalid ZM_TEST_CLOCK_MS");
    }
    now
}

fn terminal_query_err(e: &anyhow::Error) -> bool {
    e.is::<crate::storage::SelectionLimit>() || e.is::<crate::storage::object::ColdFailure>()
}

pub struct Gateway {
    pub context: crate::tenant::auth::TenantContext,
    pub config: crate::config::Config,
    pub stats: Arc<crate::storage::Stats>,
    client: Arc<Client>,
    runtime: tokio::runtime::Handle,
    ingest: Arc<Semaphore>,
    range_cache: Option<Arc<crate::query::RangeCache>>,
}
impl Gateway {
    pub fn read_revocation(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        self.client.net.publication.get()?.read_revocation()
    }
    pub fn ready(&self) -> bool {
        self.client.ready()
    }
    pub fn metrics(&self) -> &Metrics {
        &self.client.net.metrics
    }
    pub fn version(&self) -> u64 {
        self.client.current().map_or(0, |d| d.version)
    }
    pub async fn query(
        self: Arc<Self>,
        q: crate::query::Query,
        until: Instant,
        signal: Arc<AtomicBool>,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(u16, bytes::Bytes)> {
        let _adm = self.client.net.admit(false).await?;
        let use_cache = self.config.query_result_cache
            && self.config.cluster_ha.is_none()
            && q.params.step_ns > 0;
        let cache = self.range_cache.as_ref().filter(|_| use_cache);
        let cacheable = self.config.raw_retention.is_zero()
            && self.config.tiers.is_empty()
            && self.context.record.restoring.is_none();
        let (t, pv) = (
            self.context.grant.tenant,
            self.context.record.policy_version,
        );
        let wm = cache.and_then(|_| self.client.range_boundary(t, pv, cacheable));
        let store = |eval: crate::query::Evaluation| match (cache, wm) {
            (Some(rc), Some((ep, b))) => rc.store_cluster(ep, b, &q, eval),
            _ => (eval.status, eval.body.into()),
        };
        if let (Some(rc), Some((ep, before))) = (cache, wm) {
            let (hit, prefix) = rc.lookup_cluster(ep, before, &q, true, &signal);
            if let Some(body) = hit {
                q.profile.cache_hit.store(true, Relaxed);
                return Ok((200, body));
            }
            if let Some(pref) = prefix {
                let mut tail = q.clone();
                tail.params.start_ms = pref.next_ms;
                match self
                    .execute_remote(tail, until, signal.clone(), permit.clone())
                    .await
                {
                    Ok(eval) => {
                        let (mem, max_s) = (
                            self.config.query_memory_mib << 20,
                            self.config.query_max_series,
                        );
                        if let Some(j) = pref.join_with_limits(eval, mem, max_s, q.params.end_ms) {
                            rc.record_shift();
                            return Ok(store(j));
                        }
                    }
                    Err(e)
                        if terminal_query_err(&e)
                            || signal.load(Relaxed)
                            || Instant::now() >= until =>
                    {
                        return Err(e);
                    }
                    Err(_) => {}
                }
            }
        }
        Ok(store(
            self.execute_remote(q.clone(), until, signal, permit)
                .await?,
        ))
    }
    async fn with_reader<T, F, Fut>(
        self: &Arc<Self>,
        until: Instant,
        signal: &Arc<AtomicBool>,
        mut run: F,
    ) -> Result<T>
    where
        F: FnMut(select::Reader) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let now = wall_ms();
        for first in [true, false] {
            let reader = select::Reader::new(self.clone(), until, now, first, signal.clone());
            let res = run(reader).await;
            if !first || res.as_ref().err().is_none_or(terminal_query_err) {
                return res;
            }
            tokio::task::yield_now().await;
        }
        unreachable!()
    }
    async fn execute_remote(
        self: &Arc<Self>,
        q: crate::query::Query,
        until: Instant,
        signal: Arc<AtomicBool>,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<crate::query::Evaluation> {
        self.with_reader(until, &signal, |reader| {
            let (cancel, held, mut query) = (signal.clone(), permit.clone(), q.clone());
            async move {
                let alive = !cancel.load(Relaxed) && Instant::now() < until;
                ensure!(alive, "query deadline");
                query.timeout = until.saturating_duration_since(Instant::now());
                tokio::task::spawn_blocking(move || {
                    let _p = held;
                    crate::query::distributed_execute(reader, query, cancel)
                })
                .await?
            }
        })
        .await
    }
    pub async fn scan(
        self: &Arc<Self>,
        spec: Scan,
        until: Instant,
        signal: Arc<AtomicBool>,
    ) -> Result<ScanResult> {
        let _adm = self.client.net.admit(false).await?;
        let (lim, max_s) = (
            self.config.query_memory_mib << 20,
            self.config.query_max_series,
        );
        self.with_reader(until, &signal, |r| {
            let s = spec.clone();
            async move { r.scan(s, lim, max_s).await }
        })
        .await
    }
}

#[cfg(test)]
pub(crate) mod io_test {
    use parking_lot::{Mutex, MutexGuard};
    use zm_core::io_uring::{self, IoEngine};
    static ENGINE_LOCK: Mutex<()> = Mutex::new(());
    pub(crate) fn lock() -> MutexGuard<'static, ()> {
        ENGINE_LOCK.lock()
    }
    pub(crate) struct EngineGuard {
        prev: IoEngine,
    }
    impl EngineGuard {
        pub(crate) fn set(engine: IoEngine) -> Result<Self, String> {
            let prev = io_uring::mode();
            io_uring::configure(engine)?;
            Ok(Self { prev })
        }
    }
    impl Drop for EngineGuard {
        fn drop(&mut self) {
            let _ = io_uring::configure(self.prev);
        }
    }
    pub(crate) fn engines() -> &'static [IoEngine] {
        if cfg!(target_os = "linux") {
            &[IoEngine::Uring, IoEngine::Posix]
        } else {
            &[IoEngine::Posix]
        }
    }
}

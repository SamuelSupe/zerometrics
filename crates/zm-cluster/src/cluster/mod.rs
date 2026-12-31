//! Independent local volumes, gateway fan-out and a single PromQL evaluator.
//! Storage nodes serve inbound RPCs only and never open cluster channels.
mod admin;
mod archive;
mod budgets;
mod config;
mod diagnostics;
mod discovery;
mod manifest;
pub mod merge;
mod metadata;
mod publication;
mod repair;
mod ring;
mod runtime;
mod volume;
pub use admin::{AdminArgs, Op};
pub use runtime::{Args, BoxFuture, HttpBridge, Mode, Options, run_with_http};
mod client;
mod indexed;
mod insert;
pub mod machine;
mod objects;
pub use crate::codec::Orders;
pub mod routing;
mod rpc;
pub mod select;
mod service;
pub mod snapshot;
pub mod wire;

use anyhow::{Result, ensure};
use client::Client;
use config::Deployment;
use rpc::{Metrics, Network, Role};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use tokio::{sync::Semaphore, time::Instant};
use wire::{Scan, ScanResult};

#[cfg(feature = "fault-injection")]
fn pause_before(root: &std::path::Path, stage: &str, index: u64) -> anyhow::Result<()> {
    let pause = root.join(format!("PAUSE_BEFORE_{stage}"));
    if pause.try_exists()? {
        std::fs::write(root.join(format!("WAITING_FOR_{stage}")), index.to_string())?;
        let started = std::time::Instant::now();
        while pause.try_exists()? {
            anyhow::ensure!(
                started.elapsed().as_secs() < 10,
                "{stage} injection timed out"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
    Ok(())
}

fn wall_ms() -> i64 {
    let now = crate::storage::now_ms();
    #[cfg(feature = "fault-injection")]
    if let Ok(delta) = std::env::var("ZM_TEST_CLOCK_MS") {
        match delta.parse::<i64>() {
            Ok(offset) => return now.saturating_add(offset),
            Err(error) => tracing::warn!(%delta, %error, "ignoring invalid ZM_TEST_CLOCK_MS"),
        }
    }
    now
}

mod tenants;
pub use tenants::{Hub, LocalQueries};
pub struct Gateway {
    pub context: crate::tenant::auth::TenantContext,
    pub config: crate::config::Config,
    pub stats: Arc<crate::storage::Stats>,
    client: Arc<Client>,
    runtime: tokio::runtime::Handle,
    ingest: Arc<Semaphore>,
    range_cache: Arc<crate::query::RangeCache>,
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
        let _admission = self.client.net.admit(false).await?;
        let watermark = if self.config.query_result_cache
            && self.config.cluster_ha.is_none()
            && q.params.step_ns > 0
        {
            self.client.range_boundary(
                self.context.grant.tenant,
                self.context.record.policy_version,
                self.config.backfill_window.as_millis() as i64,
            )
        } else {
            None
        };
        let mut prefix = None;
        if let Some((epoch, before)) = watermark {
            let (hit, prev) = self.range_cache.lookup_cluster(
                epoch,
                before,
                &q,
                self.config.query_result_cache,
                &signal,
            );
            if let Some(body) = hit {
                q.profile.cache_hit.store(true, Relaxed);
                return Ok((200, body));
            }
            prefix = prev;
        }
        // Sliding shift stitching on zm-select: if an immutable prefix covers
        // the first portion of the requested range, scan only the uncovered tail!
        if let Some(pref) = prefix {
            let mut tail = q.clone();
            tail.params.start_ms = pref.next_ms;
            match self
                .execute_remote(tail, until, signal.clone(), permit.clone())
                .await
            {
                Ok(eval) => {
                    if let Some(joined) = pref.join_with_limits(
                        eval,
                        self.config.query_memory_mib * 1024 * 1024,
                        self.config.query_max_series,
                        q.params.end_ms,
                    ) {
                        self.range_cache.record_shift();
                        if let Some((epoch, before)) = watermark {
                            return Ok(self.range_cache.store_cluster(epoch, before, &q, joined));
                        }
                        return Ok((joined.status, joined.body.into()));
                    }
                }
                Err(e)
                    if e.is::<crate::storage::SelectionLimit>()
                        || e.is::<crate::storage::object::ColdFailure>()
                        || signal.load(Relaxed)
                        || Instant::now() >= until =>
                {
                    return Err(e);
                }
                Err(_) => {}
            }
        }
        let eval = self
            .execute_remote(q.clone(), until, signal, permit)
            .await?;
        if let Some((epoch, before)) = watermark {
            return Ok(self.range_cache.store_cluster(epoch, before, &q, eval));
        }
        Ok((eval.status, eval.body.into()))
    }

    async fn execute_remote(
        self: &Arc<Self>,
        mut q: crate::query::Query,
        until: Instant,
        signal: Arc<AtomicBool>,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<crate::query::Evaluation> {
        let now = wall_ms();
        for attempt in 0..2 {
            ensure!(
                !signal.load(Relaxed) && Instant::now() < until,
                "query deadline"
            );
            q.timeout = until.saturating_duration_since(Instant::now());
            let reader =
                select::Reader::new(self.clone(), until, now, attempt == 0, signal.clone());
            let query = q.clone();
            let cancel = signal.clone();
            let held = permit.clone();
            let result = tokio::task::spawn_blocking(move || {
                let _permit = held;
                crate::query::distributed_execute(reader, query, cancel)
            })
            .await?;
            if attempt == 1
                || result.as_ref().err().is_none_or(|e| {
                    e.is::<crate::storage::SelectionLimit>()
                        || e.is::<crate::storage::object::ColdFailure>()
                })
            {
                return result;
            }
            tokio::task::yield_now().await;
        }
        unreachable!()
    }
    pub async fn scan(
        self: &Arc<Self>,
        spec: Scan,
        until: Instant,
        signal: Arc<AtomicBool>,
    ) -> Result<ScanResult> {
        let _admission = self.client.net.admit(false).await?;
        let now = wall_ms();
        for attempt in 0..2 {
            let reader =
                select::Reader::new(self.clone(), until, now, attempt == 0, signal.clone());
            let result = reader
                .scan(
                    spec.clone(),
                    self.config.query_memory_mib << 20,
                    self.config.query_max_series,
                )
                .await;
            if attempt == 1
                || result.as_ref().err().is_none_or(|e| {
                    e.is::<crate::storage::SelectionLimit>()
                        || e.is::<crate::storage::object::ColdFailure>()
                })
            {
                return result;
            }
            tokio::task::yield_now().await;
        }
        unreachable!()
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

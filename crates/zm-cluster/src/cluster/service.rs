//! Storage is a server-only endpoint. No authorization, quota, repair or
//! replica traffic originating here can connect to another cluster member.
use super::{
    rpc::{Handler, Network, Role},
    volume::{Handle, View},
    wire::{Call, Id, Reply},
};
use crate::tenant::auth::Action;
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};
struct Opening<'a> {
    view: &'a View,
    grant: crate::tenant::auth::Grant,
    ids: Vec<Id>,
}
impl Drop for Opening<'_> {
    fn drop(&mut self) {
        if !self.ids.is_empty() {
            self.view.close(self.grant, &self.ids)
        }
    }
}
struct CancelScan(Arc<AtomicBool>);
impl Drop for CancelScan {
    fn drop(&mut self) {
        self.0.store(true, Relaxed)
    }
}

pub struct Service {
    pub net: Arc<Network>,
    pub local: Handle,
    pub pushdown: bool,
    pub scans: Arc<Semaphore>,
    pub diagnostics: Arc<Semaphore>,
    pub windows: Arc<Semaphore>,
    pub cold_windows: Arc<Semaphore>,
    pub writes: Arc<Semaphore>,
}
#[tonic::async_trait]
impl Handler for Service {
    fn meter(
        &self,
        issuer: u64,
        tickets: &[super::wire::Ticket],
        tx: super::rpc::meter::Charges,
    ) -> Result<()> {
        let grant = tickets.first().context("empty budget request")?.grant;
        ensure!(
            grant.action == Action::Read
                && grant.ingress == issuer
                && !self.net.cfg.blocked(grant.tenant, grant.actor),
            "wrong budget owner"
        );
        for t in tickets {
            ensure!(t.grant == grant, "mixed meter grants");
            let v = self.local.view.lease(t)?;
            ensure!(v.snapshot.config().quotas.meter_io(), "unmetered ticket");
            let id = t.id;
            let tx = tx.clone();
            ensure!(
                v.snapshot
                    .cold
                    .meter
                    .set(Box::new(move |used| {
                        super::rpc::meter::before_io(&tx, id, used)
                    }))
                    .is_ok(),
                "duplicate budget stream"
            );
        }
        Ok(())
    }
    async fn dispatch(
        &self,
        peer: &str,
        from: Role,
        call: Call,
        until: Instant,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<Reply> {
        let cfg = &self.net.cfg;
        let ingress = xxhash_rust::xxh3::xxh3_64(peer.as_bytes());
        match call {
            Call::Status if matches!(from, Role::Insert | Role::Select) => {
                self.local.gateway_probe(until, permit).await
            }
            Call::Status => self.local.ask(call, until, permit).await,
            Call::PutMetadata { grant, .. }
                if from == Role::Insert
                    && grant.ingress == ingress
                    && !cfg.blocked(grant.tenant, grant.actor)
                    && grant.fresh(super::wall_ms())
                    && grant.action == Action::Write =>
            {
                self.local.ask(call, until, permit).await
            }
            Call::ReadMetadata { grant }
                if from == Role::Select
                    && grant.ingress == ingress
                    && !cfg.blocked(grant.tenant, grant.actor)
                    && grant.fresh(super::wall_ms())
                    && grant.action == Action::Read =>
            {
                let view = &self.local.view;
                ensure!(
                    view.records
                        .read()
                        .get(&grant.tenant)
                        .is_some_and(|r| grant.permits(r, Action::Read)),
                    "expired metadata authority"
                );
                let values = view
                    .descriptions
                    .read()
                    .get(&grant.tenant)
                    .cloned()
                    .unwrap_or_default();
                Ok(Reply::Schema(Box::new((*values).clone())))
            }
            Call::Schema { .. } if matches!(from, Role::Admin | Role::Repair | Role::Backup) => {
                self.local.ask(call, until, permit).await
            }
            Call::MergeSchema { .. } if matches!(from, Role::Admin | Role::Repair) => {
                self.local.ask(call, until, permit).await
            }
            Call::Checkpoint { .. }
            | Call::Capture { .. }
            | Call::Thaw { .. }
            | Call::DropCapture { .. }
            | Call::Inventory { .. }
            | Call::BackupData { .. }
                if matches!(from, Role::Admin | Role::Backup) =>
            {
                self.local.ask(call, until, permit).await
            }
            Call::Deletion { grant, .. }
                if from == Role::Select
                    && grant.ingress == ingress
                    && !cfg.blocked(grant.tenant, grant.actor)
                    && grant.fresh(super::wall_ms())
                    && matches!(grant.action, Action::Delete | Action::Operate) =>
            {
                self.local.ask(call, until, permit).await
            }
            Call::Inspect { .. } | Call::Replace { .. } | Call::Release { .. }
                if matches!(from, Role::Admin | Role::Repair) =>
            {
                self.local.ask(call, until, permit).await
            }
            Call::RetainRepair { id } if matches!(from, Role::Admin | Role::Repair) => {
                self.local.work.retain(id)
            }
            Call::Fetch {
                id,
                tenant,
                offset,
                known,
            } if matches!(from, Role::Admin | Role::Repair) => {
                let t = self.local.work.clone();
                let r = tokio::task::spawn_blocking(move || t.fetch(id, tenant, offset, known))
                    .await??;
                if let Reply::Data(data) = &r {
                    self.net
                        .metrics
                        .snapshot_bytes
                        .fetch_add(data.len() as u64, Relaxed);
                }
                Ok(r)
            }
            Call::Upload {
                id,
                tenant,
                part,
                offset,
                block,
            } if matches!(from, Role::Admin | Role::Repair) => {
                let t = self.local.work.clone();
                let bytes = block.transmitted();
                let r =
                    tokio::task::spawn_blocking(move || t.upload(id, tenant, part, offset, block))
                        .await??;
                self.net
                    .metrics
                    .snapshot_bytes
                    .fetch_add(bytes as u64, Relaxed);
                Ok(r)
            }
            Call::WriteBatch(batch) => {
                ensure!(from == Role::Insert, "write requires an insert identity");
                ensure!(
                    !batch.is_empty()
                        && batch.iter().all(|w| w.grant.ingress == ingress
                            && !cfg.blocked(w.grant.tenant, w.grant.actor)
                            && w.grant == batch[0].grant),
                    "mixed tenant write"
                );
                let bytes = batch
                    .iter()
                    .map(|b| b.chunk.payload.len().max(b.chunk.logical as usize) + 192)
                    .sum::<usize>();
                let _permit = self
                    .writes
                    .clone()
                    .try_acquire_many_owned(bytes.try_into()?)
                    .context("write byte limit")?;

                ensure!(batch.len() <= 4096, "too many writes in batch");
                for write in &batch {
                    ensure!(
                        super::routing::authentic(&write.chunk),
                        "invalid batch digest"
                    );
                    let age = write.received.abs_diff(super::wall_ms());
                    ensure!(
                        age <= cfg.resources.request_timeout_ms + cfg.resources.max_clock_skew_ms,
                        "write clock skew or delayed batch ({age} ms)"
                    );
                }
                self.local.ask(Call::WriteBatch(batch), until, permit).await
            }
            Call::OpenRead { parts, now } => {
                ensure!(from == Role::Select, "read requires a select identity");
                let grant = parts.first().context("empty read coverage")?.grant;
                let mut seen = BTreeSet::new();
                ensure!(
                    grant.ingress == ingress
                        && !cfg.blocked(grant.tenant, grant.actor)
                        && parts.iter().all(|p| p.grant == grant
                            && p.shard < cfg.shard_count
                            && seen.insert(p.shard)),
                    "invalid read coverage"
                );
                let ids: Vec<_> = parts.iter().map(|p| p.id).collect();

                ensure!(
                    now.abs_diff(super::wall_ms())
                        <= cfg.resources.request_timeout_ms + cfg.resources.max_clock_skew_ms,
                    "read clock skew"
                );
                let mut opening = Opening {
                    view: &self.local.view,
                    grant,
                    ids,
                };
                let result = self
                    .local
                    .ask(Call::OpenRead { parts, now }, until, permit)
                    .await?;
                #[cfg(feature = "fault-injection")]
                if let Some(dir) = std::env::var_os("ZM_TEST_LINKS")
                    && std::fs::remove_file(
                        std::path::Path::new(&dir).join(format!("{}-lose-open", self.net.id)),
                    )
                    .is_ok()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    bail!("injected lost snapshot response")
                }
                #[cfg(feature = "fault-injection")]
                if let Some(dir) = std::env::var_os("ZM_TEST_LINKS")
                    && std::path::Path::new(&dir)
                        .join(format!("{}-pause-read", self.net.id))
                        .exists()
                {
                    tokio::time::sleep_until(until).await;
                }

                opening.ids.clear();
                Ok(result)
            }
            Call::CloseRead { grant, tickets } => {
                ensure!(
                    from == Role::Select && grant.ingress == ingress,
                    "wrong snapshot owner"
                );
                self.local.view.close(grant, &tickets);
                Ok(Reply::Done)
            }
            Call::Scan {
                tickets,
                spec,
                bytes,
                series,
            } => {
                let mut seen = BTreeSet::new();
                ensure!(
                    from == Role::Select
                        && !tickets.is_empty()
                        && tickets.iter().all(|t| t.grant.ingress == ingress
                            && !cfg.blocked(t.grant.tenant, t.grant.actor)
                            && t.grant == tickets[0].grant
                            && seen.insert(t.shard)),
                    "read requires a select identity"
                );
                let expected = match spec {
                    super::wire::Scan::Archive => crate::tenant::auth::Action::Archive,
                    super::wire::Scan::Usage => crate::tenant::auth::Action::Operate,
                    _ => crate::tenant::auth::Action::Read,
                };
                ensure!(
                    tickets[0].grant.action == expected,
                    "read context has a different purpose"
                );
                ensure!(
                    bytes <= ((cfg.query.query_memory_mib as u64) << 20)
                        && series <= cfg.query.query_max_series as u64,
                    "invalid scan allowance"
                );
                // A dashboard burst must not occupy the entire blocking
                // pool or reserve scan slots while waiting for CPU. Use the
                // same deadline and validate leases after both queues.
                let window = if self.pushdown
                    && let super::wire::Scan::Window { plan, .. } = &spec
                {
                    // Only real remote overlap can consume an I/O slot.
                    // The node scan limit and download permits still apply.
                    // Reacquire and check every lease after both queues.
                    let mut pool = &self.windows;
                    if let Some((lo, hi)) = crate::query::window_bounds(plan) {
                        for ticket in &tickets {
                            if self
                                .local
                                .view
                                .lease(ticket)?
                                .snapshot
                                .overlaps_archive(lo, hi)
                            {
                                pool = &self.cold_windows;
                                self.net.metrics.cold_window_scans.fetch_add(1, Relaxed);
                                break;
                            }
                        }
                    }
                    Some(match pool.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            let start = Instant::now();
                            let permit = timeout_at(until, pool.clone().acquire_owned()).await;
                            self.net
                                .metrics
                                .window_wait_ns
                                .fetch_add(start.elapsed().as_nanos() as u64, Relaxed);
                            self.net.metrics.window_waits.fetch_add(1, Relaxed);
                            permit??
                        }
                    })
                } else {
                    None
                };
                // Status only reads local manifests and counters. Keep it
                // available even when every scan worker is waiting for S3.
                let workers =
                    if matches!(spec, super::wire::Scan::Archive | super::wire::Scan::Usage) {
                        &self.diagnostics
                    } else {
                        &self.scans
                    };
                let permit = timeout_at(until, workers.clone().acquire_owned()).await??;
                let views = tickets
                    .iter()
                    .map(|t| self.local.view.lease(t))
                    .collect::<Result<Vec<_>>>()?;
                let revision = self.local.view.health.read().revision;
                if tickets.iter().any(|t| t.epoch < revision) {
                    self.net.metrics.retired_scans.fetch_add(1, Relaxed);
                }

                if expected == Action::Read {
                    ensure!(
                        views.iter().all(|v| !v.snapshot.config().quotas.meter_io()
                            || v.snapshot.cold.meter.get().is_some()),
                        "missing credit stream"
                    );
                }
                if !self.pushdown && matches!(spec, super::wire::Scan::Window { .. }) {
                    return Ok(Reply::Rows(Box::new(super::wire::ScanResult {
                        coverage: tickets,
                        fallback: true,
                        ..Default::default()
                    })));
                }
                let guard = CancelScan(Arc::default());
                let cancelled = guard.0.clone();
                let memo = self.local.images.windows().clone();
                let inputs_only = matches!(
                    spec,
                    super::wire::Scan::Window { version, .. }
                        if super::wire::window_inputs_only(version)
                );
                let result = tokio::task::spawn_blocking(move || {
                    let _permits = (permit, window);
                    crate::query::distributed::scan(
                        &views,
                        spec,
                        bytes as usize,
                        series as usize,
                        until,
                        &cancelled,
                        &memo,
                    )
                })
                .await?;
                match result {
                    Ok(mut result) => {
                        for ticket in &tickets {
                            self.local.view.lease(ticket)?;
                        }
                        result.coverage = tickets;
                        if inputs_only {
                            self.net.metrics.window_input_rows.fetch_add(
                                result
                                    .fold
                                    .as_ref()
                                    .map_or(result.rows.len() as u64, |s| s.rows),
                                Relaxed,
                            );
                        }
                        if let Some(fold) = result.fold.take() {
                            if !inputs_only {
                                self.net.metrics.window_folds.fetch_add(1, Relaxed);
                            }
                            return Ok(Reply::Folded(Box::new(result), fold));
                        }
                        Ok(Reply::Rows(Box::new(result)))
                    }
                    Err(e)
                        if matches!(
                            e.downcast_ref::<crate::storage::object::ColdFailure>(),
                            Some(crate::storage::object::ColdFailure::Quota)
                        ) =>
                    {
                        Ok(Reply::Quota)
                    }
                    Err(e) => match e.downcast::<crate::storage::SelectionLimit>() {
                        Ok(limit) => Ok(Reply::Rebudget(limit)),
                        Err(e) => Err(e),
                    },
                }
            }

            _ => bail!("operation not allowed for this storage client"),
        }
    }
}

//! Server-only storage RPC endpoint; enforces role, grant, clock skew, and concurrency limits.
use super::hash_id;
use super::rpc::{Charges, Handler, Network, Role, before_io};
use super::volume::{Handle, View};
use super::wire::{self, Call, Fold, Id, Reply, Scan, ScanResult, Ticket};
use crate::storage::{SelectionLimit, object::ColdFailure};
use crate::tenant::auth::{Action, Grant};
use anyhow::{Context, Result, bail, ensure};
use std::collections::BTreeSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout_at};

struct Opening<'a>(&'a View, Grant, Vec<Id>, Option<Id>);
impl Drop for Opening<'_> {
    fn drop(&mut self) {
        if !self.2.is_empty() {
            self.0.close(self.1, &self.2);
        }
        if let Some(id) = self.3 {
            self.0.close_vector(self.1, id);
        }
    }
}
struct CancelScan(Arc<AtomicBool>);
impl Drop for CancelScan {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

fn wrap_scan(
    mut r: ScanResult,
    fold: Option<Box<Fold>>,
    mode: Result<Vec<u8>, Vec<Ticket>>,
) -> Reply {
    match mode {
        Ok(covered) => {
            r.coverage.clear();
            Reply::VectorRows {
                result: Box::new(r),
                fold,
                covered,
            }
        }
        Err(tickets) => {
            r.coverage = tickets;
            match fold {
                Some(f) => Reply::Folded(Box::new(r), f),
                None => Reply::Rows(Box::new(r)),
            }
        }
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

impl Service {
    fn check(&self, from: Role, want: Role, ing: u64, g: Grant) -> bool {
        from == want && g.ingress == ing && !self.net.cfg.blocked(g.tenant, g.actor)
    }
    fn fresh(&self, from: Role, want: Role, ing: u64, g: Grant) -> bool {
        self.check(from, want, ing, g) && g.fresh(super::wall_ms())
    }
    fn max_age(&self) -> u64 {
        self.net.cfg.resources.request_timeout_ms + self.net.cfg.resources.max_clock_skew_ms
    }
    fn valid_bitset(&self, slots: &[u8]) -> bool {
        let n = self.net.cfg.shard_count;
        slots.len() == wire::slot_bitset_len(n) && wire::bitset_count(slots, n) > 0
    }
    fn ask_allowed(&self, from: Role, ing: u64, call: &Call) -> bool {
        match call {
            Call::Status => true,
            Call::Schema { .. } => matches!(from, Role::Admin | Role::Repair | Role::Backup),
            Call::MergeSchema { .. }
            | Call::Inspect { .. }
            | Call::Replace { .. }
            | Call::Release { .. } => {
                matches!(from, Role::Admin | Role::Repair)
            }
            Call::Checkpoint { .. }
            | Call::Capture { .. }
            | Call::Thaw { .. }
            | Call::DropCapture { .. }
            | Call::Inventory { .. }
            | Call::BackupData { .. } => matches!(from, Role::Admin | Role::Backup),
            Call::PutMetadata { grant: g, .. } => {
                self.fresh(from, Role::Insert, ing, *g) && g.action == Action::Write
            }
            Call::Deletion { grant: g, .. } => {
                self.fresh(from, Role::Select, ing, *g)
                    && matches!(g.action, Action::Delete | Action::Operate)
            }
            _ => false,
        }
    }

    async fn open(
        &self,
        now: i64,
        mut guard: Opening<'_>,
        call: Call,
        until: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        ensure!(
            now.abs_diff(super::wall_ms()) <= self.max_age(),
            "read clock skew"
        );
        let res = self.local.ask(call, until, permit).await?;
        #[cfg(feature = "fault-injection")]
        if let Some(dir) = std::env::var_os("ZM_TEST_LINKS") {
            let p = std::path::Path::new(&dir);
            if std::fs::remove_file(p.join(format!("{}-lose-open", self.net.id))).is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                bail!("injected lost snapshot response")
            }
            if p.join(format!("{}-pause-read", self.net.id)).exists() {
                tokio::time::sleep_until(until).await;
            }
        }
        guard.2.clear();
        guard.3 = None;
        Ok(res)
    }

    async fn scan(
        &self,
        grant: Grant,
        views: Vec<Arc<super::machine::Lease>>,
        spec: Scan,
        (bytes, series): (u64, u64),
        until: Instant,
        mode: Result<Vec<u8>, Vec<Ticket>>,
    ) -> Result<Reply> {
        let exp = match spec {
            Scan::Archive => Action::Archive,
            Scan::Usage => Action::Operate,
            _ => Action::Read,
        };
        let (q, m) = (&self.net.cfg.query, &self.net.metrics);
        ensure!(grant.action == exp, "read context mismatch");
        ensure!(
            bytes <= ((q.query_memory_mib as u64) << 20) && series <= q.query_max_series as u64,
            "invalid allowance"
        );
        let window = if self.pushdown
            && let Scan::Window { plan, .. } = &spec
        {
            let cold = crate::query::window_bounds(plan)
                .is_some_and(|(lo, hi)| views.iter().any(|v| v.snapshot.overlaps_archive(lo, hi)));
            let pool = if cold {
                m.cold_window_scans.fetch_add(1, Relaxed);
                &self.cold_windows
            } else {
                &self.windows
            };
            Some(match pool.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    let s = Instant::now();
                    let p = timeout_at(until, pool.clone().acquire_owned()).await;
                    m.window_wait_ns
                        .fetch_add(s.elapsed().as_nanos() as u64, Relaxed);
                    m.window_waits.fetch_add(1, Relaxed);
                    p??
                }
            })
        } else {
            None
        };
        let pool = if matches!(spec, Scan::Archive | Scan::Usage) {
            &self.diagnostics
        } else {
            &self.scans
        };
        let permit = timeout_at(until, pool.clone().acquire_owned()).await??;
        ensure!(views.iter().all(|v| v.valid()), "expired ticket");
        let rev = self.local.view.health.read().revision;
        if views.iter().any(|v| v.ticket.epoch < rev) {
            m.retired_scans.fetch_add(1, Relaxed);
        }
        let metered_ok = exp != Action::Read
            || views.iter().all(|v| {
                !v.snapshot.config().quotas.meter_io() || v.snapshot.cold.meter.get().is_some()
            });
        ensure!(metered_ok, "missing credit stream");
        if !self.pushdown && matches!(spec, Scan::Window { .. }) {
            return Ok(wrap_scan(
                ScanResult {
                    fallback: true,
                    ..Default::default()
                },
                None,
                mode,
            ));
        }
        let (guard, memo, chk) = (
            CancelScan(Arc::default()),
            self.local.images.windows().clone(),
            views.clone(),
        );
        let cancelled = guard.0.clone();
        let inputs_only =
            matches!(spec, Scan::Window { version, .. } if wire::window_inputs_only(version));
        let (b, s) = (bytes as usize, series as usize);
        let res = tokio::task::spawn_blocking(move || {
            let _p = (permit, window);
            crate::query::distributed::scan(&views, spec, b, s, until, &cancelled, &memo)
        })
        .await?;
        match res {
            Ok(mut r) => {
                ensure!(chk.iter().all(|v| v.valid()), "expired ticket");
                if inputs_only {
                    m.window_input_rows.fetch_add(
                        r.fold.as_ref().map_or(r.rows.len() as u64, |s| s.rows),
                        Relaxed,
                    );
                }
                let fold = r.fold.take();
                if fold.is_some() && !inputs_only {
                    m.window_folds.fetch_add(1, Relaxed);
                }
                Ok(wrap_scan(r, fold, mode))
            }
            Err(e) if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) => {
                Ok(Reply::Quota)
            }
            Err(e) => match e.downcast::<SelectionLimit>() {
                Ok(l) => Ok(Reply::Rebudget(l)),
                Err(e) => Err(e),
            },
        }
    }
}

#[tonic::async_trait]
impl Handler for Service {
    fn meter(&self, issuer: u64, tickets: &[Ticket], tx: Charges) -> Result<()> {
        let g = tickets.first().context("empty budget request")?.grant;
        ensure!(
            g.action == Action::Read
                && g.ingress == issuer
                && !self.net.cfg.blocked(g.tenant, g.actor),
            "wrong budget owner"
        );
        for t in tickets {
            ensure!(t.grant == g, "mixed meter grants");
            let v = self.local.view.lease(t)?;
            ensure!(v.snapshot.config().quotas.meter_io(), "unmetered ticket");
            let (id, tx) = (t.id, tx.clone());
            ensure!(
                v.snapshot
                    .cold
                    .meter
                    .set(Box::new(move |u| before_io(&tx, id, u)))
                    .is_ok(),
                "duplicate meter"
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
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply> {
        let (ing, v, m) = (hash_id(peer), &self.local.view, &self.net.metrics);
        if matches!(call, Call::Status) && matches!(from, Role::Insert | Role::Select) {
            return self.local.gateway_probe(until, permit).await;
        }
        if self.ask_allowed(from, ing, &call) {
            return self.local.ask(call, until, permit).await;
        }
        match &call {
            Call::WriteBatch(batch) => {
                let ok = !batch.is_empty()
                    && batch.len() <= 4096
                    && batch.iter().all(|w| {
                        self.check(from, Role::Insert, ing, w.grant) && w.grant == batch[0].grant
                    });
                ensure!(ok, "mixed or invalid tenant write");
                let bytes: usize = batch
                    .iter()
                    .map(|b| b.chunk.payload.len().max(b.chunk.logical as usize) + 192)
                    .sum();
                let _p = self
                    .writes
                    .clone()
                    .try_acquire_many_owned(bytes.try_into()?)
                    .context("write byte limit")?;
                let age = self.max_age();
                for w in batch {
                    ensure!(super::routing::authentic(&w.chunk), "invalid batch digest");
                    ensure!(
                        w.received.abs_diff(super::wall_ms()) <= age,
                        "write clock skew"
                    );
                }
                return self.local.ask(call, until, permit).await;
            }
            Call::OpenRead { parts, now } => {
                let (g, mut seen, n) = (
                    parts.first().context("empty open")?.grant,
                    BTreeSet::new(),
                    self.net.cfg.shard_count,
                );
                let ok = self.check(from, Role::Select, ing, g)
                    && parts
                        .iter()
                        .all(|p| p.grant == g && p.shard < n && seen.insert(p.shard));
                ensure!(ok, "invalid read coverage");
                let guard = Opening(v, g, parts.iter().map(|p| p.id).collect(), None);
                return self.open(*now, guard, call, until, permit).await;
            }
            Call::OpenVector {
                grant,
                id,
                now,
                slots,
                ..
            } => {
                ensure!(
                    self.check(from, Role::Select, ing, *grant) && self.valid_bitset(slots),
                    "invalid vector open"
                );
                let guard = Opening(v, *grant, vec![], Some(*id));
                return self.open(*now, guard, call, until, permit).await;
            }
            _ => {}
        }
        let repair_ok = matches!(from, Role::Admin | Role::Repair);
        match call {
            Call::ReadMetadata { grant: g }
                if self.fresh(from, Role::Select, ing, g) && g.action == Action::Read =>
            {
                let ok = v
                    .records
                    .read()
                    .get(&g.tenant)
                    .is_some_and(|r| g.permits(r, Action::Read));
                ensure!(ok, "expired metadata");
                let desc = v
                    .descriptions
                    .read()
                    .get(&g.tenant)
                    .map_or_else(Default::default, |x| (**x).clone());
                Ok(Reply::Schema(Box::new(desc)))
            }
            Call::RetainRepair { id } if repair_ok => self.local.work.retain(id),
            Call::Fetch {
                id,
                tenant,
                offset,
                known,
            } if repair_ok => {
                let w = self.local.work.clone();
                let r = tokio::task::spawn_blocking(move || w.fetch(id, tenant, offset, known))
                    .await??;
                if let Reply::Data(d) = &r {
                    m.snapshot_bytes.fetch_add(d.len() as u64, Relaxed);
                }
                Ok(r)
            }
            Call::Upload {
                id,
                tenant,
                part,
                offset,
                block,
            } if repair_ok => {
                let (w, bytes) = (self.local.work.clone(), block.transmitted());
                let r =
                    tokio::task::spawn_blocking(move || w.upload(id, tenant, part, offset, block))
                        .await??;
                m.snapshot_bytes.fetch_add(bytes as u64, Relaxed);
                Ok(r)
            }
            Call::CloseRead { grant, tickets } if from == Role::Select && grant.ingress == ing => {
                v.close(grant, &tickets);
                Ok(Reply::Done)
            }
            Call::CloseVector { grant, id } if from == Role::Select && grant.ingress == ing => {
                v.close_vector(grant, id);
                Ok(Reply::Done)
            }
            Call::Scan {
                tickets,
                spec,
                bytes,
                series,
            } => {
                let mut seen = BTreeSet::new();
                let g = tickets.first().map(|t| t.grant);
                let ok = g.is_some_and(|g| {
                    tickets.iter().all(|t| {
                        self.check(from, Role::Select, ing, t.grant)
                            && t.grant == g
                            && seen.insert(t.shard)
                    })
                });
                ensure!(ok, "read requires select identity");
                let views = tickets
                    .iter()
                    .map(|t| v.lease(t))
                    .collect::<Result<Vec<_>>>()?;
                let g = g.unwrap();
                self.scan(g, views, spec, (bytes, series), until, Err(tickets))
                    .await
            }
            Call::ScanVector {
                grant,
                id,
                epoch,
                policy,
                slots,
                spec,
                bytes,
                series,
            } => {
                ensure!(
                    self.check(from, Role::Select, ing, grant) && self.valid_bitset(&slots),
                    "invalid vector scan"
                );
                let views =
                    v.vector_leases(grant, id, epoch, policy, &slots, self.net.cfg.shard_count)?;
                self.scan(grant, views, spec, (bytes, series), until, Ok(slots))
                    .await
            }
            _ => bail!("operation not allowed for this storage client"),
        }
    }
}

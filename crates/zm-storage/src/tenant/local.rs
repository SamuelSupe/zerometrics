//! Standalone authority. The tenant gate is held through the last read or
//! write response. Changes queue an exclusive barrier before updating disk.
mod store;

use super::{
    Record, State, TenantId,
    auth::{Action, Denied, Grant, Principal, TenantContext},
    directory::{Audit, Revision},
    quota::{Charge, Ledger},
};
use crate::storage::object::transfer::{self, Bundle};
use crate::{
    config::Config,
    storage::{Database, now_ms, pool::Pool},
};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::PathBuf,
    sync::Arc,
};
use store::{AuditStore, DIRECTORY_FORMAT, Directory, LedgerEvent, LedgerLog};
use tokio::sync::{OwnedRwLockReadGuard, RwLock as Barrier, watch};

#[derive(Default)]
struct Slot {
    gate: Arc<Barrier<()>>,
    readers: watch::Sender<()>,
    writers: Arc<Barrier<()>>,
    db: Mutex<Option<Database>>,
    blocker: Mutex<Option<String>>,
}
pub struct Local {
    pub cfg: Config,
    dir: PathBuf,
    state: RwLock<Directory>,
    audits: Mutex<AuditStore>,
    // Lock hierarchy for ledger state: `ledgers` -> `ledger[id]` (ascending TenantId) -> `ledger_log`.
    ledgers: RwLock<BTreeMap<TenantId, Arc<Mutex<Ledger>>>>,
    ledger_log: Mutex<LedgerLog>,
    slots: Mutex<BTreeMap<TenantId, Arc<Slot>>>,
    pool: Pool,
    objects: Arc<crate::storage::object::Pool>,
    _lock: File,
}
pub struct Bound {
    pub context: TenantContext,
    pub db: Database,
    pub revocation: Option<watch::Receiver<()>>,
    _guard: Arc<OwnedRwLockReadGuard<()>>,
    _writer: Option<OwnedRwLockReadGuard<()>>,
}

impl Local {
    pub fn open(cfg: Config) -> Result<Arc<Self>> {
        let root = &cfg.data_dir;
        fs::create_dir_all(root)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("LOCK"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        ensure!(
            !["MANIFEST", "series.log", "IDENTITY", "raft.redb"]
                .iter()
                .any(|s| root.join(s).exists()),
            "standalone 0.3 requires a new tenant volume"
        );
        let dir = root.join("directory");
        let path = dir.join("TENANTS");
        let state = if path.try_exists()? {
            let d = Directory::read(&path)?;
            ensure!(
                d.cluster == cfg.cluster_id,
                "tenant directory cluster mismatch"
            );
            d
        } else {
            ensure!(
                !root.join("shards").try_exists()?,
                "tenant directory missing from existing volume"
            );
            fs::create_dir_all(&dir)?;
            let d = Directory {
                format: DIRECTORY_FORMAT,
                cluster: cfg.cluster_id.clone(),
                records: cfg.platform.records(&cfg)?,
            };
            d.save(&dir)?;
            crate::storage::journal::sync_dir(root)?;
            d
        };
        ensure!(
            state
                .records
                .values()
                .filter(|r| r.tenant.state != State::Purged)
                .count()
                <= cfg.platform.node_resources.max_open_tenants,
            "tenant capacity below existing reservations"
        );
        let audits = AuditStore::open(&dir)?;
        let (ledger_log, ledgers) = LedgerLog::open(&dir, &state.records)?;
        let pool = Pool::new(&cfg);
        let node = Arc::new(Self {
            objects: crate::storage::object::Pool::new(&cfg.platform, &cfg.cluster_id, root),
            cfg,
            dir,
            state: RwLock::new(state),
            audits: Mutex::new(audits),
            ledgers: RwLock::new(ledgers),
            ledger_log: Mutex::new(ledger_log),
            slots: Default::default(),
            pool,
            _lock: lock,
        });
        let records = node.state.read().records.clone();
        for (id, r) in &records {
            if r.tenant.state != State::Purged && node.path(*id).try_exists()? {
                node.open_db(r, &node.slot(*id))?;
            }
            if r.purging() || r.tenant.state == State::Purged {
                node.start_reaper(*id);
            }
        }
        Ok(node)
    }
    pub fn ready(&self) -> bool {
        self.slots.lock().values().all(|v| {
            v.db.try_lock()
                .is_none_or(|db| db.as_ref().is_none_or(Database::ready))
        })
    }
    pub fn path(&self, id: TenantId) -> PathBuf {
        self.cfg
            .data_dir
            .join("shards/0000/tenants")
            .join(id.to_string())
    }
    fn slot(&self, id: TenantId) -> Arc<Slot> {
        self.slots.lock().entry(id).or_default().clone()
    }
    pub fn has_room(&self) -> bool {
        self.cfg.platform.has_room(&self.state.read().records)
    }
    pub fn record(&self, id: TenantId) -> Option<Record> {
        self.state.read().records.get(&id).cloned()
    }
    fn open_db(&self, record: &Record, slot: &Slot) -> Result<Database> {
        let mut db = slot.db.lock();
        if let Some(d) = db.as_ref() {
            return Ok(d.clone());
        }
        let mut config = record.engine(&self.cfg, 0, 1);
        self.objects.attach(&mut config, record)?;
        config.data_dir = self.path(record.id());
        for dir in ["shards", "shards/0000", "shards/0000/tenants"] {
            let path = self.cfg.data_dir.join(dir);
            if !path.try_exists()? {
                fs::create_dir_all(&path)?;
                crate::storage::journal::sync_dir(
                    path.parent().context("missing shard parent directory")?,
                )?;
            }
        }
        let opened = self.pool.open(config, record.tenant.state.maintenance())?;
        let tenant_path = self.path(record.id());
        crate::storage::journal::sync_dir(
            tenant_path
                .parent()
                .context("missing tenant parent directory")?,
        )?;
        opened.start_archive();
        *db = Some(opened.clone());
        Ok(opened)
    }
    pub async fn bind(self: &Arc<Self>, p: Principal) -> Result<Bound, Denied> {
        let id = p.id;
        let r = self.record(id).ok_or(Denied::Forbidden)?;
        let context = p.bind(&self.cfg.cluster_id, r)?;
        let slot = self.slot(id);
        let revocation = (context.grant.action == Action::Read).then(|| slot.readers.subscribe());
        let guard = Arc::new(slot.gate.clone().read_owned().await);
        let writer = if context.grant.action == Action::Write {
            Some(slot.writers.clone().read_owned().await)
        } else {
            None
        };
        if !self.current(&context) {
            return Err(Denied::Forbidden);
        }
        let ready = slot.db.lock().clone();
        let db = if let Some(d) = ready {
            d
        } else {
            let node = self.clone();
            let record = context.record.clone();
            tokio::task::spawn_blocking(move || node.open_db(&record, &slot))
                .await
                .map_err(|_| Denied::Unavailable)?
                .map_err(|e| {
                    tracing::error!(%id,error=%e,"opening tenant");
                    Denied::Unavailable
                })?
        };
        let db = if context.grant.action == Action::Read {
            let budget = Arc::new(crate::storage::object::Budget::local(guard.clone()));
            if context.record.tenant.quotas.meter_reads() {
                let grant = context.grant;
                let node = self.clone();
                let _ = budget.meter.set(Box::new(move |used| {
                    use crate::storage::object::ColdFailure;
                    let op = Charge::Read {
                        id: grant.request,
                        lease: grant.request,
                        used,
                    };
                    match node.apply_charge(grant, op) {
                        Ok(true) => Ok(()),
                        Ok(false) => Err(ColdFailure::Quota.into()),
                        Err(_) => Err(ColdFailure::Unavailable.into()),
                    }
                }));
            }
            db.with_budget(budget)
        } else {
            db
        };
        Ok(Bound {
            context,
            db,
            revocation,
            _guard: guard,
            _writer: writer,
        })
    }
    pub fn current(&self, c: &TenantContext) -> bool {
        c.cluster.as_ref() == self.cfg.cluster_id
            && c.grant.fresh(now_ms())
            && self
                .state
                .read()
                .records
                .get(&c.grant.tenant)
                .is_some_and(|r| c.grant.permits(r, c.grant.action))
    }
    fn ledger(&self, id: TenantId) -> Arc<Mutex<Ledger>> {
        if let Some(l) = self.ledgers.read().get(&id) {
            return l.clone();
        }
        self.ledgers.write().entry(id).or_default().clone()
    }
    fn maybe_compact_ledgers(&self, need_compact: bool) {
        if !need_compact {
            return;
        }
        // Snapshot every tenant ledger in ascending TenantId order before locking
        // `ledger_log` (preserving `ledgers -> ledger[id] -> ledger_log`), then hold
        // `ledger_log` across snapshot write + log truncation so no concurrent event
        // appended to `LEDGER.log` can be lost.
        let mut log = {
            let ledgers = self.ledgers.read();
            let guards: Vec<_> = ledgers.iter().map(|(&id, l)| (id, l.lock())).collect();
            let log = self.ledger_log.lock();
            if !log.needs_compact() {
                return;
            }
            let snap: BTreeMap<TenantId, Ledger> = guards
                .into_iter()
                .map(|(id, guard)| (id, guard.clone()))
                .collect();
            drop(ledgers);
            (log, snap)
        };
        if let Err(e) = log.0.compact(&log.1) {
            tracing::warn!(error=%e, "ledger compaction failed");
        }
    }
    fn transaction<T>(&self, apply: impl FnOnce(&mut Directory) -> Result<T>) -> Result<T> {
        let mut d = self.state.write();
        let mut next = d.clone();
        let out = apply(&mut next)?;
        next.save(&self.dir)?;
        *d = next;
        Ok(out)
    }
    pub async fn elect(
        self: &Arc<Self>,
        grant: Grant,
        groups: Vec<super::quota::Candidate>,
    ) -> Result<Vec<bool>, Denied> {
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = now_ms();
            let policy = {
                let state = node.state.read();
                let r = state
                    .records
                    .get(&grant.tenant)
                    .ok_or_else(|| anyhow::anyhow!("unknown tenant"))?;
                ensure!(
                    grant.fresh(now) && grant.permits(r, Action::Write),
                    "tenant generation changed"
                );
                r.tenant
                    .ha
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("HA disabled"))?
            };
            let ledger = node.ledger(grant.tenant);
            let mut guard = ledger.lock();
            let out = guard.elect(&policy, now, &groups);
            // Persist HA leader election + dropped counters with fdatasync (O(1) append, no TENANTS rewrite).
            let compact = node.ledger_log.lock().append(
                &LedgerEvent::Elect {
                    tenant: grant.tenant,
                    now,
                    groups,
                },
                true,
            )?;
            drop(guard);
            node.maybe_compact_ledgers(compact);
            Ok(out)
        })
        .await
        .map_err(|_| Denied::Unavailable)?
        .map_err(|_| Denied::Unavailable)?
        .ok_or(Denied::Quota)
    }
    pub async fn charge(self: &Arc<Self>, c: &TenantContext, op: Charge) -> Result<(), Denied> {
        if !self.current(c) {
            return Err(Denied::Forbidden);
        }
        let grant = c.grant;
        let accepted = self
            .apply_charge(grant, op)
            .map_err(|_| Denied::Unavailable)?;
        if accepted { Ok(()) } else { Err(Denied::Quota) }
    }
    fn apply_charge(&self, grant: Grant, op: Charge) -> Result<bool> {
        let now = now_ms();
        let quotas = {
            let state = self.state.read();
            let r = state
                .records
                .get(&grant.tenant)
                .ok_or_else(|| anyhow::anyhow!("unknown tenant"))?;
            ensure!(
                grant.fresh(now) && grant.permits(r, grant.action),
                "tenant generation changed"
            );
            r.tenant.quotas.clone()
        };
        let ledger = self.ledger(grant.tenant);
        let mut guard = ledger.lock();
        let accepted = guard.charge(&quotas, now, op);
        // Ephemeral in-flight queue/query/release operations stay in memory unless
        // read-metering is enabled (in which case Query/Release must be logged so
        // replayed Read charges find their active query slot).
        let persist = matches!(op, Charge::Write { .. } | Charge::Read { .. })
            || (quotas.meter_reads()
                && matches!(op, Charge::Query { .. } | Charge::Release { .. }));
        let compact = if persist {
            self.ledger_log.lock().append(
                &LedgerEvent::Charge {
                    tenant: grant.tenant,
                    now,
                    op,
                },
                false,
            )?
        } else {
            false
        };
        drop(guard);
        self.maybe_compact_ledgers(compact);
        Ok(accepted)
    }
    pub async fn revise(self: &Arc<Self>, revision: Revision) -> Result<()> {
        let id = revision.next.id();
        let prior = self.record(id);
        revision.check(prior.as_ref())?;
        if revision.changes_archive(prior.as_ref()) {
            self.objects.check_binding(&revision.next).await?;
        }
        let slot = self.slot(id);
        // Queue the exclusive barrier before waking readers so nobody can
        // enter the old generation between the notification and the barrier.
        let writer = slot.gate.clone().write_owned();
        tokio::pin!(writer);
        let guard = match futures_util::poll!(writer.as_mut()) {
            std::task::Poll::Ready(g) => g,
            std::task::Poll::Pending => {
                slot.readers.send_replace(());
                writer.await
            }
        };
        let node = self.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _guard = guard;
            revision.check(node.record(id).as_ref())?;
            drop(slot.db.lock().take());
            node.objects.clear(id)?;
            let purging = revision.next.purging();
            let restart = revision.next.tenant.state.maintenance() && node.path(id).try_exists()?;
            let audit = revision.audit.clone();
            let reset_ha = node.transaction(|d| {
                revision.check(d.records.get(&id))?;
                ensure!(
                    d.records.contains_key(&id) || node.cfg.platform.has_room(&d.records),
                    "tenant capacity reached"
                );
                let ha_changed = d.records.get(&id).and_then(|r| r.tenant.ha.as_ref())
                    != revision.next.tenant.ha.as_ref();
                d.records.insert(id, revision.next);
                Ok(ha_changed)
            })?;
            node.audits.lock().push(audit)?;
            if let Some(ledger) = node.ledgers.read().get(&id).cloned() {
                let mut l = ledger.lock();
                l.advance_epoch();
                let mut log = node.ledger_log.lock();
                let mut compact = log.append(&LedgerEvent::AdvanceEpoch(id), true)?;
                if reset_ha {
                    l.reset_collectors();
                    compact |= log.append(&LedgerEvent::ResetCollectors(id), true)?;
                }
                drop(log);
                drop(l);
                node.maybe_compact_ledgers(compact);
            }
            if purging {
                node.start_reaper(id);
            } else if restart {
                let record = node.record(id).context("missing revised tenant record")?;
                node.open_db(&record, &slot)?;
            }
            Ok(())
        })
        .await?
    }
    fn start_reaper(self: &Arc<Self>, id: TenantId) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(node) = weak.upgrade() else {
                    break;
                };
                let slot = node.slot(id);
                let reason = match node.reap(id, &slot).await {
                    Ok(blocker) => blocker,
                    Err(e) => {
                        if slot.blocker.lock().is_none() {
                            tracing::warn!(tenant=%id,error=%e,"reclamation pending");
                        }
                        Some("storage_unavailable")
                    }
                };
                *slot.blocker.lock() = reason.map(String::from);
                if reason.is_none() {
                    break;
                }
                drop(node);
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        });
    }
    async fn reap(
        self: &Arc<Self>,
        id: TenantId,
        slot: &Arc<Slot>,
    ) -> Result<Option<&'static str>> {
        let _guard = slot.gate.write().await;
        let r = self
            .record(id)
            .ok_or_else(|| anyhow::anyhow!("unknown purge tenant"))?;
        let path = self.path(id);
        if r.purging() {
            if path.try_exists()? {
                let db = self.open_db(&r, slot)?;
                if let Some(reason) = db.snapshot().reaper().check(&r, true).await? {
                    return Ok(Some(reason));
                }
            }
            // Persist the tombstone before unlinking. If interrupted, startup
            // sees only an inaccessible namespace and can finish the cleanup.
            let cleared = {
                let audits = self.audits.lock();
                Audit::cleared(&audits.entries, id)?
            };
            self.transaction(|d| {
                d.records
                    .get_mut(&id)
                    .context("unknown purge tenant")?
                    .finish_purge(r.auth_epoch)?;
                Ok(())
            })?;
            self.audits.lock().push(cleared)?;
            let compact = {
                let mut ledgers = self.ledgers.write();
                ledgers.remove(&id);
                self.ledger_log
                    .lock()
                    .append(&LedgerEvent::Remove(id), true)?
            };
            self.maybe_compact_ledgers(compact);
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("purge_after_tombstone");
        } else {
            ensure!(r.tenant.state == State::Purged, "purge not confirmed");
        }
        drop(slot.db.lock().take());
        self.objects.clear(id)?;
        if path.try_exists()? {
            fs::remove_dir_all(&path)?;
            crate::storage::journal::sync_dir(
                path.parent().context("missing tenant parent directory")?,
            )?;
        }
        Ok(None)
    }
    pub fn deletion(&self, r: &Record) -> super::directory::Deletion {
        let mut d = super::directory::Deletion::begin(r, now_ms());
        if r.purging() {
            d.blockers.insert(
                self.slot(r.id())
                    .blocker
                    .lock()
                    .clone()
                    .unwrap_or_else(|| "reclaiming".into()),
            );
        } else if r.tenant.state == State::Purged && self.path(r.id()).exists() {
            d.blockers.insert("local_data".into());
        }
        d
    }
    pub async fn audit(self: &Arc<Self>, audit: Audit) -> Result<()> {
        let node = self.clone();
        tokio::task::spawn_blocking(move || node.audits.lock().push(audit)).await?
    }
    pub async fn backup(self: &Arc<Self>, ctx: TenantContext, root: PathBuf) -> Result<String> {
        let slot = self.slot(ctx.grant.tenant);
        let guard = slot.gate.clone().read_owned().await;
        let writers = slot.writers.clone().write_owned().await;
        ensure!(self.current(&ctx), "stale tenant backup");
        let node = self.clone();
        let record = ctx.record.clone();
        let db = tokio::task::spawn_blocking(move || node.open_db(&record, &slot)).await??;
        let maintenance = db.pause_for_export()?;
        db.checkpoint().await?;
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = (guard, writers, maintenance);
            let stage = transfer::Stage::begin(&root, ctx.grant.tenant)?;
            let at = now_ms();
            let file = File::create_new(Bundle::part(stage.path(), 0))?;
            db.export_snapshot(at, || node.current(&ctx))?
                .export_tenant(file, None, || node.current(&ctx))?;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("tenant_backup_before_publish");
            Bundle::finish(
                stage,
                node.cfg.cluster_id.clone(),
                (*ctx.record).clone(),
                at,
                1,
                false,
            )
        })
        .await?
    }
    pub async fn restore(
        self: &Arc<Self>,
        bundle: Bundle,
        record: Record,
        source: Principal,
        until: i64,
    ) -> Result<()> {
        let id = record.id();
        let source_guard = self.slot(source.id).gate.clone().read_owned().await;
        let slot = self.slot(id);
        let guard = slot.gate.clone().write_owned().await;
        let node = self.clone();
        tokio::task::spawn_blocking(move || {
            let _locks = (source_guard, guard);
            let valid = || {
                now_ms() < until
                    && node
                        .record(source.id)
                        .is_some_and(|r| r.auth_epoch == source.epoch)
                    && node.record(id).as_ref() == Some(&record)
            };
            ensure!(
                valid() && record.restoring == Some(bundle.digest),
                "stale tenant restore"
            );
            let plan = bundle.plan(&record, &node.cfg, 1, false, &node.objects, valid)?;
            let path = node.path(id);
            let parent = path.parent().context("missing tenant parent directory")?;
            fs::create_dir_all(parent)?;
            let stage = transfer::Stage::begin(parent, id)?;
            let mut cfg = record.engine(&node.cfg, 0, 1);
            node.objects.attach(&mut cfg, &record)?;
            cfg.data_dir = stage.path().to_owned();
            let installed = transfer::install(
                &plan.path(0),
                &plan.parts[0],
                &cfg,
                stage.path(),
                false,
                false,
            )?;
            let check = node.pool.open(cfg, false)?;
            ensure!(
                check.snapshot().series_count() == installed.orders.len()
                    && check.snapshot().metadata().as_ref() == &plan.metadata
                    && valid(),
                "restored dictionary verification failed"
            );
            drop(check);
            drop(slot.db.lock().take());
            // The durable Creating record binds this path to this exact root.
            // After a crash, replacing the same unpublished build is safe.
            if path.try_exists()? {
                fs::remove_dir_all(&path)?;
            }
            fs::rename(stage.path(), &path)?;
            crate::storage::journal::sync_dir(parent)?;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("tenant_restore_after_install");
            Ok(())
        })
        .await?
    }
    pub fn usage(&self, id: TenantId) -> super::quota::Report {
        self.ledgers
            .read()
            .get(&id)
            .map(|l| l.lock().report(now_ms()))
            .unwrap_or_default()
    }
    pub fn history(&self, id: TenantId) -> Vec<Audit> {
        self.audits
            .lock()
            .entries
            .iter()
            .filter(|e| e.tenant == id)
            .rev()
            .take(100)
            .cloned()
            .collect()
    }
}

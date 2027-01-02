//! Standalone authority: per-tenant barrier gates + offloaded LSN ledger writer.
mod store;

use super::auth::{Action, Denied, Grant, Principal, TenantContext};
use super::directory::{Audit, Revision};
use super::quota::{Charge, Ledger};
use super::{Platform, Record, State, TenantId};
use crate::config::Config;
use crate::storage::object::transfer::{self, Bundle};
use crate::storage::{Database, now_ms, pool::Pool};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use store::{
    AuditStore, DIRECTORY_FORMAT, Directory, LedgerEvent, LedgerLog, LedgerMap, LedgerWriter,
};
use tokio::sync::{OwnedRwLockReadGuard, RwLock as Barrier, oneshot, watch};

macro_rules! local_types {
    { $($(#[$m:meta])* $vis:vis struct $n:ident { $($fv:vis $f:ident : $t:ty),+ $(,)? })+ } => {
        $($(#[$m])* $vis struct $n { $($fv $f: $t,)+ })+
    };
}
local_types! {
    #[derive(Default)]
    struct Slot { gate: Arc<Barrier<()>>, readers: watch::Sender<()>, writers: Arc<Barrier<()>>, db: Mutex<Option<Database>>, blocker: Mutex<Option<String>> }
    pub struct Local {
        pub cfg: Config, live_cfg: RwLock<Config>, dir: PathBuf, state: RwLock<Directory>, audits: Mutex<AuditStore>,
        ledgers: Arc<RwLock<LedgerMap>>, ledger_writer: LedgerWriter,
        slots: Mutex<BTreeMap<TenantId, Arc<Slot>>>, pool: Pool, objects: Arc<crate::storage::object::Pool>, _lock: File,
    }
    pub struct Bound {
        pub context: TenantContext, pub db: Database, pub revocation: Option<watch::Receiver<()>>,
        _guard: Arc<OwnedRwLockReadGuard<()>>, _writer: Option<OwnedRwLockReadGuard<()>>,
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await?
}
fn sync_parent(p: &Path) -> Result<()> {
    crate::storage::journal::sync_dir(p.parent().context("missing parent")?)
}
fn wait_sync(rx: oneshot::Receiver<Result<()>>) -> Result<()> {
    rx.blocking_recv()
        .map_err(|_| anyhow::anyhow!("ledger writer stopped"))?
}
async fn wait_async(rx: oneshot::Receiver<Result<()>>) -> Result<(), Denied> {
    rx.await
        .map_err(|_| Denied::Unavailable)?
        .map_err(|_| Denied::Unavailable)
}

impl Local {
    pub fn open(cfg: Config) -> Result<Arc<Self>> {
        let root = &cfg.data_dir;
        fs::create_dir_all(root)?;
        let mut o = OpenOptions::new();
        let lock = o.create(true).write(true).open(root.join("LOCK"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let legacy = ["MANIFEST", "series.log", "IDENTITY", "raft.redb"];
        let has_old = legacy.iter().any(|s| root.join(s).exists());
        ensure!(!has_old, "standalone 0.3 needs new volume");
        let (dir, path) = (root.join("directory"), root.join("directory/TENANTS"));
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
                "tenant directory missing"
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
        let cap = cfg.platform.node_resources.max_open_tenants;
        ensure!(
            Platform::live_count(&state.records) <= cap,
            "tenant capacity exceeded"
        );
        let (audits, (llog, map)) = (
            AuditStore::open(&dir)?,
            LedgerLog::open(&dir, &state.records)?,
        );
        let ledgers = Arc::new(RwLock::new(map));
        let ledger_writer = LedgerWriter::start(llog, ledgers.clone())?;
        let objects = crate::storage::object::Pool::new(&cfg.platform, &cfg.cluster_id, root);
        let (pool, state, audits, slots) = (
            Pool::new(&cfg),
            RwLock::new(state),
            Mutex::new(audits),
            Default::default(),
        );
        let live_cfg = RwLock::new(cfg.clone());
        let node = Arc::new(Self {
            cfg,
            live_cfg,
            dir,
            state,
            audits,
            ledgers,
            ledger_writer,
            slots,
            pool,
            objects,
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
        let ok = |v: &Arc<Slot>| {
            v.db.try_lock()
                .is_none_or(|d| d.as_ref().is_none_or(Database::ready))
        };
        self.slots.lock().values().all(ok)
    }
    pub fn path(&self, id: TenantId) -> PathBuf {
        self.cfg.data_dir.join(format!("shards/0000/tenants/{id}"))
    }
    fn slot(&self, id: TenantId) -> Arc<Slot> {
        self.slots.lock().entry(id).or_default().clone()
    }
    pub fn has_room(&self) -> bool {
        self.live_cfg
            .read()
            .platform
            .has_room(&self.state.read().records)
    }
    pub fn live_config(&self) -> Config {
        self.live_cfg.read().clone()
    }
    pub fn update_runtime_config(&self, next: &Config) -> Result<usize> {
        let base_controls = crate::config::RuntimeControls::from_config(next);
        base_controls.validate()?;
        let records = self.state.read().records.clone();
        let open_dbs: Vec<(TenantId, Database)> = self
            .slots
            .lock()
            .iter()
            .filter_map(|(&id, slot)| slot.db.lock().clone().map(|db| (id, db)))
            .collect();
        let mut updates = Vec::with_capacity(open_dbs.len());
        for (id, db) in open_dbs {
            let mut ctrl = base_controls.clone();
            if let Some(rec) = records.get(&id) {
                let q = &rec.tenant.quotas;
                if let Some(v) = q.query_memory_mib {
                    ctrl.query_memory_mib = ctrl.query_memory_mib.min(v as usize).max(1);
                }
                if let Some(v) = q.query_max_series {
                    ctrl.query_max_series = ctrl.query_max_series.min(v as usize).max(1);
                }
                if let Some(v) = q.concurrent_queries {
                    ctrl.query_concurrency = ctrl.query_concurrency.min(v as usize).max(1);
                }
                if let Some(v) = q.query_timeout_ms {
                    ctrl.query_timeout_ms = ctrl.query_timeout_ms.min(v).max(1);
                }
            }
            ctrl.validate()?;
            updates.push((db, ctrl));
        }
        let count = updates.len();
        for (db, ctrl) in updates {
            db.update_runtime_config(ctrl)?;
        }
        *self.live_cfg.write() = next.clone();
        Ok(count)
    }
    pub fn record(&self, id: TenantId) -> Option<Record> {
        self.state.read().records.get(&id).cloned()
    }
    fn check_grant(&self, g: Grant, a: Action, now: i64) -> Result<Record> {
        let st = self.state.read();
        let r = st.records.get(&g.tenant).context("unknown tenant")?;
        ensure!(g.fresh(now) && g.permits(r, a), "tenant generation changed");
        Ok(r.clone())
    }
    fn open_db(&self, rec: &Record, slot: &Slot) -> Result<Database> {
        let mut db = slot.db.lock();
        if let Some(d) = db.as_ref() {
            return Ok(d.clone());
        }
        let base = self.live_cfg.read().clone();
        let mut cfg = rec.engine(&base, 0, 1);
        self.objects.attach(&mut cfg, rec)?;
        cfg.data_dir = self.path(rec.id());
        for dir in ["shards", "shards/0000", "shards/0000/tenants"] {
            let p = self.cfg.data_dir.join(dir);
            if !p.try_exists()? {
                fs::create_dir_all(&p)?;
                sync_parent(&p)?;
            }
        }
        let opened = self.pool.open(cfg, rec.tenant.state.maintenance())?;
        sync_parent(&self.path(rec.id()))?;
        opened.start_archive();
        *db = Some(opened.clone());
        Ok(opened)
    }
    async fn open_slot(self: &Arc<Self>, rec: &Arc<Record>, slot: &Arc<Slot>) -> Result<Database> {
        if let Some(d) = slot.db.lock().clone() {
            return Ok(d);
        }
        let (n, r, s) = (self.clone(), rec.clone(), slot.clone());
        blocking(move || n.open_db(&r, &s)).await
    }
    pub async fn bind(self: &Arc<Self>, p: Principal) -> Result<Bound, Denied> {
        let id = p.id;
        let rec = self.record(id).ok_or(Denied::Forbidden)?;
        let context = p.bind(&self.cfg.cluster_id, rec)?;
        let slot = self.slot(id);
        let revocation = (context.grant.action == Action::Read).then(|| slot.readers.subscribe());
        let _guard = Arc::new(slot.gate.clone().read_owned().await);
        let _writer = if context.grant.action == Action::Write {
            Some(slot.writers.clone().read_owned().await)
        } else {
            None
        };
        if !self.current(&context) {
            return Err(Denied::Forbidden);
        }
        let db = self.open_slot(&context.record, &slot).await.map_err(|e| {
            tracing::error!(%id, error = %e, "opening tenant");
            Denied::Unavailable
        })?;
        let db = if context.grant.action == Action::Read {
            let budget = Arc::new(crate::storage::object::Budget::local(_guard.clone()));
            if context.record.tenant.quotas.meter_reads() {
                let (g, node) = (context.grant, self.clone());
                let _ = budget.meter.set(Box::new(move |used| {
                    use crate::storage::object::ColdFailure;
                    let (id, lease) = (g.request, g.request);
                    match node.charge_blocking(g, Charge::Read { id, lease, used }) {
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
            _guard,
            _writer,
        })
    }
    pub fn current(&self, c: &TenantContext) -> bool {
        let (g, st) = (c.grant, self.state.read());
        c.cluster.as_ref() == self.cfg.cluster_id
            && g.fresh(now_ms())
            && st
                .records
                .get(&g.tenant)
                .is_some_and(|r| g.permits(r, g.action))
    }
    fn ledger(&self, id: TenantId) -> Arc<Mutex<Ledger>> {
        if let Some(l) = self.ledgers.read().get(&id) {
            return l.clone();
        }
        self.ledgers.write().entry(id).or_default().clone()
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
        g: Grant,
        groups: Vec<super::quota::Candidate>,
    ) -> Result<Vec<bool>, Denied> {
        let now = now_ms();
        let r = self.check_grant(g, Action::Write, now).ok();
        let ha = r.and_then(|r| r.tenant.ha).ok_or(Denied::Unavailable)?;
        let (out, rx) = {
            let l = self.ledger(g.tenant);
            let mut guard = l.lock();
            let out = guard.elect(&ha, now, &groups);
            let ev = LedgerEvent::Elect {
                tenant: g.tenant,
                now,
                groups,
            };
            (
                out,
                self.ledger_writer
                    .enqueue(ev, true)
                    .map_err(|_| Denied::Unavailable)?,
            )
        };
        wait_async(rx).await?;
        out.ok_or(Denied::Quota)
    }
    fn charge_local(
        &self,
        g: Grant,
        op: Charge,
    ) -> Result<(bool, Option<oneshot::Receiver<Result<()>>>)> {
        let now = now_ms();
        let q = self.check_grant(g, g.action, now)?.tenant.quotas;
        let l = self.ledger(g.tenant);
        let (ok, rx) = {
            let mut guard = l.lock();
            let ok = guard.charge(&q, now, op);
            let persist = matches!(op, Charge::Write { .. } | Charge::Read { .. })
                || (q.meter_reads() && matches!(op, Charge::Query { .. } | Charge::Release { .. }));
            let rx = persist
                .then(|| {
                    let ev = LedgerEvent::Charge {
                        tenant: g.tenant,
                        now,
                        op,
                    };
                    self.ledger_writer.enqueue(ev, false)
                })
                .transpose()?;
            (ok, rx)
        };
        Ok((ok, rx))
    }
    pub async fn charge(self: &Arc<Self>, c: &TenantContext, op: Charge) -> Result<(), Denied> {
        if !self.current(c) {
            return Err(Denied::Forbidden);
        }
        let (ok, rx) = self
            .charge_local(c.grant, op)
            .map_err(|_| Denied::Unavailable)?;
        if let Some(rx) = rx {
            wait_async(rx).await?;
        }
        ok.then_some(()).ok_or(Denied::Quota)
    }
    fn charge_blocking(&self, g: Grant, op: Charge) -> Result<bool> {
        let (ok, rx) = self.charge_local(g, op)?;
        if let Some(rx) = rx {
            wait_sync(rx)?;
        }
        Ok(ok)
    }
    pub async fn revise(self: &Arc<Self>, rev: Revision) -> Result<()> {
        let (id, prior) = (rev.next.id(), self.record(rev.next.id()));
        rev.check(prior.as_ref())?;
        if rev.changes_archive(prior.as_ref()) {
            self.objects.check_binding(&rev.next).await?;
        }
        let slot = self.slot(id);
        let w = slot.gate.clone().write_owned();
        tokio::pin!(w);
        let guard = match futures_util::poll!(w.as_mut()) {
            std::task::Poll::Ready(g) => g,
            std::task::Poll::Pending => {
                slot.readers.send_replace(());
                w.await
            }
        };
        let n = self.clone();
        blocking(move || {
            let _guard = guard;
            rev.check(n.record(id).as_ref())?;
            drop(slot.db.lock().take());
            n.objects.clear(id)?;
            let purging = rev.next.purging();
            let restart = rev.next.tenant.state.maintenance() && n.path(id).try_exists()?;
            let audit = rev.audit.clone();
            let reset_ha = n.transaction(|d| {
                rev.check(d.records.get(&id))?;
                let ok = d.records.contains_key(&id) || n.cfg.platform.has_room(&d.records);
                ensure!(ok, "tenant capacity reached");
                let prev_ha = d.records.get(&id).and_then(|r| r.tenant.ha.as_ref());
                let ch = prev_ha != rev.next.tenant.ha.as_ref();
                d.records.insert(id, rev.next);
                Ok(ch)
            })?;
            n.audits.lock().push(audit)?;
            if let Some(ledger) = n.ledgers.read().get(&id).cloned() {
                let rx = {
                    let mut l = ledger.lock();
                    l.advance_epoch();
                    let rx = n
                        .ledger_writer
                        .enqueue(LedgerEvent::AdvanceEpoch(id), !reset_ha)?;
                    if reset_ha {
                        l.reset_collectors();
                        n.ledger_writer
                            .enqueue(LedgerEvent::ResetCollectors(id), true)?
                    } else {
                        rx
                    }
                };
                wait_sync(rx)?;
            }
            if purging {
                n.start_reaper(id);
            } else if restart {
                n.open_db(&n.record(id).context("missing tenant record")?, &slot)?;
            }
            Ok(())
        })
        .await
    }
    fn start_reaper(self: &Arc<Self>, id: TenantId) {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(n) = weak.upgrade() {
                let slot = n.slot(id);
                let reason = match n.reap(id, &slot).await {
                    Ok(b) => b,
                    Err(e) => {
                        if slot.blocker.lock().is_none() {
                            tracing::warn!(tenant = %id, error = %e, "reclamation pending");
                        }
                        Some("storage_unavailable")
                    }
                };
                *slot.blocker.lock() = reason.map(String::from);
                if reason.is_none() {
                    break;
                }
                drop(n);
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        });
    }
    async fn reap(
        self: &Arc<Self>,
        id: TenantId,
        slot: &Arc<Slot>,
    ) -> Result<Option<&'static str>> {
        let guard = slot.gate.clone().write_owned().await;
        let r = self.record(id).context("unknown purge tenant")?;
        if r.purging() {
            let (n, rc, sc) = (self.clone(), r.clone(), slot.clone());
            let db = blocking(move || {
                n.path(id)
                    .try_exists()?
                    .then(|| n.open_db(&rc, &sc))
                    .transpose()
            })
            .await?;
            if let Some(db) = db
                && let Some(reason) = db.snapshot().reaper().check(&r, true).await?
            {
                return Ok(Some(reason));
            }
        }
        let (n, slot) = (self.clone(), slot.clone());
        blocking(move || {
            let _guard = guard;
            let path = n.path(id);
            if r.purging() {
                let cleared = Audit::cleared(&n.audits.lock().entries, id)?;
                n.transaction(|d| {
                    d.records
                        .get_mut(&id)
                        .context("unknown purge")?
                        .finish_purge(r.auth_epoch)
                })?;
                n.audits.lock().push(cleared)?;
                let rx = {
                    let mut ls = n.ledgers.write();
                    ls.remove(&id);
                    n.ledger_writer.enqueue(LedgerEvent::Remove(id), true)?
                };
                wait_sync(rx)?;
                #[cfg(feature = "fault-injection")]
                crate::storage::crash_at("purge_after_tombstone");
            } else {
                ensure!(r.tenant.state == State::Purged, "purge not confirmed");
            }
            drop(slot.db.lock().take());
            n.objects.clear(id)?;
            if path.try_exists()? {
                fs::remove_dir_all(&path)?;
                sync_parent(&path)?;
            }
            Ok(None)
        })
        .await
    }
    pub fn deletion(&self, r: &Record) -> super::directory::Deletion {
        let mut d = super::directory::Deletion::begin(r, now_ms());
        if r.purging() {
            let s = self.slot(r.id());
            let b = s
                .blocker
                .lock()
                .clone()
                .unwrap_or_else(|| "reclaiming".into());
            d.blockers.insert(b);
        } else if r.tenant.state == State::Purged && self.path(r.id()).exists() {
            d.blockers.insert("local_data".into());
        }
        d
    }
    pub async fn audit(self: &Arc<Self>, audit: Audit) -> Result<()> {
        let n = self.clone();
        blocking(move || n.audits.lock().push(audit)).await
    }
    pub async fn backup(self: &Arc<Self>, ctx: TenantContext, root: PathBuf) -> Result<String> {
        let slot = self.slot(ctx.grant.tenant);
        let guard = slot.gate.clone().read_owned().await;
        let writers = slot.writers.clone().write_owned().await;
        ensure!(self.current(&ctx), "stale tenant backup");
        let db = self.open_slot(&ctx.record, &slot).await?;
        let maint = db.pause_for_export()?;
        db.checkpoint().await?;
        let n = self.clone();
        blocking(move || {
            let _guard = (guard, writers, maint);
            let (stage, at) = (transfer::Stage::begin(&root, ctx.grant.tenant)?, now_ms());
            let file = File::create_new(Bundle::part(stage.path(), 0))?;
            let ok = || n.current(&ctx);
            db.export_snapshot(at, ok)?.export_tenant(file, None, ok)?;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("tenant_backup_before_publish");
            let (cl, rec) = (n.cfg.cluster_id.clone(), (*ctx.record).clone());
            Bundle::finish(stage, cl, rec, at, 1, false)
        })
        .await
    }
    pub async fn restore(
        self: &Arc<Self>,
        bundle: Bundle,
        rec: Record,
        src: Principal,
        until: i64,
    ) -> Result<()> {
        let id = rec.id();
        ensure!(src.id != id, "cannot restore tenant onto itself");
        let (ss, slot) = (self.slot(src.id), self.slot(id));
        let locks = if src.id < id {
            let a = ss.gate.clone().read_owned().await;
            #[cfg(test)]
            {
                let b = RESTORE_GATE_BARRIER.lock().clone();
                if let Some(b) = b {
                    let _ =
                        tokio::time::timeout(std::time::Duration::from_millis(50), b.wait()).await;
                }
            }
            (a, slot.gate.clone().write_owned().await)
        } else {
            let t = slot.gate.clone().write_owned().await;
            #[cfg(test)]
            {
                let b = RESTORE_GATE_BARRIER.lock().clone();
                if let Some(b) = b {
                    let _ =
                        tokio::time::timeout(std::time::Duration::from_millis(50), b.wait()).await;
                }
            }
            (ss.gate.clone().read_owned().await, t)
        };
        let n = self.clone();
        blocking(move || {
            let _locks = locks;
            let valid = || {
                now_ms() < until
                    && n.record(src.id).is_some_and(|r| r.auth_epoch == src.epoch)
                    && n.record(id).as_ref() == Some(&rec)
            };
            let ok = valid() && rec.restoring == Some(bundle.digest);
            ensure!(ok, "stale tenant restore");
            let plan = bundle.plan(&rec, &n.cfg, 1, false, &n.objects, valid)?;
            let path = n.path(id);
            let parent = path.parent().context("missing tenant parent directory")?;
            fs::create_dir_all(parent)?;
            let stage = transfer::Stage::begin(parent, id)?;
            let mut cfg = rec.engine(&n.cfg, 0, 1);
            n.objects.attach(&mut cfg, &rec)?;
            cfg.data_dir = stage.path().to_owned();
            let (p0, sp) = (plan.path(0), stage.path());
            let inst = transfer::install(&p0, &plan.parts[0], &cfg, sp, false, false)?;
            let chk = n.pool.open(cfg, false)?;
            let s = chk.snapshot();
            let ok = s.series_count() == inst.orders.len()
                && s.metadata().as_ref() == &plan.metadata
                && valid();
            ensure!(ok, "restored mismatch");
            drop(chk);
            drop(slot.db.lock().take());
            if path.try_exists()? {
                fs::remove_dir_all(&path)?;
            }
            fs::rename(sp, &path)?;
            crate::storage::journal::sync_dir(parent)?;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("tenant_restore_after_install");
            Ok(())
        })
        .await
    }
    pub fn usage(&self, id: TenantId) -> super::quota::Report {
        let ls = self.ledgers.read();
        ls.get(&id)
            .map_or_else(Default::default, |l| l.lock().report(now_ms()))
    }
    pub fn history(&self, id: TenantId) -> Vec<Audit> {
        let a = self.audits.lock();
        a.entries
            .iter()
            .filter(|e| e.tenant == id)
            .rev()
            .take(100)
            .cloned()
            .collect()
    }
}

#[cfg(test)]
static RESTORE_GATE_BARRIER: Mutex<Option<Arc<tokio::sync::Barrier>>> = Mutex::new(None);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tenant::{Platform, Quotas, Tenant};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Duration;

    fn test_local_cfg(dir: &Path, ids: &[u64]) -> Config {
        let tenants = ids
            .iter()
            .map(|&n| Tenant {
                ha: None,
                id: n.to_string().parse().unwrap(),
                name: format!("t{n}"),
                state: State::Active,
                placement_id: String::new(),
                storage_binding: None,
                storage_binding_version: None,
                retention_hold: false,
                quotas: Quotas {
                    samples_per_second: Some(100_000),
                    cold_read_bytes: Some(1 << 20),
                    ..Default::default()
                },
                policy: Default::default(),
            })
            .collect();
        let mut cfg = Config {
            cluster_id: "local-prop".into(),
            data_dir: dir.into(),
            expected_series: 16,
            platform: Platform {
                tenants,
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.platform.auth.issuer = "iss".into();
        cfg.platform.auth.audience = "aud".into();
        cfg.platform.auth.key_ref = dir.join("jwt.key");
        cfg.platform.node_resources.deletion_grace = Duration::ZERO;
        fs::write(&cfg.platform.auth.key_ref, [7u8; 32]).unwrap();
        cfg
    }
    fn make_principal(id: TenantId, epoch: u64, action: Action, req: u8) -> Principal {
        Principal {
            id,
            subject: "ops".into(),
            delegated: false,
            epoch,
            action,
            until: now_ms() + 60_000,
            request: [req; 16],
            label_filters: Vec::new(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_bug06_restore_rejects_self_and_avoids_abba_deadlock() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let backups = tempfile::tempdir()?;
        let (t1, t2): (TenantId, TenantId) = ("1".parse().unwrap(), "2".parse().unwrap());
        let node = Local::open(test_local_cfg(dir.path(), &[1, 2]))?;
        let r1 = node.record(t1).unwrap();
        let r2 = node.record(t2).unwrap();
        let c1 = make_principal(t1, r1.auth_epoch, Action::Export, 1)
            .bind("local-prop", r1.clone())
            .unwrap();
        let c2 = make_principal(t2, r2.auth_epoch, Action::Export, 2)
            .bind("local-prop", r2.clone())
            .unwrap();
        let k1 = node.backup(c1, backups.path().to_path_buf()).await?;
        let k2 = node.backup(c2, backups.path().to_path_buf()).await?;
        let b1 = Bundle::open(backups.path(), &k1, t1)?;
        // 1. Self-restore must fail immediately with error, never self-deadlock on slot.gate!
        let self_res = tokio::time::timeout(
            Duration::from_secs(2),
            node.restore(
                b1,
                r1.clone(),
                make_principal(t1, r1.auth_epoch, Action::Restore, 3),
                now_ms() + 60_000,
            ),
        )
        .await
        .expect("BUG-06 self-restore deadlocked!");
        assert!(self_res.is_err());
        // 2. Deterministic AB-BA barrier: pause between 1st and 2nd gate acquisition so buggy
        //    src-first locking (`t1.read` + `t2.read` simultaneously) deterministically deadlocks,
        //    while ascending `TenantId` ordering (`t1` then `t2`) serializes cleanly!
        struct ClearBarrier;
        impl Drop for ClearBarrier {
            fn drop(&mut self) {
                *RESTORE_GATE_BARRIER.lock() = None;
            }
        }
        let _clear = ClearBarrier;
        for round in 0..4u8 {
            *RESTORE_GATE_BARRIER.lock() = Some(Arc::new(tokio::sync::Barrier::new(2)));
            let b_ab = Bundle::open(backups.path(), &k1, t1)?;
            let b_ba = Bundle::open(backups.path(), &k2, t2)?;
            let (n1, n2, rec1, rec2, e1, e2) = (
                node.clone(),
                node.clone(),
                r1.clone(),
                r2.clone(),
                r1.auth_epoch,
                r2.auth_epoch,
            );
            let until = now_ms() + 60_000;
            let t_ab = tokio::spawn(async move {
                let _ = n1
                    .restore(
                        b_ab,
                        rec2,
                        make_principal(t1, e1, Action::Restore, 10 + round),
                        until,
                    )
                    .await;
            });
            let t_ba = tokio::spawn(async move {
                let _ = n2
                    .restore(
                        b_ba,
                        rec1,
                        make_principal(t2, e2, Action::Restore, 20 + round),
                        until,
                    )
                    .await;
            });
            tokio::time::timeout(Duration::from_secs(3), async {
                t_ab.await.unwrap();
                t_ba.await.unwrap();
            })
            .await
            .expect("BUG-06 concurrent AB-BA restore deadlocked!");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_concurrent_charge_elect_and_compaction_preserve_lsn_order() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let t1: TenantId = "10".parse().unwrap();
        let mut cfg = test_local_cfg(dir.path(), &[10]);
        cfg.platform.tenants[0].ha = Some(crate::tenant::Ha {
            cluster_label: "cluster".into(),
            replica_label: "replica".into(),
            failover_timeout: Duration::from_secs(30),
            max_clusters: 64,
        });
        cfg.platform.tenants[0].quotas.cold_read_bytes = Some(100 << 20);
        cfg.platform.tenants[0].quotas.concurrent_queries = Some(128);
        let expected_samples: u64;
        let expected_bytes: u64;
        let expected_clusters: u64;
        {
            let node = Local::open(cfg.clone())?;
            let r1 = node.record(t1).unwrap();
            let mut tasks = Vec::new();
            for worker in 0..8u8 {
                let n = node.clone();
                let wctx = make_principal(t1, r1.auth_epoch, Action::Write, worker + 1)
                    .bind("local-prop", r1.clone())
                    .unwrap();
                let qctx = make_principal(t1, r1.auth_epoch, Action::Read, worker + 100)
                    .bind("local-prop", r1.clone())
                    .unwrap();
                tasks.push(tokio::spawn(async move {
                    for step in 0..24u8 {
                        let req = [worker, step, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
                        let qid = [worker, step, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
                        n.charge(
                            &wctx,
                            Charge::Write {
                                id: req,
                                expires: now_ms() + 60_000,
                                samples: 7,
                                decoded: 70,
                                queued: 70,
                            },
                        )
                        .await
                        .unwrap();
                        n.charge(
                            &qctx,
                            Charge::Query {
                                id: qid,
                                expires: now_ms() + 60_000,
                            },
                        )
                        .await
                        .unwrap();
                        n.charge(
                            &qctx,
                            Charge::Read {
                                id: qid,
                                lease: qid,
                                used: crate::tenant::quota::Usage {
                                    requests: 1,
                                    bytes: 128,
                                    decoded: 0,
                                    samples: 0,
                                },
                            },
                        )
                        .await
                        .unwrap();
                        n.charge(&qctx, Charge::Release { id: qid }).await.unwrap();
                        let cand = crate::tenant::quota::Candidate {
                            group: [step % 4; 32],
                            replica: [worker; 32],
                            samples: 1,
                        };
                        let _ = n.elect(wctx.grant, vec![cand]).await.unwrap();
                    }
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
            let rep = serde_json::to_value(node.usage(t1))?;
            expected_samples = rep["chargedSamplesTotal"].as_u64().unwrap();
            expected_bytes = rep["chargedColdBytesTotal"].as_u64().unwrap();
            expected_clusters = rep["haActiveClusters"].as_u64().unwrap();
            assert_eq!(expected_samples, 8 * 24 * 7);
            assert_eq!(expected_bytes, 8 * 24 * 128);
            assert_eq!(expected_clusters, 4);
        }
        let reopened = Local::open(cfg)?;
        let rep = serde_json::to_value(reopened.usage(t1))?;
        assert_eq!(
            rep["chargedSamplesTotal"].as_u64().unwrap(),
            expected_samples
        );
        assert_eq!(
            rep["chargedColdBytesTotal"].as_u64().unwrap(),
            expected_bytes
        );
        assert_eq!(rep["haActiveClusters"].as_u64().unwrap(), expected_clusters);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bug27_charge_and_reap_do_not_stall_tokio_worker() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let backups = tempfile::tempdir()?;
        let (t1, t2): (TenantId, TenantId) = ("10".parse().unwrap(), "20".parse().unwrap());
        let cfg = test_local_cfg(dir.path(), &[10, 20]);
        {
            let node = Local::open(cfg.clone())?;
            let ticks = Arc::new(AtomicUsize::new(0));
            let tc = ticks.clone();
            let ticker = tokio::spawn(async move {
                for _ in 0..40 {
                    tc.fetch_add(1, Relaxed);
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            });
            // Burst of durable async charges on current_thread runtime.
            let r1 = node.record(t1).unwrap();
            let ctx = make_principal(t1, r1.auth_epoch, Action::Write, 1)
                .bind("local-prop", r1)
                .unwrap();
            for i in 0..32u8 {
                let op = Charge::Write {
                    id: [i + 1; 16],
                    expires: now_ms() + 60_000,
                    samples: 5,
                    decoded: 50,
                    queued: 50,
                };
                node.charge(&ctx, op).await.unwrap();
            }
            // Also verify BUG-38 end-to-end: Frozen tenant still permits Action::Export backup!
            let r2 = node.record(t2).unwrap();
            let frozen = r2.transition(State::Frozen, now_ms(), 0)?;
            let audit = |op: &str, t: TenantId| Audit {
                at: now_ms(),
                request: [5; 16],
                actor: "admin".into(),
                grantee: None,
                tenant: t,
                source: None,
                operation: op.into(),
                reason: "test".into(),
                result: "ok".into(),
            };
            node.revise(Revision {
                next: frozen.clone(),
                audit: audit("freeze", t2),
            })
            .await?;
            let exp_ctx = make_principal(t2, frozen.auth_epoch, Action::Export, 4)
                .bind("local-prop", frozen.clone())
                .unwrap();
            let _ = node.backup(exp_ctx, backups.path().to_path_buf()).await?;
            // Transition t2 -> PendingDeletion -> Purged and verify offloaded reap cleans directory!
            let pend = frozen.transition(State::PendingDeletion, now_ms(), 0)?;
            node.revise(Revision {
                next: pend.clone(),
                audit: audit("delete", t2),
            })
            .await?;
            let purge = pend.transition(State::Purged, now_ms() + 10, 0)?;
            node.revise(Revision {
                next: purge,
                audit: audit("purge", t2),
            })
            .await?;
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while node.record(t2).unwrap().tenant.state != State::Purged || node.path(t2).exists() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "reap did not complete"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = ticker.await;
            assert!(ticks.load(Relaxed) > 0, "current_thread runtime stalled");
        }
        // Reopen Local and verify all 32*5 = 160 charged samples persisted cleanly!
        let reopened = Local::open(cfg)?;
        let rep = serde_json::to_value(reopened.usage(t1))?;
        assert_eq!(rep["chargedSamplesTotal"], 160);
        assert_eq!(reopened.record(t2).unwrap().tenant.state, State::Purged);
        Ok(())
    }
}

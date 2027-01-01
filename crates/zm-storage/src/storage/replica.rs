//! Synchronous state-machine interface for replicated volume workers.
use super::*;
use std::path::Path;

pub trait WindowStore: Send + Sync + std::any::Any {
    fn clear_tenant(&self, id: crate::tenant::TenantId);
    fn used_bytes(&self) -> usize;
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync);
}

#[derive(Default)]
pub struct NoopWindows;
impl WindowStore for NoopWindows {
    fn clear_tenant(&self, _: crate::tenant::TenantId) {}
    fn used_bytes(&self) -> usize {
        0
    }
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }
}

#[derive(Clone)]
pub struct Shared(
    Arc<segment::cache::Blocks>,
    pub Arc<object::Pool>,
    pub Arc<dyn WindowStore>,
);
impl Shared {
    pub fn new(
        cache_mib: usize,
        objects: Arc<object::Pool>,
        windows: Arc<dyn WindowStore>,
    ) -> Self {
        let win_mib = (cache_mib / 2).min(128);
        Self(
            Arc::new(segment::cache::Blocks::new(cache_mib - win_mib)),
            objects,
            windows,
        )
    }
    pub fn bytes(&self) -> usize {
        self.0.bytes() + self.2.used_bytes()
    }
    pub fn clear(&self, id: crate::tenant::TenantId) -> Result<()> {
        self.2.clear_tenant(id);
        self.1.clear(id)
    }
}

pub struct Replica {
    pub(super) core: Arc<Core>,
    writer: Writer,
    latest: Arc<Mutex<LatestSummary>>,
    next: u64,
    previewed_through: i64,
}
impl Drop for Replica {
    fn drop(&mut self) {
        self.core.stopping.store(true, Release);
        rollup::stop_preparing(&self.core);
    }
}
impl Replica {
    pub fn open(mut cfg: Config, shared: &Shared, dir: &Path, indexed: bool) -> Result<Self> {
        cfg.data_dir = dir.to_path_buf();
        let Loaded {
            core,
            wal,
            defs,
            active,
            last,
            latest_summary,
        } = Database::load(cfg, Some((shared.0.clone(), true)))?;
        ensure!(
            wal.frames == 0,
            "replica checkpoint must not contain a standalone WAL"
        );
        let mut writer = Writer::new(
            core.clone(),
            wal,
            defs,
            active,
            last,
            super::writer::NotifySender::new(bounded(1).0),
            None,
            None,
        );
        writer.indexed = indexed;
        Ok(Self {
            writer,
            core,
            latest: Arc::new(Mutex::new(latest_summary)),
            next: active,
            previewed_through: i64::MIN,
        })
    }
    #[doc(hidden)]
    pub fn preparing_finished(&self) -> Option<bool> {
        self.core.tiers.preparing_finished()
    }
    pub fn snapshot(&self, now: i64) -> Snapshot {
        Snapshot {
            now,
            ..self.core.snapshot()
        }
    }
    pub fn catalog(&self) -> parking_lot::RwLockReadGuard<'_, crate::catalog::Catalog> {
        self.core.catalog.read()
    }
    pub fn catalog_instance(&self) -> u64 {
        self.core.window_id
    }
    pub fn head_bytes(&self) -> usize {
        self.core.view.read().head.read().bytes()
    }
    pub fn points(&self) -> u64 {
        self.writer.submitted
    }
    pub fn series(&self) -> usize {
        self.core.view.read().series
    }
    pub fn commit(
        &mut self,
        mut input: impl std::borrow::BorrowMut<Batch>,
        received: i64,
    ) -> Result<(Outcome, Vec<usize>)> {
        let batch = input.borrow_mut();
        ensure!(
            batch.journal_bound() <= journal::MAX_FRAME,
            "replicated batch too large"
        );
        batch.resolve(&self.core.catalog.read());
        let mut writes = [Write {
            batch: &*batch,
            cost: 0,
            received,
            reply: (),
            outcome: Outcome::default(),
        }];
        let mut created = vec![];
        self.writer.commit::<true>(&mut writes, &mut created)?;
        Ok((writes.into_iter().next().unwrap().outcome, created))
    }
    pub fn freeze(&mut self) -> Frozen {
        let total = self.points();
        let mut state = self.core.view.write();
        let seal = (state.limit != 0).then(|| {
            let series = state.series;
            let head = std::mem::replace(
                &mut state.head,
                Arc::new(RwLock::new(Head::for_series(series))),
            );
            (state.limit, state.head_min) = (0, i64::MAX);
            let number = self.next;
            self.next += 1;
            state.frozen.push((number, head.clone()));
            Seal {
                number,
                head,
                series,
                total,
                explicit: false,
            }
        });
        Frozen {
            core: self.core.clone(),
            seal,
            latest: self.latest.clone(),
        }
    }
    pub fn image_cut(&mut self) -> ImageCut {
        let mut manifest = self.core.manifest.lock().clone();
        let _windows = {
            let view = self.core.view.read();
            rollup::Manager::trim(&mut manifest, view.head_min);
            view.rollups.clone()
        };
        ImageCut {
            frozen: self.freeze(),
            manifest,
            _windows,
        }
    }
    pub fn maintenance_conflicts(&self, now: i64) -> bool {
        let s = self.snapshot(now);
        rollup::needs_seal(&s) || rollup::raw_expiry_due(&s, i64::MAX)
    }
    pub fn prepare_backup(&mut self, now: i64) -> Result<bool> {
        self.freeze().seal(0)?;
        rollup::prepare_backup(&self.core, now)
    }
    pub fn needs_preview_cut(&mut self, now: i64) -> bool {
        let Some(end) = rollup::preview_seal_end(&self.snapshot(now)) else {
            return false;
        };
        if end <= self.previewed_through {
            return false;
        }
        self.previewed_through = end;
        true
    }
    pub fn prepare_window(&self, now: i64, slots: &Arc<tokio::sync::Semaphore>, rate: usize) {
        rollup::prepare(&self.core, now, slots, rate);
    }
    pub fn archive_due(&self, now: i64) -> bool {
        let cfg = &self.core.config;
        cfg.raw_storage.remote()
            && !cfg.retention_hold
            && self.core.view.read().head_min
                <= now.saturating_sub(cfg.raw_storage.evict_after.as_millis() as i64)
    }
    pub fn retire_readers(&self) {
        if let Some(b) = &self.core.config.archive {
            for w in self
                .core
                .view
                .read()
                .rollups
                .values()
                .flat_map(|t| t.values())
            {
                if let Some(r) = &w.remote {
                    b.track(r);
                }
            }
            self.core
                .manifest
                .lock()
                .book
                .raw
                .values()
                .for_each(|r| b.track(&r.object));
        }
    }
    pub fn expiry_limit(&self, verified_at: i64, margin: i64) -> i64 {
        let cfg = &self.core.config;
        if cfg.raw_retention.is_zero() {
            return i64::MAX;
        }
        let step = cfg
            .tiers
            .iter()
            .map(|t| t.interval.as_millis() as i64)
            .max()
            .unwrap_or(0);
        let overlap = (cfg.backfill_window.as_millis() as i64)
            .saturating_add(margin)
            .saturating_add(step);
        verified_at.saturating_sub(overlap.max(cfg.raw_retention.as_millis() as i64))
    }
    pub fn waiting_for_repair(&self, now: i64, limit: i64) -> bool {
        let s = self.snapshot(now);
        limit != i64::MAX
            && rollup::raw_expiry_due(&s, i64::MAX)
            && !rollup::raw_expiry_due(&s, limit)
    }
    pub fn maintenance_due(&self, now: i64, expiry_limit: i64) -> bool {
        rollup::maintenance_due(&self.snapshot(now), expiry_limit)
    }
    pub fn maintenance(&mut self, now: i64, expiry_limit: i64) -> Result<bool> {
        if rollup::needs_seal(&self.snapshot(now)) {
            self.freeze().seal(0)?;
        }
        for _ in 0..8 {
            match rollup::tick(&self.core, Some(now), expiry_limit) {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(e) if e.is::<rollup::InvalidWindow>() => {
                    tracing::warn!(error = %e, "incompatible rollup, retaining raw samples");
                    return Ok(true);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }
}

pub struct Frozen {
    core: Arc<Core>,
    seal: Option<Seal>,
    latest: Arc<Mutex<LatestSummary>>,
}
impl Frozen {
    pub fn seal(&mut self, rate: usize) -> Result<()> {
        if let Some(seal) = self.seal.take() {
            maintenance::checkpoint_paced(&self.core, seal, &mut self.latest.lock(), rate)?;
            while let Some(parts) = {
                let s = self.core.view.read();
                maintenance::next_group(&s.segments)
            } {
                maintenance::compact(&self.core, &parts, rate)?;
            }
        }
        Ok(())
    }
}

pub struct ImageCut {
    frozen: Frozen,
    manifest: Manifest,
    _windows: Arc<rollup::Directory>,
}
impl ImageCut {
    pub fn files(&mut self, rate: usize) -> Result<(Vec<u8>, Vec<String>)> {
        self.frozen.seal(rate)?;
        let m = &mut self.manifest;
        {
            let live = self.frozen.core.manifest.lock();
            (m.through, m.count, m.series) = (live.through, live.count, live.series);
            m.parts.clone_from(&live.parts);
            m.book.raw.clone_from(&live.book.raw);
        }
        let mut files = vec!["series.log".into()];
        if m.through > 0 {
            files.push(checkpoint::last_name(m.through));
        }
        files.extend(
            m.parts
                .iter()
                .filter(|p| !m.book.raw.contains_key(&p.file))
                .chain(&m.boundary)
                .chain(m.tiers.values().flat_map(|v| v.windows.values().flatten()))
                .map(|p| p.file.clone()),
        );
        Ok((m.encoded()?, files))
    }
}

pub fn validate_scope(dir: &Path, config: &Config) -> Result<()> {
    let target = config.identity.as_ref().context("missing target scope")?;
    ensure!(
        Manifest::open(dir)?.identity.as_ref() == Some(target),
        "snapshot cluster, tenant, slot or dictionary mismatch"
    );
    Ok(())
}

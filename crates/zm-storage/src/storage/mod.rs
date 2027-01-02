mod checkpoint;
pub use checkpoint::Pacer;
mod codec;
pub use codec::transfer::Columns;
mod dictionary;
pub mod exemplars;
pub mod floats;
pub mod head;
pub mod journal;
mod maintenance;
pub mod object;
pub mod pool;
pub mod replica;
mod segment;
mod selection;
pub mod space;
mod stats;
mod view;
mod wal;
pub use selection::{Selected, SelectionLimit};
pub use wal::packed;
#[cfg(feature = "bench")]
pub mod fixture;
mod rollup;
#[cfg(test)]
mod tests;
#[cfg(all(feature = "bench", target_arch = "aarch64"))]
pub mod trials;
mod writer;

pub use exemplars::{
    ExemplarInput, ExemplarItem, ExemplarSeries, ExemplarStore, ExemplarWriteOutcome,
};
pub use rollup::{Contribution, TierStatus};
pub use stats::{CardinalityRejectionEvent, CardinalityStatus, Overview, Stats, SyncBuckets};
pub use view::Snapshot;
pub use writer::Outcome;

use crate::{catalog::Catalog, config::Config, model::Batch};
use anyhow::{Context, Result, ensure};
use checkpoint::{Manifest, wal_name};
use crossbeam_channel::{Sender, bounded};
#[cfg(test)]
use head::Last;
use head::{Head, LatestSummary, PagedLast};
use journal::{Journal, WAL};
use maintenance::Seal;
use parking_lot::{Mutex, RwLock};
use std::{
    fs::{self, File},
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicI64, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use writer::{Command, Write, Writer};

#[cfg(feature = "fault-injection")]
pub fn crash_at(stage: &str) {
    if std::env::var("ZM_TEST_KILL_AT").as_deref() == Ok(stage) {
        unsafe { libc::raise(libc::SIGKILL) };
    }
}

struct Core {
    replicated: bool,
    window_id: u64,
    config: Config,
    controls: RwLock<crate::config::RuntimeControls>,
    exemplars: exemplars::ExemplarStore,
    cardinality_tracker: Mutex<stats::CardinalityTracker>,
    blocks: Arc<segment::cache::Blocks>,
    catalog: RwLock<Catalog>,
    manifest: Mutex<Manifest>,
    ordered: Mutex<()>,
    sealed_before: AtomicI64,
    view: RwLock<view::Published>,
    stats: Stats,
    defs_sync_state: Mutex<(u64, u64)>,
    space: space::Space,
    failure: Mutex<Option<String>>,
    stopping: AtomicBool,
    exporting: AtomicBool,
    compact_l0_epoch: AtomicU64,
    compact_l0_done: AtomicU64,
    tiers: rollup::Manager,
    _lock: Option<File>,
}

impl Core {
    fn from_manifest(
        config: Config,
        catalog: Catalog,
        mut manifest: Manifest,
        lock: Option<File>,
        replicated: bool,
        blocks: Option<Arc<segment::cache::Blocks>>,
        (parts, boundary): (Vec<Arc<segment::Segment>>, Option<Arc<segment::Segment>>),
    ) -> Result<Arc<Self>> {
        let (count, series) = (manifest.count, catalog.len());
        let (tiers, rollups) = rollup::Manager::open(&config, &mut manifest, !replicated)?;
        let metadata = Arc::new(catalog.metadata.clone());
        let controls = crate::config::RuntimeControls::from_config(&config);
        let exemplars =
            exemplars::ExemplarStore::open(&config.data_dir, &config.exemplars, now_ms());
        let stats = Stats::default();
        stats.exemplars_stored.store(exemplars.len(), Relaxed);
        Ok(Arc::new(Core {
            replicated,
            window_id: segment::cache::next_id(),
            controls: RwLock::new(controls),
            exemplars,
            cardinality_tracker: Mutex::new(stats::CardinalityTracker::default()),
            blocks: blocks.unwrap_or_else(|| {
                Arc::new(segment::cache::Blocks::new(config.query_block_cache_mib))
            }),
            catalog: RwLock::new(catalog),
            view: RwLock::new(view::Published {
                version: count,
                range_epoch: 0,
                unchanged_before: i64::MAX,
                prefixes: Default::default(),
                series,
                limit: 0,
                head: Arc::new(RwLock::new(Head::new())),
                frozen: vec![],
                segments: parts,
                head_min: i64::MAX,
                rollups: Arc::new(rollups),
                metadata,
                retained_from: manifest.retained_from.unwrap_or(i64::MIN),
                boundary,
            }),
            tiers,
            config,
            ordered: Mutex::new(()),
            sealed_before: AtomicI64::new(manifest.book.sealed_before),
            manifest: Mutex::new(manifest),
            stats,
            defs_sync_state: Mutex::new((0, 0)),
            space: Default::default(),
            failure: Mutex::new(None),
            stopping: AtomicBool::new(false),
            exporting: AtomicBool::new(false),
            compact_l0_epoch: AtomicU64::new(0),
            compact_l0_done: AtomicU64::new(0),
            _lock: lock,
        }))
    }
    fn record_defs_durable(&self, epoch: u64, through: u64) {
        let mut g = self.defs_sync_state.lock();
        if epoch == g.0 && through > g.1 {
            g.1 = through;
            self.stats.defs_durable.store(through, Release);
        }
    }
    fn reset_defs_durable(&self, epoch: u64, len: u64) {
        *self.defs_sync_state.lock() = (epoch, len);
        self.stats.defs_durable.store(len, Release);
    }
    fn is_defs_durable(&self, epoch: u64, target: u64) -> bool {
        let g = self.defs_sync_state.lock();
        g.0 == epoch && g.1 >= target
    }
    fn fail(&self, error: anyhow::Error) {
        self.stats.write_errors.fetch_add(1, Relaxed);
        self.failure
            .lock()
            .get_or_insert_with(|| format!("{error:#}"));
        tracing::error!("{error:#}");
    }
    fn persist_exemplars(&self) {
        if !self.exemplars.is_dirty() {
            return;
        }
        if let Err(err) = self.exemplars.persist(&self.config.data_dir, now_ms()) {
            tracing::warn!(%err, "failed to persist exemplars.bin snapshot");
        }
        self.stats
            .exemplars_stored
            .store(self.exemplars.len(), Relaxed);
    }
    fn snapshot(self: &Arc<Self>) -> Snapshot {
        Snapshot {
            core: self.clone(),
            state: self.view.read().clone(),
            now: now_ms(),
            cold: Default::default(),
        }
    }
}

struct Service {
    core: Arc<Core>,
    tx: Sender<Command>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    pooled: Option<pool::Worker>,
}
impl Drop for Service {
    fn drop(&mut self) {
        {
            let _barrier = self.core.ordered.lock();
            self.core.stopping.store(true, Release);
            if let Some(b) = &self.core.config.archive {
                b.stop();
            }
        }
        if let Some(p) = &self.pooled {
            p.stop(&self.core);
            self.core.persist_exemplars();
            return;
        }
        let _ = self.tx.send(Command::Shutdown);
        for worker in self.workers.get_mut().drain(..) {
            worker.thread().unpark();
            if worker.join().is_err() {
                tracing::error!("storage worker panicked during shutdown");
            }
        }
        self.core.persist_exemplars();
    }
}

#[derive(Clone)]
pub struct Database {
    inner: Arc<Service>,
    request_budget: Option<Arc<object::Budget>>,
}

#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    #[error("tenant quota exhausted")]
    Quota,
    #[error("write queue full")]
    Busy,
    #[error("decoded batch exceeds journal frame budget, split the request")]
    TooLarge,
    #[error("metric metadata exceeds the replicated directory capacity")]
    MetadataTooLarge,
    #[error("storage unavailable: {0}")]
    Unavailable(String),
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

struct Loaded {
    core: Arc<Core>,
    wal: Journal,
    defs: Journal,
    active: u64,
    last: PagedLast,
    latest_summary: LatestSummary,
}

impl Database {
    fn load(config: Config, blocks: Option<(Arc<segment::cache::Blocks>, bool)>) -> Result<Loaded> {
        config.validate()?;
        let dir = &config.data_dir;
        fs::create_dir_all(dir)?;
        ensure!(
            !dir.join("IDENTITY").try_exists()? && !dir.join("raft.redb").try_exists()?,
            "a cluster volume cannot be opened as a standalone database"
        );
        let replicated = blocks.as_ref().is_some_and(|(_, v)| *v);
        let lock = if replicated {
            None
        } else {
            let file = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join("LOCK"))?;
            if !(blocks.is_some() && config.identity.is_some()) {
                fs2::FileExt::try_lock_exclusive(&file).context("data directory already in use")?;
            }
            Some(file)
        };
        let fresh = replicated && !dir.join(checkpoint::MANIFEST).try_exists()?;
        let manifest = if fresh {
            ensure!(
                !dir.join("series.log").try_exists()? && checkpoint::wals(dir, 0)?.is_empty(),
                "missing replica manifest"
            );
            Manifest::empty(config.identity.clone())
        } else {
            Manifest::open_for(dir, config.identity.as_ref())?
        };
        ensure!(
            manifest.identity == config.identity,
            "storage tenant or dictionary mismatch"
        );
        let (through, wals) = (manifest.through, checkpoint::wals(dir, manifest.through)?);
        let (expected_series, fresh_dict, verify_full) = (
            config.expected_series.max(manifest.series),
            through == 0 && wals.is_empty(),
            config.verify_segments == crate::config::VerifySegments::Full,
        );
        let (dict_res, seg_res) = rayon::join(
            || -> Result<_> {
                let (catalog, defs) = dictionary::open(
                    dir,
                    expected_series,
                    fresh_dict,
                    replicated,
                    config.identity.as_ref(),
                )?;
                let last = manifest.load_latest(dir, catalog.len())?;
                Ok((catalog, defs, last))
            },
            || -> Result<_> {
                let parts = manifest.mount(&config)?;
                let boundary = manifest
                    .boundary
                    .clone()
                    .map(|p| segment::Segment::open(dir, p).map(Arc::new))
                    .transpose()?;
                if verify_full {
                    let all: Vec<_> = parts.iter().chain(&boundary).collect();
                    if all.len() >= 2 {
                        use rayon::prelude::*;
                        all.into_par_iter()
                            .try_for_each_init(Vec::new, |buf, p| p.verify(buf))?;
                    } else if let Some(p) = all.first() {
                        p.verify(&mut Vec::new())?;
                    }
                }
                Ok((parts, boundary))
            },
        );
        let ((catalog, defs, mut latest_summary), (parts, boundary)) = (dict_res?, seg_res?);
        let (series, mut count) = (catalog.len(), manifest.count);
        let mut last = PagedLast::from_summary(&latest_summary, series);
        let core = Core::from_manifest(
            config,
            catalog,
            manifest,
            lock,
            replicated,
            blocks.map(|(b, _)| b),
            (parts, boundary),
        )?;
        core.reset_defs_durable(0, defs.length);
        {
            let manifest = core.manifest.lock();
            if fresh {
                fs::write(
                    core.config.data_dir.join(checkpoint::MANIFEST),
                    manifest.encoded()?,
                )?;
            } else {
                checkpoint::cleanup(&core.config.data_dir, &manifest, !replicated)?;
            }
        }
        let dir = &core.config.data_dir;
        core.stats.checkpoint.store(through, Relaxed);
        let (mut log, active) = (None, wals.last().copied().unwrap_or(through + 1));
        for &n in &wals {
            let mut restored = Head::for_series(series);
            let journal = Journal::recover_bound(
                &dir.join(wal_name(n)),
                WAL,
                core.config.identity.as_ref(),
                n == active,
                |data| {
                    wal::decode(data, |id, p, late| {
                        ensure!(
                            last.apply_recovered(id, p, late),
                            "WAL references unknown series"
                        );
                        restored.append(id, p, late);
                        Ok(())
                    })
                },
            )?;
            count += restored.len() as u64;
            if n == active {
                journal.sync()?;
                let mut state = core.view.write();
                (state.limit, state.head_min, state.head) = (
                    restored.len(),
                    restored.min,
                    Arc::new(RwLock::new(restored)),
                );
                log = Some(journal);
            } else {
                maintenance::checkpoint_one(
                    &core,
                    Seal {
                        number: n,
                        head: Arc::new(RwLock::new(restored)),
                        series,
                        total: count,
                        explicit: false,
                    },
                    &mut latest_summary,
                )?;
            }
        }
        let wal = match log {
            Some(l) => l,
            None => Journal::create(
                dir,
                &wal_name(active),
                WAL,
                core.config.identity.as_ref(),
                !replicated,
            )?,
        };
        core.stats.wal_bytes.store(wal.length, Relaxed);
        core.view.write().version = count;
        core.stats.recovered.store(count, Relaxed);
        core.stats.durable.store(count, Relaxed);
        Ok(Loaded {
            core,
            wal,
            defs,
            active,
            last,
            latest_summary,
        })
    }

    pub fn open(config: Config) -> Result<Self> {
        let start = Instant::now();
        let Loaded {
            core,
            wal,
            defs,
            active,
            last,
            latest_summary,
        } = Self::load(config, None)?;
        let (count, series) = (core.stats.recovered.load(Relaxed), last.len());
        let ((tx, rx), (seal_tx, seal_rx), (merge_tx, merge_rx)) =
            (bounded(1024), bounded(1), bounded(1));
        let _ = merge_tx.try_send(());
        let mut workers = vec![];
        let spawn = |name: &str, f: Box<dyn FnOnce() + Send>| -> Result<JoinHandle<()>> {
            Ok(thread::Builder::new().name(name.into()).spawn(f)?)
        };
        let periodic = (core.config.wal == crate::config::WalMode::Async)
            .then(|| -> Result<_> {
                let ((ftx, frx), c) = (bounded(1), core.clone());
                workers.push(spawn(
                    "zm-fsync",
                    Box::new(move || writer::flushes(c, frx)),
                )?);
                Ok(writer::NotifySender::new(ftx))
            })
            .transpose()?;
        let writer = Writer::new(
            core.clone(),
            wal,
            defs,
            active,
            last,
            writer::NotifySender::new(seal_tx),
            Some(writer::MergeWake::Channel(merge_tx.clone())),
            periodic,
        );
        let (c1, c2, c3) = (core.clone(), core.clone(), core.clone());
        workers.extend([
            spawn(
                "zm-writer",
                Box::new(move || {
                    if let Err(e) = writer.run(rx) {
                        c1.fail(e);
                    }
                }),
            )?,
            spawn(
                "zm-checkpoint",
                Box::new(move || maintenance::checkpoints(c2, seal_rx, merge_tx, latest_summary)),
            )?,
            spawn(
                "zm-merge",
                Box::new(move || maintenance::compactions(c3, merge_rx)),
            )?,
        ]);
        if core.tiers.enabled() || !core.config.raw_retention.is_zero() {
            let c = core.clone();
            workers.push(spawn("zm-rollup", Box::new(move || rollup::run(c)))?);
        }
        core.stats
            .startup_ms
            .store(start.elapsed().as_millis() as u64, Relaxed);
        tracing::info!(
            series,
            points = count,
            wal = active,
            elapsed_ms = start.elapsed().as_millis(),
            "storage ready"
        );
        Ok(Self {
            request_budget: None,
            inner: Arc::new(Service {
                core,
                tx,
                workers: Mutex::new(workers),
                pooled: None,
            }),
        })
    }

    pub fn config(&self) -> &Config {
        &self.inner.core.config
    }
    pub fn runtime_controls(&self) -> crate::config::RuntimeControls {
        self.inner.core.controls.read().clone()
    }
    pub fn exemplar_config(&self) -> crate::config::ExemplarConfig {
        self.inner.core.controls.read().exemplars.clone()
    }
    pub fn update_runtime_config(&self, next: crate::config::RuntimeControls) -> Result<()> {
        next.validate()?;
        let ex_cfg = next.exemplars.clone();
        *self.inner.core.controls.write() = next;
        let live = self.inner.core.exemplars.update_config(&ex_cfg, now_ms());
        self.inner.core.stats.exemplars_stored.store(live, Relaxed);
        Ok(())
    }
    pub fn update_cardinality_config(
        &self,
        cardinality: crate::config::CardinalityConfig,
    ) -> Result<()> {
        let mut next = self.runtime_controls();
        next.cardinality = cardinality;
        self.update_runtime_config(next)
    }
    pub fn update_exemplar_config(&self, exemplars: crate::config::ExemplarConfig) -> Result<()> {
        let mut next = self.runtime_controls();
        next.exemplars = exemplars;
        self.update_runtime_config(next)
    }
    pub fn record_exemplars(&self, items: &[ExemplarInput]) -> Result<ExemplarWriteOutcome> {
        self.record_exemplars_at(items, now_ms())
    }
    pub fn record_exemplars_at(
        &self,
        items: &[ExemplarInput],
        at_ms: i64,
    ) -> Result<ExemplarWriteOutcome> {
        if items.is_empty() {
            return Ok(ExemplarWriteOutcome::default());
        }
        match self.inner.core.exemplars.record(items, at_ms) {
            Ok(out) => {
                let s = &self.inner.core.stats;
                if out.stored > 0 {
                    s.exemplars_ingested.fetch_add(out.stored as u64, Relaxed);
                }
                if out.dropped > 0 {
                    s.exemplars_dropped.fetch_add(out.dropped as u64, Relaxed);
                }
                s.exemplars_stored
                    .store(self.inner.core.exemplars.len(), Relaxed);
                Ok(out)
            }
            Err(err) => {
                self.inner
                    .core
                    .stats
                    .exemplars_rejected
                    .fetch_add(items.len() as u64, Relaxed);
                Err(err)
            }
        }
    }
    pub fn record_dropped_exemplars(&self, count: usize) {
        if count > 0 {
            self.inner
                .core
                .stats
                .exemplars_dropped
                .fetch_add(count as u64, Relaxed);
        }
    }
    pub fn record_rejected_exemplars(&self, count: usize) {
        if count > 0 {
            self.inner
                .core
                .stats
                .exemplars_rejected
                .fetch_add(count as u64, Relaxed);
        }
    }
    pub fn cardinality_status(&self) -> CardinalityStatus {
        self.snapshot().cardinality_status()
    }
    pub fn tsdb_status(&self, top_n: usize) -> crate::catalog::TsdbStatus {
        self.snapshot().tsdb_status(top_n)
    }
    pub fn with_budget(mut self, budget: Arc<object::Budget>) -> Self {
        self.request_budget = Some(budget);
        self
    }
    pub fn snapshot(&self) -> Snapshot {
        let mut view = self.inner.core.snapshot();
        if let Some(cold) = self.request_budget.as_ref() {
            view.cold = cold.clone();
        }
        view
    }
    pub fn ready(&self) -> bool {
        self.inner.core.failure.lock().is_none()
            && !self
                .inner
                .workers
                .lock()
                .iter()
                .any(JoinHandle::is_finished)
    }
    pub fn catalog<T>(&self, f: impl FnOnce(&Catalog) -> T) -> T {
        f(&self.inner.core.catalog.read())
    }
    pub async fn write(&self, batch: Batch) -> Result<Outcome, WriteError> {
        self.write_at(batch, now_ms()).await
    }

    pub async fn write_at(&self, mut batch: Batch, received: i64) -> Result<Outcome, WriteError> {
        if !self.ready() {
            return Err(WriteError::Unavailable("not ready".into()));
        }
        let (cost, cfg) = (batch.byte_size(), self.config());
        self.inner
            .core
            .space
            .check(&cfg.data_dir, cfg.minimum_free_mib, cost as u64)?;
        space::tenant_space(&cfg.data_dir, cfg.quotas.local_bytes, cost as u64)?;
        if cost > writer::GROUP_BYTES && batch.journal_bound() > journal::MAX_FRAME {
            return Err(WriteError::TooLarge);
        }
        let (stats, bound) = (self.stats(), cfg.max_ingest_mib * 1024 * 1024);
        if stats
            .queued_bytes
            .try_update(Relaxed, Relaxed, |n| {
                n.checked_add(cost).filter(|&v| v <= bound)
            })
            .is_err()
        {
            stats.busy.fetch_add(1, Relaxed);
            return Err(WriteError::Busy);
        }
        if !batch.points.is_empty() {
            batch.resolve(&self.inner.core.catalog.read());
        }
        let (reply, wait) = oneshot::channel();
        stats.queued.fetch_add(1, Relaxed);
        if let Err(err) = self.inner.tx.try_send(Command::Write(Box::new(Write {
            batch,
            cost,
            received,
            reply,
            outcome: Outcome::default(),
        }))) {
            stats.queued_bytes.fetch_sub(cost, Relaxed);
            stats.queued.fetch_sub(1, Relaxed);
            return Err(match err {
                crossbeam_channel::TrySendError::Full(_) => {
                    stats.busy.fetch_add(1, Relaxed);
                    WriteError::Busy
                }
                crossbeam_channel::TrySendError::Disconnected(_) => {
                    WriteError::Unavailable("writer stopped".into())
                }
            });
        }
        if let Some(p) = &self.inner.pooled {
            p.wake();
        }
        wait.await
            .map_err(|_| WriteError::Unavailable("writer stopped".into()))?
            .map_err(WriteError::Unavailable)
    }

    pub async fn checkpoint(&self) -> Result<u64> {
        let (tx, rx) = oneshot::channel();
        match self.inner.tx.try_send(Command::Checkpoint(tx)) {
            Ok(()) => {}
            Err(crossbeam_channel::TrySendError::Full(_)) => anyhow::bail!("writer busy"),
            Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                anyhow::bail!("writer stopped")
            }
        }
        if let Some(p) = &self.inner.pooled {
            p.wake();
        }
        let id = rx.await?.map_err(anyhow::Error::msg)?;
        while self.stats().checkpoint.load(Acquire) < id {
            ensure!(
                self.ready() && !self.inner.core.stopping.load(Acquire),
                "checkpoint worker unavailable"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(id)
    }
}

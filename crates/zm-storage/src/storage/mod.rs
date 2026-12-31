mod checkpoint;
pub use checkpoint::Pacer;
mod codec;
pub use codec::transfer::Columns;
mod dictionary;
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

pub use rollup::Contribution;
pub use rollup::TierStatus;
pub use stats::SyncBuckets;
pub use stats::{Overview, Stats};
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
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use writer::{Command, Write, Writer};

// Only linked by the dedicated crash-test binary. A real SIGKILL skips
// destructors and leaves any in-flight file operations exactly as they were.
#[cfg(feature = "fault-injection")]
pub fn crash_at(stage: &str) {
    if std::env::var("ZM_TEST_KILL_AT").as_deref() == Ok(stage) {
        // SAFETY: send a built-in, uncatchable signal to the current process.
        unsafe {
            libc::raise(libc::SIGKILL);
        }
    }
}

struct Core {
    replicated: bool,
    window_id: u64,
    config: Config,
    blocks: Arc<segment::cache::Blocks>,
    catalog: RwLock<Catalog>,
    manifest: Mutex<Manifest>,
    // Serialize the final window fence with write validation and publication.
    ordered: Mutex<()>,
    sealed_before: std::sync::atomic::AtomicI64,
    view: RwLock<view::Published>,
    stats: Stats,
    space: space::Space,
    failure: Mutex<Option<String>>,
    stopping: AtomicBool,
    exporting: AtomicBool,
    compact_l0_epoch: std::sync::atomic::AtomicU64,
    compact_l0_done: std::sync::atomic::AtomicU64,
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
        let count = manifest.count;
        let series = catalog.len();
        let (tiers, rollups) = rollup::Manager::open(&config, &mut manifest, !replicated)?;
        let metadata = Arc::new(catalog.metadata.clone());

        let core = Arc::new(Core {
            replicated,
            window_id: segment::cache::next_id(),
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
            sealed_before: std::sync::atomic::AtomicI64::new(manifest.book.sealed_before),
            manifest: Mutex::new(manifest),
            stats: Stats::default(),
            space: Default::default(),
            failure: Mutex::new(None),
            stopping: AtomicBool::new(false),
            exporting: AtomicBool::new(false),
            compact_l0_epoch: std::sync::atomic::AtomicU64::new(0),
            compact_l0_done: std::sync::atomic::AtomicU64::new(0),
            _lock: lock,
        });
        Ok(core)
    }

    fn fail(&self, error: anyhow::Error) {
        self.stats.write_errors.fetch_add(1, Relaxed);
        self.failure
            .lock()
            .get_or_insert_with(|| format!("{error:#}"));
        tracing::error!("{error:#}");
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
            return;
        }
        let _ = self.tx.send(Command::Shutdown);
        for worker in self.workers.get_mut().drain(..) {
            worker.thread().unpark();
            if worker.join().is_err() {
                tracing::error!("storage worker panicked during shutdown");
            }
        }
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
        // The node lock spans all replica incarnations. Only a standalone
        // directory is itself an authoritative crash recovery source.
        let lock = if replicated {
            None
        } else {
            let file = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join("LOCK"))?;
            let private = blocks.is_some() && config.identity.is_some();
            if !private {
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
        let through = manifest.through;
        let wals = checkpoint::wals(dir, through)?;
        let expected_series = config.expected_series.max(manifest.series);
        let fresh_dict = through == 0 && wals.is_empty();
        let verify_full = config.verify_segments == crate::config::VerifySegments::Full;
        // Overlap independent segment mounting + CRC verification with dictionary recovery.
        let (dict_res, seg_res) = rayon::join(
            || {
                let (catalog, defs) = dictionary::open(
                    dir,
                    expected_series,
                    fresh_dict,
                    replicated,
                    config.identity.as_ref(),
                )?;
                let last = manifest.load_latest(dir, catalog.len())?;
                Ok::<_, anyhow::Error>((catalog, defs, last))
            },
            || {
                let parts = manifest.mount(&config)?;
                let boundary = manifest
                    .boundary
                    .clone()
                    .map(|p| segment::Segment::open(dir, p).map(Arc::new))
                    .transpose()?;
                if verify_full {
                    let all_parts: Vec<&Arc<segment::Segment>> =
                        parts.iter().chain(&boundary).collect();
                    if all_parts.len() >= 2 {
                        use rayon::prelude::*;
                        all_parts
                            .into_par_iter()
                            .try_for_each_init(Vec::new, |buf, part| part.verify(buf))?;
                    } else {
                        let mut buf = Vec::new();
                        for part in all_parts {
                            part.verify(&mut buf)?;
                        }
                    }
                }
                Ok::<_, anyhow::Error>((parts, boundary))
            },
        );
        let (catalog, defs, mut latest_summary) = dict_res?;
        let (parts, boundary) = seg_res?;
        let series = catalog.len();
        let mut last = PagedLast::from_summary(&latest_summary, series);
        let mut count = manifest.count;
        let core = Core::from_manifest(
            config,
            catalog,
            manifest,
            lock,
            replicated,
            blocks.map(|(b, _)| b),
            (parts, boundary),
        )?;
        core.stats.defs_durable.store(defs.length, Release);
        {
            let manifest = core.manifest.lock();
            let dir = &core.config.data_dir;
            if fresh {
                // Reopening after a policy update needs the initial layout.
                // A clustered working copy is rebuilt from its local checkpoint and WAL.
                fs::write(dir.join(checkpoint::MANIFEST), manifest.encoded()?)?;
            } else {
                checkpoint::cleanup(dir, &manifest, !replicated)?;
            }
        }
        let dir = &core.config.data_dir;
        core.stats.checkpoint.store(through, Relaxed);
        let mut log = None;
        let active = wals.last().copied().unwrap_or(through + 1);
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
                // Recovered bytes from a previously asynchronous process can
                // still be in the OS page cache after SIGKILL.
                journal.sync()?;
                let mut state = core.view.write();
                state.limit = restored.len();
                state.head_min = restored.min;
                state.head = Arc::new(RwLock::new(restored));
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
        let count = core.stats.recovered.load(Relaxed);
        let series = last.len();
        let (tx, rx) = bounded(1024);
        let (seal_tx, seal_rx) = bounded(1);
        let (merge_tx, merge_rx) = bounded(1);
        let _ = merge_tx.try_send(());
        let mut workers = vec![];
        let periodic = if core.config.wal == crate::config::WalMode::Async {
            let (tx, rx) = bounded(1);
            let core = core.clone();
            workers.push(
                thread::Builder::new()
                    .name("zm-fsync".into())
                    .spawn(move || writer::flushes(core, rx))?,
            );
            Some(tx)
        } else {
            None
        };
        let writer = Writer::new(
            core.clone(),
            wal,
            defs,
            active,
            last,
            writer::NotifySender::new(seal_tx),
            Some(writer::MergeWake::Channel(merge_tx.clone())),
            periodic.map(writer::NotifySender::new),
        );
        let merge_worker = thread::Builder::new().name("zm-merge".into()).spawn({
            let core = core.clone();
            move || maintenance::compactions(core, merge_rx)
        })?;
        let seal_worker = thread::Builder::new().name("zm-checkpoint".into()).spawn({
            let core = core.clone();
            move || maintenance::checkpoints(core, seal_rx, merge_tx, latest_summary)
        })?;
        let writer_worker = thread::Builder::new().name("zm-writer".into()).spawn({
            let core = core.clone();
            move || {
                if let Err(e) = writer.run(rx) {
                    core.fail(e)
                }
            }
        })?;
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
        workers.extend([writer_worker, seal_worker, merge_worker]);
        if core.tiers.enabled() || !core.config.raw_retention.is_zero() {
            let core = core.clone();
            workers.push(
                thread::Builder::new()
                    .name("zm-rollup".into())
                    .spawn(move || rollup::run(core))?,
            );
        }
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
    pub fn with_budget(mut self, budget: Arc<object::Budget>) -> Self {
        self.request_budget = Some(budget);
        self
    }
    pub fn snapshot(&self) -> Snapshot {
        let view = self.inner.core.snapshot();
        if let Some(cold) = self.request_budget.as_ref() {
            return Snapshot {
                cold: cold.clone(),
                ..view
            };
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
        let cost = batch.byte_size();
        let cfg = self.config();
        self.inner
            .core
            .space
            .check(&cfg.data_dir, cfg.minimum_free_mib, cost as u64)?;
        space::tenant_space(&cfg.data_dir, cfg.quotas.local_bytes, cost as u64)?;
        if cost > writer::GROUP_BYTES && batch.journal_bound() > journal::MAX_FRAME {
            return Err(WriteError::TooLarge);
        }
        let stats = self.stats();
        let bound = self.config().max_ingest_mib * 1024 * 1024;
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
        match self.inner.tx.try_send(Command::Write(Box::new(Write {
            batch,
            cost,
            received,
            reply,
            outcome: Outcome::default(),
        }))) {
            Ok(()) => {}
            Err(crossbeam_channel::TrySendError::Full(_)) => {
                stats.queued_bytes.fetch_sub(cost, Relaxed);
                stats.queued.fetch_sub(1, Relaxed);
                stats.busy.fetch_add(1, Relaxed);
                return Err(WriteError::Busy);
            }
            Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                stats.queued_bytes.fetch_sub(cost, Relaxed);
                stats.queued.fetch_sub(1, Relaxed);
                return Err(WriteError::Unavailable("writer stopped".into()));
            }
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

//! A bounded node-wide pool for standalone tenant actors. Actors retain
//! their WAL state while idle, but never own an OS thread or a page cache.
//! Writes, checkpoints, compactions and periodic async WAL fsyncs run as
//! separate event-driven tasks so disk sealing and segment merges never block
//! ingest latency.
use super::*;
use crossbeam_channel::Receiver;
use tokio::sync::{Notify, Semaphore};

pub struct Pool {
    pages: Arc<segment::cache::Blocks>,
    writers: Arc<Semaphore>,
    maintenance: Arc<Semaphore>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Idle,
    More,
    Closed,
}

struct WriteActor {
    writer: Option<Writer>,
    incoming: Option<Receiver<Command>>,
    pending: Option<Command>,
    closed: bool,
}

struct CheckpointActor {
    seals: Option<Receiver<Seal>>,
    last: LatestSummary,
    closed: bool,
}

struct MaintActor {
    maintain: bool,
    next_maintenance: Instant,
    closed: bool,
}

struct FlushActor {
    flushes: Option<Receiver<writer::Flush>>,
    previous: Instant,
    closed: bool,
}

pub(super) struct Worker {
    writer: Arc<Mutex<WriteActor>>,
    checkpoint: Arc<Mutex<CheckpointActor>>,
    maint: Arc<Mutex<MaintActor>>,
    flusher: Option<Arc<Mutex<FlushActor>>>,
    write_notify: Arc<Notify>,
    checkpoint_notify: Arc<Notify>,
    maint_notify: Arc<Notify>,
    flush_notify: Option<Arc<Notify>>,
}

impl WriteActor {
    fn close(&mut self) {
        self.closed = true;
        self.writer = None;
        self.incoming = None;
        self.pending = None;
    }
    fn step(&mut self) -> Result<Step> {
        if self.closed {
            return Ok(Step::Closed);
        }
        let (Some(writer), Some(incoming)) = (self.writer.as_mut(), self.incoming.as_ref()) else {
            return Ok(Step::Closed);
        };
        // Amortize spawn_blocking round-trips under sustained load while
        // still yielding fairly across tenants every few milliseconds.
        let deadline = Instant::now() + Duration::from_millis(4);
        for _ in 0..16 {
            let written = writer.step(incoming, &mut self.pending)?;
            if !written || (self.pending.is_none() && incoming.is_empty()) {
                return Ok(Step::Idle);
            }
            if Instant::now() >= deadline {
                return Ok(Step::More);
            }
        }
        Ok(if self.pending.is_some() || !incoming.is_empty() {
            Step::More
        } else {
            Step::Idle
        })
    }
}

impl CheckpointActor {
    fn close(&mut self) {
        self.closed = true;
        self.seals = None;
    }
    fn step(&mut self, core: &Arc<Core>, maint_notify: &Notify) -> Result<Step> {
        if self.closed {
            self.seals = None;
            return Ok(Step::Closed);
        }
        let Some(seals) = self.seals.as_ref() else {
            return Ok(Step::Closed);
        };
        match seals.try_recv() {
            Ok(seal) => {
                if let Err(err) = maintenance::checkpoint_one(core, seal, &mut self.last) {
                    self.close();
                    return Err(err);
                }
                maint_notify.notify_one();
                Ok(if self.seals.as_ref().is_some_and(|rx| !rx.is_empty()) {
                    Step::More
                } else {
                    Step::Idle
                })
            }
            Err(crossbeam_channel::TryRecvError::Empty) => Ok(Step::Idle),
            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                self.close();
                Ok(Step::Closed)
            }
        }
    }
}

impl MaintActor {
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        if self.closed || core.stopping.load(Acquire) {
            return Ok(Step::Closed);
        }
        if !self.maintain || core.exporting.load(Acquire) {
            return Ok(Step::Idle);
        }
        if let Some(group) = {
            let v = core.view.read();
            maintenance::next_group_for(core, &v.segments)
        } {
            maintenance::compact(core, &group, 0)?;
            return Ok(Step::More);
        }
        if Instant::now() < self.next_maintenance {
            return Ok(Step::Idle);
        }
        if (core.tiers.enabled() || !core.config.raw_retention.is_zero()) && rollup::advance(core) {
            return Ok(Step::More);
        }
        self.next_maintenance = Instant::now() + Duration::from_millis(500);
        Ok(Step::Idle)
    }
}

impl FlushActor {
    fn close(&mut self) {
        self.closed = true;
        self.flushes = None;
    }
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        if self.closed {
            self.flushes = None;
            return Ok(Step::Closed);
        }
        let Some(flushes) = self.flushes.as_ref() else {
            return Ok(Step::Closed);
        };
        match flushes.try_recv() {
            Ok(task) => {
                if let Err(err) = writer::flush_one(core, task, &mut self.previous) {
                    self.close();
                    return Err(err);
                }
                Ok(if self.flushes.as_ref().is_some_and(|rx| !rx.is_empty()) {
                    Step::More
                } else {
                    Step::Idle
                })
            }
            Err(crossbeam_channel::TryRecvError::Empty) => Ok(Step::Idle),
            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                self.close();
                Ok(Step::Closed)
            }
        }
    }
}

impl Worker {
    pub(super) fn wake(&self) {
        self.write_notify.notify_one();
    }
    #[cfg(test)]
    pub(super) fn actor_closed_states(&self) -> (bool, bool, bool) {
        let writer = {
            let g = self.writer.lock();
            g.closed && g.writer.is_none() && g.incoming.is_none() && g.pending.is_none()
        };
        let checkpoint = {
            let g = self.checkpoint.lock();
            g.closed && g.seals.is_none()
        };
        let flusher = self.flusher.as_ref().is_none_or(|f| {
            let g = f.lock();
            g.closed && g.flushes.is_none()
        });
        (writer, checkpoint, flusher)
    }
    pub(super) fn stop(&self, core: &Arc<Core>) {
        {
            let mut guard = self.writer.lock();
            let a = &mut *guard;
            if let (Some(writer), Some(incoming)) = (a.writer.as_mut(), a.incoming.as_ref())
                && core.failure.lock().is_none()
            {
                let mut finish = || -> Result<()> {
                    while (a.pending.is_some() || !incoming.is_empty())
                        && core.failure.lock().is_none()
                    {
                        writer.step(incoming, &mut a.pending)?;
                    }
                    if core.failure.lock().is_none() {
                        writer.sync()?;
                    }
                    Ok(())
                };
                if let Err(e) = finish() {
                    core.fail(e);
                }
            }
            a.close();
        }
        self.write_notify.notify_one();
        // Wait for any in-flight background checkpoint, compaction, or fsync
        // to release its actor lock before Service::drop finishes.
        self.checkpoint.lock().close();
        self.checkpoint_notify.notify_one();
        self.maint.lock().closed = true;
        self.maint_notify.notify_one();
        if let Some(flusher) = &self.flusher {
            flusher.lock().close();
        }
        if let Some(notify) = &self.flush_notify {
            notify.notify_one();
        }
    }
}

impl Pool {
    pub fn new(cfg: &Config) -> Self {
        Self {
            pages: Arc::new(segment::cache::Blocks::new(cfg.query_block_cache_mib)),
            writers: Arc::new(Semaphore::new(cfg.query_concurrency.clamp(4, 16))),
            maintenance: Arc::new(Semaphore::new(cfg.query_concurrency.clamp(2, 8))),
        }
    }
    pub fn open(&self, cfg: Config, maintain: bool) -> Result<Database> {
        let start = Instant::now();
        let tick = cfg.flush_interval.min(Duration::from_millis(250));
        let Loaded {
            core,
            wal,
            defs,
            active,
            last,
            latest_summary,
        } = Database::load(cfg, Some((self.pages.clone(), false)))?;
        let (tx, incoming) = bounded(1024);
        let (seal_tx, seals) = bounded(2);
        let write_notify = Arc::new(Notify::new());
        let checkpoint_notify = Arc::new(Notify::new());
        let maint_notify = Arc::new(Notify::new());
        let (periodic, flusher, flush_notify) = if core.config.wal == crate::config::WalMode::Async
        {
            let (ftx, frx) = bounded(1);
            let notify = Arc::new(Notify::new());
            let actor = Arc::new(Mutex::new(FlushActor {
                flushes: Some(frx),
                previous: Instant::now(),
                closed: false,
            }));
            (
                Some(writer::NotifySender::with_notify(ftx, notify.clone())),
                Some(actor),
                Some(notify),
            )
        } else {
            (None, None, None)
        };
        let writer = Writer::new(
            core.clone(),
            wal,
            defs,
            active,
            last,
            writer::NotifySender::with_notify(seal_tx, checkpoint_notify.clone()),
            Some(writer::MergeWake::Notify(maint_notify.clone())),
            periodic,
        );
        let writer_actor = Arc::new(Mutex::new(WriteActor {
            writer: Some(writer),
            incoming: Some(incoming),
            pending: None,
            closed: false,
        }));
        let checkpoint_actor = Arc::new(Mutex::new(CheckpointActor {
            seals: Some(seals),
            last: latest_summary,
            closed: false,
        }));
        let maint_actor = Arc::new(Mutex::new(MaintActor {
            maintain,
            next_maintenance: Instant::now(),
            closed: false,
        }));

        // 1. Event-driven writer task (0 idle OS threads).
        // Never hold a strong `Arc<Core>` outside the actor mutex so `Service::drop`
        // releases `Core` (and its `LOCK` file descriptor) synchronously once `Worker::stop`
        // acquires and closes every actor.
        {
            let weak = Arc::downgrade(&writer_actor);
            let reference = Arc::downgrade(&core);
            let wake = write_notify.clone();
            let sem = self.writers.clone();
            tokio::spawn(async move {
                let mut more = true;
                loop {
                    if !more {
                        let _ = tokio::time::timeout(tick, wake.notified()).await;
                    }
                    let Ok(permit) = sem.clone().acquire_owned().await else {
                        break;
                    };
                    let Some(actor) = weak.upgrade() else {
                        break;
                    };
                    let core_ref = reference.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let mut guard = actor.lock();
                        if guard.closed {
                            guard.close();
                            return Step::Closed;
                        }
                        let Some(core) = core_ref.upgrade() else {
                            guard.close();
                            return Step::Closed;
                        };
                        if core.stopping.load(Acquire) {
                            drop(core);
                            return Step::Closed;
                        }
                        if core.failure.lock().is_some() {
                            guard.close();
                            drop(core);
                            return Step::Closed;
                        }
                        let out = match guard.step() {
                            Ok(_) if core.failure.lock().is_some() => {
                                guard.close();
                                Step::Closed
                            }
                            Ok(step) => step,
                            Err(e) => {
                                guard.close();
                                core.fail(e);
                                Step::Closed
                            }
                        };
                        drop(core);
                        out
                    })
                    .await
                    {
                        Ok(Step::More) => more = true,
                        Ok(Step::Idle) => more = false,
                        Ok(Step::Closed) => break,
                        Err(e) => {
                            if let Some(actor) = weak.upgrade() {
                                actor.lock().close();
                            }
                            if let Some(core) = reference.upgrade() {
                                core.fail(e.into());
                            }
                            break;
                        }
                    }
                }
            });
        }

        // 2. Independent event-driven checkpoint task (never blocks writers).
        {
            let weak = Arc::downgrade(&checkpoint_actor);
            let reference = Arc::downgrade(&core);
            let wake = checkpoint_notify.clone();
            let maint_wake = maint_notify.clone();
            let sem = self.maintenance.clone();
            tokio::spawn(async move {
                let mut more = false;
                loop {
                    if !more {
                        wake.notified().await;
                    }
                    let Ok(permit) = sem.clone().acquire_owned().await else {
                        break;
                    };
                    let Some(actor) = weak.upgrade() else {
                        break;
                    };
                    let core_ref = reference.clone();
                    let next_maint = maint_wake.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let mut guard = actor.lock();
                        if guard.closed {
                            guard.close();
                            return Step::Closed;
                        }
                        let Some(core) = core_ref.upgrade() else {
                            guard.close();
                            return Step::Closed;
                        };
                        let out = match guard.step(&core, &next_maint) {
                            Ok(step) => step,
                            Err(e) => {
                                core.fail(e);
                                Step::Closed
                            }
                        };
                        drop(core);
                        out
                    })
                    .await
                    {
                        Ok(Step::More) => more = true,
                        Ok(Step::Idle) => more = false,
                        Ok(Step::Closed) => break,
                        Err(e) => {
                            if let Some(actor) = weak.upgrade() {
                                actor.lock().close();
                            }
                            if let Some(core) = reference.upgrade() {
                                core.fail(e.into());
                            }
                            break;
                        }
                    }
                }
            });
        }

        // 3. Independent event-driven compaction / rollup task.
        if maintain {
            let weak = Arc::downgrade(&maint_actor);
            let reference = Arc::downgrade(&core);
            let wake = maint_notify.clone();
            let sem = self.maintenance.clone();
            let poll = Duration::from_millis(500);
            tokio::spawn(async move {
                let mut more = true;
                loop {
                    if !more {
                        let _ = tokio::time::timeout(poll, wake.notified()).await;
                    }
                    let Ok(permit) = sem.clone().acquire_owned().await else {
                        break;
                    };
                    let Some(actor) = weak.upgrade() else {
                        break;
                    };
                    let core_ref = reference.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let mut guard = actor.lock();
                        if guard.closed {
                            return Step::Closed;
                        }
                        let Some(core) = core_ref.upgrade() else {
                            return Step::Closed;
                        };
                        let out = match guard.step(&core) {
                            Ok(step) => step,
                            Err(e) => {
                                guard.closed = true;
                                core.fail(e);
                                Step::Closed
                            }
                        };
                        drop(core);
                        out
                    })
                    .await
                    {
                        Ok(Step::More) => more = true,
                        Ok(Step::Idle) => more = false,
                        Ok(Step::Closed) => break,
                        Err(e) => {
                            if let Some(actor) = weak.upgrade() {
                                actor.lock().closed = true;
                            }
                            if let Some(core) = reference.upgrade() {
                                core.fail(e.into());
                            }
                            break;
                        }
                    }
                }
            });
        }

        // 4. Independent periodic WAL fsync task in async mode.
        if let (Some(actor), Some(wake)) = (&flusher, &flush_notify) {
            let weak = Arc::downgrade(actor);
            let reference = Arc::downgrade(&core);
            let wake = wake.clone();
            let sem = self.writers.clone();
            tokio::spawn(async move {
                let mut more = false;
                loop {
                    if !more {
                        wake.notified().await;
                    }
                    let Ok(permit) = sem.clone().acquire_owned().await else {
                        break;
                    };
                    let Some(actor) = weak.upgrade() else {
                        break;
                    };
                    let core_ref = reference.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let mut guard = actor.lock();
                        if guard.closed {
                            guard.close();
                            return Step::Closed;
                        }
                        let Some(core) = core_ref.upgrade() else {
                            guard.close();
                            return Step::Closed;
                        };
                        let out = match guard.step(&core) {
                            Ok(step) => step,
                            Err(e) => {
                                core.fail(e);
                                Step::Closed
                            }
                        };
                        drop(core);
                        out
                    })
                    .await
                    {
                        Ok(Step::More) => more = true,
                        Ok(Step::Idle) => more = false,
                        Ok(Step::Closed) => break,
                        Err(e) => {
                            if let Some(actor) = weak.upgrade() {
                                actor.lock().close();
                            }
                            if let Some(core) = reference.upgrade() {
                                core.fail(e.into());
                            }
                            break;
                        }
                    }
                }
            });
        }

        core.stats
            .startup_ms
            .store(start.elapsed().as_millis() as u64, Relaxed);
        Ok(Database {
            request_budget: None,
            inner: Arc::new(Service {
                core,
                tx,
                workers: Mutex::new(vec![]),
                pooled: Some(Worker {
                    writer: writer_actor,
                    checkpoint: checkpoint_actor,
                    maint: maint_actor,
                    flusher,
                    write_notify,
                    checkpoint_notify,
                    maint_notify,
                    flush_notify,
                }),
            }),
        })
    }
}

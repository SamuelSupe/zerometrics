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

struct WriteActor {
    writer: Writer,
    incoming: Receiver<Command>,
    pending: Option<Command>,
    closed: bool,
}

struct CheckpointActor {
    seals: Receiver<Seal>,
    last: Vec<Last>,
    closed: bool,
}

struct MaintActor {
    maintain: bool,
    next_maintenance: Instant,
    closed: bool,
}

struct FlushActor {
    flushes: Receiver<writer::Flush>,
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
    fn step(&mut self) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        // Amortize spawn_blocking round-trips under sustained load while
        // still yielding fairly across tenants every few milliseconds.
        let deadline = Instant::now() + Duration::from_millis(4);
        for _ in 0..16 {
            let written = self.writer.step(&self.incoming, &mut self.pending)?;
            if !written || (self.pending.is_none() && self.incoming.is_empty()) {
                return Ok(false);
            }
            if Instant::now() >= deadline {
                return Ok(true);
            }
        }
        Ok(self.pending.is_some() || !self.incoming.is_empty())
    }
}

impl CheckpointActor {
    fn step(&mut self, core: &Arc<Core>, maint_notify: &Notify) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        if let Ok(seal) = self.seals.try_recv() {
            maintenance::checkpoint_one(core, seal, &mut self.last)?;
            maint_notify.notify_one();
            return Ok(!self.seals.is_empty());
        }
        Ok(false)
    }
}

impl MaintActor {
    fn step(&mut self, core: &Arc<Core>) -> Result<bool> {
        if self.closed || !self.maintain || core.stopping.load(Relaxed) {
            return Ok(false);
        }
        if core.exporting.load(Acquire) {
            return Ok(false);
        }
        if let Some(group) = {
            let v = core.view.read();
            maintenance::next_group(&v.segments)
        } {
            maintenance::compact(core, &group, 0)?;
            return Ok(true);
        }
        if Instant::now() < self.next_maintenance {
            return Ok(false);
        }
        if (core.tiers.enabled() || !core.config.raw_retention.is_zero()) && rollup::advance(core) {
            return Ok(true);
        }
        self.next_maintenance = Instant::now() + Duration::from_millis(500);
        Ok(false)
    }
}

impl FlushActor {
    fn step(&mut self, core: &Arc<Core>) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        if let Ok(task) = self.flushes.try_recv() {
            writer::flush_one(core, task, &mut self.previous)?;
            return Ok(!self.flushes.is_empty());
        }
        Ok(false)
    }
}

impl Worker {
    pub(super) fn wake(&self) {
        self.write_notify.notify_one();
    }
    pub(super) fn stop(&self, core: &Arc<Core>) {
        {
            let mut guard = self.writer.lock();
            let a = &mut *guard;
            let mut finish = || -> Result<()> {
                while (a.pending.is_some() || !a.incoming.is_empty())
                    && core.failure.lock().is_none()
                {
                    a.writer.step(&a.incoming, &mut a.pending)?;
                }
                a.writer.sync()
            };
            if let Err(e) = finish() {
                core.fail(e);
            }
            a.closed = true;
        }
        self.write_notify.notify_one();
        // Wait for any in-flight background checkpoint, compaction, or fsync
        // to release its actor lock before Service::drop finishes.
        self.checkpoint.lock().closed = true;
        self.checkpoint_notify.notify_one();
        self.maint.lock().closed = true;
        self.maint_notify.notify_one();
        if let Some(flusher) = &self.flusher {
            flusher.lock().closed = true;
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
                flushes: frx,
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
            last.clone(),
            writer::NotifySender::with_notify(seal_tx, checkpoint_notify.clone()),
            periodic,
        );
        let writer_actor = Arc::new(Mutex::new(WriteActor {
            writer,
            incoming,
            pending: None,
            closed: false,
        }));
        let checkpoint_actor = Arc::new(Mutex::new(CheckpointActor {
            seals,
            last,
            closed: false,
        }));
        let maint_actor = Arc::new(Mutex::new(MaintActor {
            maintain,
            next_maintenance: Instant::now(),
            closed: false,
        }));

        // 1. Event-driven writer task (0 idle OS threads).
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
                    let Some(core) = reference.upgrade() else {
                        break;
                    };
                    if core.stopping.load(Relaxed) {
                        break;
                    }
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        actor.lock().step()
                    })
                    .await
                    {
                        Ok(Ok(next)) => more = next,
                        Ok(Err(e)) => {
                            core.fail(e);
                            break;
                        }
                        Err(e) => {
                            core.fail(e.into());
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
                    let Some(core) = reference.upgrade() else {
                        break;
                    };
                    let job = core.clone();
                    let next_maint = maint_wake.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        actor.lock().step(&job, &next_maint)
                    })
                    .await
                    {
                        Ok(Ok(next)) => more = next,
                        Ok(Err(e)) => {
                            core.fail(e);
                            break;
                        }
                        Err(e) => {
                            core.fail(e.into());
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
                    let Some(core) = reference.upgrade() else {
                        break;
                    };
                    if core.stopping.load(Relaxed) {
                        break;
                    }
                    let job = core.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        actor.lock().step(&job)
                    })
                    .await
                    {
                        Ok(Ok(next)) => more = next,
                        Ok(Err(e)) => {
                            core.fail(e);
                            break;
                        }
                        Err(e) => {
                            core.fail(e.into());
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
                    let Some(core) = reference.upgrade() else {
                        break;
                    };
                    let job = core.clone();
                    match tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        actor.lock().step(&job)
                    })
                    .await
                    {
                        Ok(Ok(next)) => more = next,
                        Ok(Err(e)) => {
                            core.fail(e);
                            break;
                        }
                        Err(e) => {
                            core.fail(e.into());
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

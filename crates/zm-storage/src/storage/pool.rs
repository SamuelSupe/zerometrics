//! Bounded node-wide pool for standalone tenant actors with dedicated semaphores.
use super::*;
use crossbeam_channel::{Receiver, TryRecvError};
use tokio::sync::{Notify, Semaphore};

pub struct Pool {
    pages: Arc<segment::cache::Blocks>,
    writers: Arc<Semaphore>,
    flushes: Arc<Semaphore>,
    checkpoints: Arc<Semaphore>,
    maintenance: Arc<Semaphore>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Idle,
    More,
    Closed,
}

trait Actor: Send + 'static {
    fn is_closed(&self) -> bool;
    fn close(&mut self);
    fn step(&mut self, core: &Arc<Core>) -> Result<Step>;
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
    maint_notify: Arc<Notify>,
    closed: bool,
}
struct MaintActor {
    maintain: bool,
    next_maintenance: Instant,
    closed: bool,
}
pub(super) struct FlushActor {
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

impl Actor for WriteActor {
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn close(&mut self) {
        (self.closed, self.writer, self.incoming, self.pending) = (true, None, None, None);
    }
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        if core.stopping.load(Acquire) {
            return Ok(Step::Closed);
        }
        if core.failure.lock().is_some() {
            self.close();
            return Ok(Step::Closed);
        }
        let (Some(w), Some(rx)) = (self.writer.as_mut(), self.incoming.as_ref()) else {
            return Ok(Step::Closed);
        };
        let deadline = Instant::now() + Duration::from_millis(4);
        for _ in 0..16 {
            let written = w.step(rx, &mut self.pending)?;
            if core.failure.lock().is_some() {
                self.close();
                return Ok(Step::Closed);
            }
            if !written || (self.pending.is_none() && rx.is_empty()) {
                return Ok(Step::Idle);
            }
            if Instant::now() >= deadline {
                return Ok(Step::More);
            }
        }
        Ok(if self.pending.is_some() || !rx.is_empty() {
            Step::More
        } else {
            Step::Idle
        })
    }
}

fn recv_step<T>(
    rx: &Option<Receiver<T>>,
    mut on_item: impl FnMut(T) -> Result<()>,
) -> Result<Step> {
    let Some(rx) = rx.as_ref() else {
        return Ok(Step::Closed);
    };
    match rx.try_recv() {
        Ok(item) => {
            on_item(item)?;
            Ok(Step::More)
        }
        Err(TryRecvError::Empty) => Ok(Step::Idle),
        Err(TryRecvError::Disconnected) => Ok(Step::Closed),
    }
}

impl Actor for CheckpointActor {
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn close(&mut self) {
        (self.closed, self.seals) = (true, None);
    }
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        let step = recv_step(&self.seals, |s| {
            maintenance::checkpoint_one(core, s, &mut self.last)?;
            self.maint_notify.notify_one();
            Ok(())
        });
        if matches!(step, Ok(Step::Closed) | Err(_)) {
            self.close();
        }
        step
    }
}

impl Actor for MaintActor {
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn close(&mut self) {
        self.closed = true;
    }
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        if core.stopping.load(Acquire) {
            return Ok(Step::Closed);
        }
        if !self.maintain || core.exporting.load(Acquire) {
            return Ok(Step::Idle);
        }
        let group = {
            let state = core.view.read();
            maintenance::next_group_for(core, &state)
        };
        if let Some(group) = group {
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

impl Actor for FlushActor {
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn close(&mut self) {
        (self.closed, self.flushes) = (true, None);
    }
    fn step(&mut self, core: &Arc<Core>) -> Result<Step> {
        let step = recv_step(&self.flushes, |t| {
            writer::flush_one(core, t, &mut self.previous)
        });
        if matches!(step, Ok(Step::Closed) | Err(_)) {
            self.close();
        }
        step
    }
}

fn spawn_actor<A: Actor>(
    actor: &Arc<Mutex<A>>,
    core: &Arc<Core>,
    wake: Arc<Notify>,
    sem: Arc<Semaphore>,
    poll: Option<Duration>,
    mut more: bool,
) {
    let (weak, reference) = (Arc::downgrade(actor), Arc::downgrade(core));
    tokio::spawn(async move {
        loop {
            if !more {
                match poll {
                    Some(d) => {
                        let _ = tokio::time::timeout(d, wake.notified()).await;
                    }
                    None => wake.notified().await,
                }
            }
            let Ok(permit) = sem.clone().acquire_owned().await else {
                break;
            };
            let Some(actor) = weak.upgrade() else { break };
            let core_ref = reference.clone();
            match tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut g = actor.lock();
                if g.is_closed() {
                    g.close();
                    return Step::Closed;
                }
                let Some(core) = core_ref.upgrade() else {
                    g.close();
                    return Step::Closed;
                };
                let out = g.step(&core).unwrap_or_else(|e| {
                    g.close();
                    core.fail(e);
                    Step::Closed
                });
                drop(core);
                out
            })
            .await
            {
                Ok(Step::More) => more = true,
                Ok(Step::Idle) => more = false,
                Ok(Step::Closed) => break,
                Err(e) => {
                    if let Some(a) = weak.upgrade() {
                        a.lock().close();
                    }
                    if let Some(c) = reference.upgrade() {
                        c.fail(e.into());
                    }
                    break;
                }
            }
        }
    });
}

impl Worker {
    pub(super) fn wake(&self) {
        self.write_notify.notify_one();
    }
    pub(super) fn stop(&self, core: &Arc<Core>) {
        {
            let mut g = self.writer.lock();
            let a = &mut *g;
            if let (Some(w), Some(rx)) = (a.writer.as_mut(), a.incoming.as_ref())
                && core.failure.lock().is_none()
            {
                let res = (|| -> Result<()> {
                    while (a.pending.is_some() || !rx.is_empty()) && core.failure.lock().is_none() {
                        w.step(rx, &mut a.pending)?;
                    }
                    if core.failure.lock().is_none() {
                        w.sync()?;
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    core.fail(e);
                }
            }
            a.close();
        }
        self.checkpoint.lock().close();
        self.maint.lock().close();
        if let Some(f) = &self.flusher {
            f.lock().close();
        }
        for n in [
            &self.write_notify,
            &self.checkpoint_notify,
            &self.maint_notify,
        ]
        .into_iter()
        .chain(self.flush_notify.iter())
        {
            n.notify_one();
        }
    }
}

impl Pool {
    pub fn new(cfg: &Config) -> Self {
        let (w, m) = (
            cfg.query_concurrency.clamp(4, 16),
            cfg.query_concurrency.clamp(2, 8),
        );
        Self {
            pages: Arc::new(segment::cache::Blocks::new(cfg.query_block_cache_mib)),
            writers: Arc::new(Semaphore::new(w)),
            flushes: Arc::new(Semaphore::new(w)),
            checkpoints: Arc::new(Semaphore::new(m)),
            maintenance: Arc::new(Semaphore::new(m)),
        }
    }
    pub fn open(&self, cfg: Config, maintain: bool) -> Result<Database> {
        let (start, tick) = (
            Instant::now(),
            cfg.flush_interval.min(Duration::from_millis(250)),
        );
        let Loaded {
            core,
            wal,
            defs,
            active,
            last,
            latest_summary,
        } = Database::load(cfg, Some((self.pages.clone(), false)))?;
        let ((tx, incoming), (seal_tx, seals)) = (bounded(1024), bounded(2));
        let (wn, cn, mn) = (
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        );
        let (periodic, flusher, flush_notify) = if core.config.wal == crate::config::WalMode::Async
        {
            let ((ftx, frx), n) = (bounded(1), Arc::new(Notify::new()));
            let a = Arc::new(Mutex::new(FlushActor {
                flushes: Some(frx),
                previous: Instant::now(),
                closed: false,
            }));
            (
                Some(writer::NotifySender::with_notify(ftx, n.clone())),
                Some(a),
                Some(n),
            )
        } else {
            (None, None, None)
        };
        let w = Writer::new(
            core.clone(),
            wal,
            defs,
            active,
            last,
            writer::NotifySender::with_notify(seal_tx, cn.clone()),
            Some(writer::MergeWake::Notify(mn.clone())),
            periodic,
        );
        let wa = Arc::new(Mutex::new(WriteActor {
            writer: Some(w),
            incoming: Some(incoming),
            pending: None,
            closed: false,
        }));
        let ca = Arc::new(Mutex::new(CheckpointActor {
            seals: Some(seals),
            last: latest_summary,
            maint_notify: mn.clone(),
            closed: false,
        }));
        let ma = Arc::new(Mutex::new(MaintActor {
            maintain,
            next_maintenance: Instant::now(),
            closed: false,
        }));
        spawn_actor(
            &wa,
            &core,
            wn.clone(),
            self.writers.clone(),
            Some(tick),
            true,
        );
        spawn_actor(
            &ca,
            &core,
            cn.clone(),
            self.checkpoints.clone(),
            None,
            false,
        );
        if maintain {
            spawn_actor(
                &ma,
                &core,
                mn.clone(),
                self.maintenance.clone(),
                Some(Duration::from_millis(500)),
                true,
            );
        }
        if let (Some(a), Some(n)) = (&flusher, &flush_notify) {
            spawn_actor(a, &core, n.clone(), self.flushes.clone(), None, false);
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
                    writer: wa,
                    checkpoint: ca,
                    maint: ma,
                    flusher,
                    write_notify: wn,
                    checkpoint_notify: cn,
                    maint_notify: mn,
                    flush_notify,
                }),
            }),
        })
    }
}

#[cfg(test)]
impl Worker {
    pub(super) fn lock_flusher(&self) -> Option<parking_lot::MutexGuard<'_, FlushActor>> {
        self.flusher.as_ref().map(|f| f.lock())
    }
    pub(super) fn actor_closed_states(&self) -> (bool, bool, bool) {
        let w = {
            let g = self.writer.lock();
            g.closed && g.writer.is_none() && g.incoming.is_none() && g.pending.is_none()
        };
        let c = {
            let g = self.checkpoint.lock();
            g.closed && g.seals.is_none()
        };
        let f = self.flusher.as_ref().is_none_or(|f| {
            let g = f.lock();
            g.closed && g.flushes.is_none()
        });
        (w, c, f)
    }
}

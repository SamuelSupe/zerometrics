//! The WAL owner accepts adjacent, signed route revisions on the same
//! listener. Old data must survive a crash anywhere in this interval.
use super::*;

impl Handle {
    pub(in crate::cluster) async fn route(&self, next: Option<Arc<Deployment>>) -> Result<()> {
        self.transition(Job::Routing(next)).await
    }
    pub(in crate::cluster) async fn vacate(&self) -> Result<()> {
        self.transition(Job::Vacate).await
    }
    async fn transition(&self, job: Job) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        let until = Instant::now() + Duration::from_secs(30);
        self.tx
            .try_send(Request {
                job,
                queued: Tick::now(),
                until,
                reply,
                _permit: None,
            })
            .map_err(|_| anyhow::anyhow!("volume queue full"))?;
        let result = timeout_at(until, rx).await??.map_err(anyhow::Error::msg)?;
        ensure!(matches!(result, Reply::Done), "route change deferred");
        Ok(())
    }
}

impl Volume {
    pub(super) fn window(&self, revision: u64) -> Option<&Route> {
        if self.route.revision() == revision {
            return Some(&self.route);
        }
        self.previous
            .as_ref()
            .filter(|route| route.revision() == revision)
    }
    pub(super) fn rotate(&mut self, next: Option<Arc<Deployment>>) -> Result<Reply> {
        if let Some(cfg) = next {
            if cfg.digest == self.cfg.digest {
                return Ok(Reply::Done);
            }
            ensure!(
                self.previous.is_none()
                    && self.capture.is_none()
                    && self.cells.iter().all(|c| c.repairing.is_none()),
                "finish the previous route, backup or repair first"
            );
            ensure!(
                cfg.generation == self.cfg.generation + 1
                    && cfg.parent_digest == super::super::snapshot::name(&self.cfg.digest)
                    && cfg.layout() == self.cfg.layout(),
                "invalid live route parent"
            );
            let route = cfg.route()?;
            // active.yaml was fsynced before this command. A replay can
            // advance either the old guard or the old route independently.
            self.wal.guard(&cfg)?;
            self.wal.route(&route)?;
            self.cfg = cfg;
            self.previous = Some(std::mem::replace(&mut self.route, route));
            self.retiring.clear();
            for c in &mut self.cells {
                c.handoff_verified = None;
            }
        } else {
            self.previous = None;
            self.schedule_retirement();
        }
        self.report()?;
        Ok(Reply::Done)
    }
    pub(super) fn schedule_retirement(&mut self) {
        if self.route.pending.is_none() {
            self.retiring = self
                .cells
                .iter()
                .filter_map(|c| {
                    let s = c.machine.shard;
                    (!self.owner(s, self.route.revision()) && !c.machine.live.is_empty())
                        .then_some(s)
                })
                .collect();
        }
    }
    pub(super) fn retire_one(&mut self) -> Result<()> {
        let Some(s) = self.retiring.pop_front() else {
            return Ok(());
        };
        let c = &self.cells[s as usize];
        if self.previous.is_some() || self.owner(s, self.route.revision()) {
            return Ok(());
        }
        if c.busy()
            || c.damaged
            || self
                .handle
                .view
                .leases
                .lock()
                .values()
                .any(|l| l.ticket.shard == s && l.valid())
        {
            self.retiring.push_back(s);
            return Ok(());
        }
        self.retire(s)?;
        Ok(())
    }
}

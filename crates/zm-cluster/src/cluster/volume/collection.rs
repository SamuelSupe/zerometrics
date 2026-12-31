//! Replace and retire move the old object inventory into a durable deletion
//! queue in the same local transaction that publishes the new checkpoint.
//! Remote I/O runs outside the writer. Deletion and confirmation are replayable.
use super::*;
use crate::cluster::wire::Digest;
#[derive(Default)]
pub(super) struct Collection {
    in_flight: Option<Receiver<Vec<Digest>>>,
    after: Option<Digest>,
}
impl Volume {
    pub(super) fn collect_detached(&mut self) -> Result<()> {
        if let Some(rx) = &self.collection.in_flight {
            match rx.try_recv() {
                Ok(done) if !done.is_empty() => self.wal.forget(&done)?,
                Err(crossbeam_channel::TryRecvError::Empty) => return Ok(()),
                _ => {}
            }
            self.collection.in_flight = None;
        }
        let grace = self.cfg.platform.node_resources.gc_grace.as_millis() as i64;
        let now = crate::cluster::wall_ms();
        let mut work = vec![];
        let pending = self.wal.retired.lock();
        let start = self
            .collection
            .after
            .take()
            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        for (i, (&hash, (at, r))) in pending
            .range((start, std::ops::Bound::Unbounded))
            .enumerate()
        {
            if i == 128 || work.len() == 16 {
                break;
            }
            self.collection.after = Some(hash);
            if at.saturating_add(grace) > now {
                continue;
            }
            let id = &r.header.identity;
            let Some(c) = self.cells.get(id.shard as usize) else {
                continue;
            };
            if c.damaged || c.repairing.is_some() {
                continue;
            }
            let Ok(cfg) = c.machine.engine(id.tenant) else {
                continue;
            };
            if let Some(binding) = cfg.archive {
                work.push((binding, r.clone()));
            }
        }
        drop(pending);
        if !work.is_empty() {
            let (tx, rx) = crossbeam_channel::bounded(1);
            self.collection.in_flight = Some(rx);
            tokio::spawn(async move {
                let mut done = vec![];
                for (b, r) in work {
                    if matches!(
                        tokio::time::timeout(Duration::from_secs(15), b.collect_detached(&r)).await,
                        Ok(Ok(true))
                    ) {
                        done.push(r.digest);
                    }
                }
                let _ = tx.send(done);
            });
        }
        Ok(())
    }
}

//! Replicated write gateway with dual-ring quorum confirmation, spare handoff, and async ingress buffer.
use super::wire::{Call, Chunk, Id, Meta, Reply, STALE_WRITE, Write};
use super::{Gateway, config::NodeId, indexed, routing, rpc::Metrics};
use crate::model::Batch;
use crate::storage::{Outcome, Stats, WriteError};
use anyhow::{Result, bail, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::{OwnedRwLockReadGuard, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep, timeout_at};

const JOBS: u32 = 1024;

pub(in crate::cluster) struct Buffer {
    slots: Arc<Semaphore>,
    workers: Arc<Semaphore>,
    delivery: Arc<Semaphore>,
    bytes: u32,
}
impl Buffer {
    pub(in crate::cluster) fn new(cap: usize) -> Self {
        let bytes = (cap / 2).clamp(1, u32::MAX as usize) as u32;
        Self {
            slots: Arc::new(Semaphore::new(JOBS as usize)),
            workers: Arc::new(Semaphore::new(128)),
            delivery: Arc::new(Semaphore::new(bytes as usize)),
            bytes,
        }
    }
    async fn reserve(&self, cost: u32, until: Instant) -> Result<Reservation, WriteError> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| WriteError::Busy)?;
        let req = self
            .delivery
            .clone()
            .acquire_many_owned(self.bytes.min(cost));
        let delivery = timeout_at(until, req)
            .await
            .map_err(|_| WriteError::Busy)?
            .expect("delivery open");
        Ok(Reservation(slot, delivery))
    }
    async fn worker(&self) -> OwnedSemaphorePermit {
        self.workers
            .clone()
            .acquire_owned()
            .await
            .expect("workers open")
    }
    pub(in crate::cluster) async fn drain(&self) {
        let _ = self.slots.acquire_many(JOBS).await.expect("queue open");
    }
}

#[allow(dead_code)]
struct Reservation(OwnedSemaphorePermit, OwnedSemaphorePermit);
impl Reservation {
    fn accept(self, m: Arc<Metrics>, samples: usize) -> Pending {
        let n = samples as u64;
        m.async_requests.fetch_add(1, Relaxed);
        m.async_accepted.fetch_add(n, Relaxed);
        m.async_pending_requests.fetch_add(1, Relaxed);
        m.async_pending.fetch_add(n, Relaxed);
        Pending(m, n, 0, self)
    }
}

#[allow(dead_code)]
struct Pending(Arc<Metrics>, u64, u64, Reservation);
impl Pending {
    fn record(&mut self, out: &Outcome) {
        self.2 = (out.inserted + out.duplicate) as u64;
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        let (m, applied) = (&self.0, self.2.min(self.1));
        if applied != self.1 {
            m.async_failed_requests.fetch_add(1, Relaxed);
            m.async_failed.fetch_add(self.1 - applied, Relaxed);
        }
        m.async_applied.fetch_add(applied, Relaxed);
        m.async_pending.fetch_sub(self.1, Relaxed);
        m.async_pending_requests.fetch_sub(1, Relaxed);
    }
}

type Chunks = Arc<Vec<Arc<Chunk>>>;
type AdmGuard = Arc<Option<OwnedRwLockReadGuard<()>>>;
struct Submission(Chunks, Option<Meta>, i64, Id, Instant, Instant, Arc<Queued>);

#[allow(dead_code)]
struct Queued(
    Arc<super::Client>,
    Arc<Stats>,
    usize,
    OwnedSemaphorePermit,
    AdmGuard,
);
impl Drop for Queued {
    fn drop(&mut self) {
        self.1.queued_bytes.fetch_sub(self.2, Relaxed);
    }
}

fn map_write_err(e: anyhow::Error, pfx: &str) -> WriteError {
    e.downcast::<WriteError>()
        .unwrap_or_else(|e| WriteError::Unavailable(format!("{pfx}{e}")))
}

impl Gateway {
    pub async fn submit(
        self: &Arc<Self>,
        batch: Batch,
        received: i64,
        release: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Outcome, WriteError> {
        let adm = Arc::new(
            self.client
                .net
                .admit(false)
                .await
                .map_err(|e| WriteError::Unavailable(e.to_string()))?,
        );
        let (bound, max_b) = (batch.journal_bound(), self.config.max_ingest_mib << 20);
        let cost = batch.byte_size().max(bound);
        if cost > max_b || bound > 256 << 20 || cost > u32::MAX as usize {
            return Err(WriteError::TooLarge);
        }
        let cap = self
            .ingest
            .clone()
            .try_acquire_many_owned(cost as u32)
            .map_err(|_| WriteError::Busy)?;
        self.stats.queued_bytes.fetch_add(cost, Relaxed);
        let permit = Arc::new(Queued(
            self.client.clone(),
            self.stats.clone(),
            cost,
            cap,
            adm.clone(),
        ));
        let (now, until, g) = (Instant::now(), self.client.deadline(), self.context.grant);
        let id = Id(
            u64::from_le_bytes(g.request[..8].try_into().unwrap()),
            u64::from_le_bytes(g.request[8..16].try_into().unwrap()),
        );
        let ha = self.context.record.tenant.ha.as_ref();
        let parts = routing::partition_for(
            g.tenant,
            g.dictionary,
            &batch,
            self.client.cfg().shard_count,
            id,
            max_b,
            ha,
        )
        .map_err(|_| WriteError::TooLarge)?;
        let original = Arc::new(parts.into_iter().map(Arc::new).collect());
        let (n, cutoff) = (
            batch.len(),
            received.saturating_sub(self.config.backfill_window.as_millis() as i64),
        );
        let defer = self.client.cfg().write_mode.asynchronous()
            && n != 0
            && batch.summaries.is_empty()
            && batch
                .points
                .iter()
                .all(|p| p.ts >= cutoff && batch.sample(p).detail.is_empty());
        let mut job = Submission(
            original,
            Some(batch.metadata.into_iter().collect()),
            received,
            id,
            now,
            until,
            permit,
        );
        if defer {
            let res = self.client.buffered.reserve(cost as u32, until).await?;
            let meta = job.1.take();
            self.client
                .metadata(g, meta.as_ref(), received, id, until)
                .await
                .map_err(|e| map_write_err(e, ""))?;
            if !self.client.ready_for_queue(until).await
                || !g.fresh(super::wall_ms())
                || Instant::now() >= until
            {
                return Err(WriteError::Unavailable(
                    "replica set or admission unavailable".into(),
                ));
            }
            let (mut pending, gw) = (res.accept(self.client.net.metrics.clone(), n), self.clone());
            tokio::spawn(async move {
                let _adm = adm;
                let work = async {
                    let _w = gw.client.buffered.worker().await;
                    gw.replicate(job).await
                };
                match timeout_at(until, work).await {
                    Ok(Ok(out)) => {
                        pending.record(&out);
                        if out.rejected != 0 {
                            tracing::warn!(tenant = %g.tenant, ?id, rejected = out.rejected, "queued samples rejected");
                        }
                    }
                    err => {
                        tracing::error!(tenant = %g.tenant, ?id, count = n, ?err, "async replication incomplete")
                    }
                }
                release.await;
                drop(pending);
            });
            return Ok(Outcome {
                inserted: n,
                floats: n,
                ..Default::default()
            });
        }
        let out = self.replicate(job).await?;
        release.await;
        if !self.client.witnessed() {
            return Err(WriteError::Unavailable(
                "lost deployment authority during commit".into(),
            ));
        }
        Ok(out)
    }

    async fn replicate(&self, job: Submission) -> Result<Outcome, WriteError> {
        let Submission(original, metadata, received, id, now, until, permit) = job;
        let (grant, cfg, parts) = (self.context.grant, self.client.cfg(), &*original);
        let use_ref = cfg.grouped_log && cfg.indexed_log;
        let compact: Vec<_> = original
            .iter()
            .map(|c| {
                use_ref
                    .then(|| self.client.labels.compact(c))
                    .flatten()
                    .map(Arc::new)
            })
            .collect();
        let apply = async {
            let (mut backoff, mut attempts) = (3u64, 0u32);
            let mut reason = String::from("insufficient replica acks");
            loop {
                ensure!(Instant::now() < until, "{reason}");
                let d = self
                    .client
                    .metadata(grant, metadata.as_ref(), received, id, until)
                    .await?;
                if parts.is_empty() {
                    return Ok::<_, anyhow::Error>(Outcome::default());
                }
                let (route, policy, epoch) = (&d.route, d.epoch(grant.tenant), d.route.revision());
                let (mut dest, mut backups) = (
                    BTreeMap::<NodeId, Vec<_>>::new(),
                    BTreeMap::<NodeId, Vec<_>>::new(),
                );
                for (idx, part) in parts.iter().enumerate() {
                    let chunk = compact[idx].as_ref().unwrap_or(part);
                    for owner in route.owners(chunk.shard) {
                        let hint = route.hint(chunk.shard, owner);
                        let handoff = hint.then(|| route.origins(chunk.shard));
                        let w = Write {
                            handoff,
                            grant,
                            chunk: Arc::clone(chunk),
                            received,
                            policy,
                            epoch,
                        };
                        (if hint { &mut backups } else { &mut dest })
                            .entry(owner)
                            .or_default()
                            .push((idx, w));
                    }
                }
                let mut tasks = FuturesUnordered::new();
                let send = |node, items| {
                    let (net, held, orig) =
                        (self.client.net.clone(), permit.clone(), original.clone());
                    tokio::spawn(async move {
                        let r = deliver(net, node, items, &orig, until).await;
                        drop(held);
                        (node, r)
                    })
                };
                for (node, items) in dest {
                    tasks.push(send(node, items));
                }
                let quarter = until.saturating_duration_since(Instant::now()) / 4;
                let fallback_at = Instant::now() + quarter.min(Duration::from_millis(250));
                let (mut votes, mut answers) = (vec![vec![]; parts.len()], vec![None; parts.len()]);
                let (mut left, mut stale, mut quota) = (parts.len(), false, false);
                loop {
                    let item = if backups.is_empty() {
                        tasks.next().await
                    } else {
                        timeout_at(fallback_at, tasks.next()).await.unwrap_or(None)
                    };
                    let Some(item) = item else {
                        if backups.is_empty() || quota {
                            break;
                        }
                        for (node, mut items) in std::mem::take(&mut backups) {
                            items.retain(|(i, w)| {
                                answers[*i].is_none() && {
                                    let seen = |id: &NodeId| votes[*i].iter().any(|(v, _)| v == id);
                                    route.ranges(w.chunk.shard).any(|r| {
                                        r.spares.iter().any(|s| {
                                            s.node == node
                                                && (s.replaces.iter().any(|id| !seen(id))
                                                    || r.owners.iter().all(seen))
                                        })
                                    })
                                }
                            });
                            if !items.is_empty() {
                                self.metrics()
                                    .handoff_sent
                                    .fetch_add(items.len() as u64, Relaxed);
                                tasks.push(send(node, items));
                            }
                        }
                        continue;
                    };
                    let (node, replies) = item?;
                    let Ok(replies) = replies else {
                        reason = replies.unwrap_err().to_string();
                        continue;
                    };
                    let need = cfg.write_mode.acks();
                    for (idx, reply) in replies {
                        if answers[idx].is_some() {
                            continue;
                        }
                        match reply {
                            Reply::Written(out) => {
                                votes[idx].push((node, out));
                                if let Some(best) =
                                    confirmed(&votes[idx], route, parts[idx].shard, need)
                                {
                                    answers[idx] = Some(best);
                                    left -= 1;
                                }
                            }
                            Reply::Quota => quota = true,
                            Reply::Error(e) => {
                                stale |= e == STALE_WRITE;
                                reason = e;
                            }
                            _ => reason = "invalid storage ack".into(),
                        }
                    }
                    if left == 0 {
                        let mut tot = Outcome::default();
                        for o in answers.into_iter().flatten() {
                            (tot.inserted, tot.duplicate, tot.rejected) = (
                                tot.inserted + o.inserted,
                                tot.duplicate + o.duplicate,
                                tot.rejected + o.rejected,
                            );
                            (tot.floats, tot.histograms, tot.late) = (
                                tot.floats + o.floats,
                                tot.histograms + o.histograms,
                                tot.late + o.late,
                            );
                            tot.first_error = tot.first_error.or(o.first_error);
                        }
                        return Ok(tot);
                    }
                }
                if quota {
                    return Err(WriteError::Quota.into());
                }
                attempts += 1;
                let async_ok = cfg.write_mode.asynchronous() && grant.fresh(super::wall_ms());
                ensure!(
                    stale || route.pending.is_some() || attempts < 4 || async_ok,
                    "{reason}"
                );
                sleep(Duration::from_millis(backoff + (id.1 % 4))).await;
                backoff = (backoff * 2).min(100);
            }
        };
        let to = |_| {
            WriteError::Unavailable(
                "commit deadline, result uncertain; retry original batch".into(),
            )
        };
        let out = timeout_at(until, apply)
            .await
            .map_err(to)?
            .map_err(|e| map_write_err(e, "result uncertain: "))?;
        let (st, m) = (&self.stats, &self.client.net.metrics);
        st.written.fetch_add(out.inserted as u64, Relaxed);
        st.duplicates.fetch_add(out.duplicate as u64, Relaxed);
        st.rejected.fetch_add(out.rejected as u64, Relaxed);
        st.late.fetch_add(out.late as u64, Relaxed);
        m.commit_ns
            .fetch_add(now.elapsed().as_nanos() as u64, Relaxed);
        m.commits.fetch_add(1, Relaxed);
        Ok(out)
    }
}

pub(crate) fn confirmed(
    votes: &[(NodeId, Outcome)],
    route: &super::ring::Route,
    slot: u32,
    need: usize,
) -> Option<Outcome> {
    votes.iter().find_map(|(_, c)| {
        let agrees = |node| {
            votes.iter().any(|(v, o)| {
                *v == node
                    && o.rejection_order == c.rejection_order
                    && o.rejected == c.rejected
                    && o.inserted + o.duplicate == c.inserted + c.duplicate
            })
        };
        route
            .ranges(slot)
            .all(|r| r.votes(agrees) >= need)
            .then(|| c.clone())
    })
}

async fn call_batch(
    net: &super::Network,
    node: NodeId,
    call: &Call,
    n: usize,
    until: Instant,
    tag: &str,
) -> Result<Vec<Reply>> {
    let Reply::Batch(replies) = net.call(node, call, until).await? else {
        bail!("unexpected {tag}")
    };
    ensure!(replies.len() == n, "incomplete {tag}");
    Ok(replies)
}

async fn deliver(
    net: Arc<super::Network>,
    node: NodeId,
    items: Vec<(usize, Write)>,
    original: &[Arc<Chunk>],
    until: Instant,
) -> Result<Vec<(usize, Reply)>> {
    let (mut out, mut iter) = (
        Vec::with_capacity(items.len()),
        items.into_iter().peekable(),
    );
    while iter.peek().is_some() {
        let (mut jobs, mut ids, mut bytes) = (vec![], vec![], 0);
        while let Some((i, w)) = iter.next_if(|(i, _)| {
            let cost = original[*i].payload.len() + 256;
            jobs.is_empty() || (bytes + cost <= 8 << 20 && jobs.len() < 4096)
        }) {
            bytes += original[i].payload.len() + 256;
            ids.push(i);
            jobs.push(w);
        }
        let call = Call::WriteBatch(jobs);
        let mut replies = call_batch(&net, node, &call, ids.len(), until, "batch response").await?;
        let Call::WriteBatch(jobs) = call else {
            unreachable!()
        };
        let (mut retry, mut idxs) = (vec![], vec![]);
        for (i, mut job) in jobs.into_iter().enumerate() {
            let miss = matches!(&replies[i], Reply::Error(s) if s == indexed::MISS);
            if miss && indexed::referenced(&job.chunk) {
                job.chunk = Arc::clone(&original[ids[i]]);
                retry.push(job);
                idxs.push(i);
            }
        }
        if !retry.is_empty() {
            let full = call_batch(
                &net,
                node,
                &Call::WriteBatch(retry),
                idxs.len(),
                until,
                "label retry",
            )
            .await?;
            idxs.into_iter().zip(full).for_each(|(i, r)| replies[i] = r);
        }
        out.extend(ids.into_iter().zip(replies));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ring::{Range, Ring, Route, Spare, Transition};
    use std::collections::BTreeSet;

    fn ok_outcome(inserted: usize, rejected: usize) -> Outcome {
        Outcome {
            inserted,
            rejected,
            ..Default::default()
        }
    }

    #[test]
    fn confirmed_requires_agreement_across_dual_rings_and_spares() {
        let old_ring = Ring {
            version: 1,
            slots: 4,
            ranges: vec![Range {
                start: 0,
                end: 4,
                owners: vec![1, 2, 3],
                spares: vec![Spare {
                    node: 4,
                    replaces: vec![1],
                }],
            }],
            active: BTreeSet::from([1, 2, 3, 4]),
        };
        let steady = Route {
            ring: old_ring.clone(),
            pending: None,
        };
        let split = vec![(1, ok_outcome(5, 0)), (2, ok_outcome(4, 1))];
        assert!(confirmed(&split, &steady, 0, 2).is_none());
        let retry_match = vec![
            (1, ok_outcome(5, 0)),
            (
                2,
                Outcome {
                    inserted: 2,
                    duplicate: 3,
                    ..Default::default()
                },
            ),
        ];
        assert!(confirmed(&retry_match, &steady, 0, 2).is_some());
        let handoff_ok = vec![
            (2, ok_outcome(5, 0)),
            (3, ok_outcome(5, 0)),
            (4, ok_outcome(5, 0)),
        ];
        assert!(confirmed(&handoff_ok, &steady, 0, 3).is_some());
        let dual = Route {
            ring: old_ring,
            pending: Some(Transition {
                id: "move".into(),
                next: Ring {
                    version: 2,
                    slots: 4,
                    ranges: vec![Range {
                        start: 0,
                        end: 4,
                        owners: vec![2, 5, 6],
                        spares: vec![],
                    }],
                    active: BTreeSet::from([2, 5, 6]),
                },
            }),
        };
        let only_old = vec![(1, ok_outcome(5, 0)), (2, ok_outcome(5, 0))];
        assert!(confirmed(&only_old, &dual, 0, 2).is_none());
        let both = vec![
            (1, ok_outcome(5, 0)),
            (2, ok_outcome(5, 0)),
            (5, ok_outcome(5, 0)),
        ];
        assert!(confirmed(&both, &dual, 0, 2).is_some());
    }

    #[tokio::test]
    async fn saturated_delivery_backpressures_before_ack_and_releases_on_cancellation() {
        let queue = Buffer::new(100);
        let metrics = Arc::new(Metrics::default());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut first = queue
            .reserve(45, deadline)
            .await
            .unwrap()
            .accept(metrics.clone(), 7);
        let second = queue.reserve(10, deadline);
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(matches!(
            queue.reserve(6, Instant::now()).await,
            Err(WriteError::Busy)
        ));
        assert_eq!(metrics.async_accepted.load(Relaxed), 7);
        first.record(&Outcome {
            inserted: 6,
            duplicate: 1,
            ..Outcome::default()
        });
        drop(first);
        let accepted = second.await.unwrap().accept(metrics.clone(), 3);
        assert_eq!(metrics.async_pending.load(Relaxed), 3);
        drop(accepted);
        let big = queue.reserve(100, deadline).await.unwrap();
        drop(big);
        timeout_at(deadline, queue.drain()).await.unwrap();
        assert_eq!(metrics.async_applied.load(Relaxed), 7);
        assert_eq!(metrics.async_failed.load(Relaxed), 3);
        assert_eq!(metrics.async_failed_requests.load(Relaxed), 1);
        assert_eq!(metrics.async_pending.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn concurrent_async_buffer_respects_caps_and_drains_without_leaks() {
        let queue = Arc::new(Buffer::new(200));
        let metrics = Arc::new(Metrics::default());
        let mut tasks = Vec::new();
        for i in 0..32u64 {
            let (q, m) = (queue.clone(), metrics.clone());
            tasks.push(tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(2);
                let mut pending = q.reserve(25, deadline).await.unwrap().accept(m, 4);
                let _worker = q.worker().await;
                tokio::task::yield_now().await;
                if i % 4 != 0 {
                    pending.record(&Outcome {
                        inserted: 3,
                        duplicate: 1,
                        ..Outcome::default()
                    });
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        queue.drain().await;
        assert_eq!(metrics.async_pending.load(Relaxed), 0);
        assert_eq!(metrics.async_pending_requests.load(Relaxed), 0);
        assert_eq!(metrics.async_accepted.load(Relaxed), 32 * 4);
        assert_eq!(metrics.async_applied.load(Relaxed), 24 * 4);
        assert_eq!(metrics.async_failed.load(Relaxed), 8 * 4);
        assert_eq!(metrics.async_failed_requests.load(Relaxed), 8);
    }
}

use super::{
    Gateway,
    config::NodeId,
    indexed::labels,
    routing,
    wire::{Call, Chunk, Id, Reply, STALE_WRITE, Write},
};
use crate::{
    model::Batch,
    storage::{Outcome, WriteError},
};
use anyhow::{Result, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::time::{Instant, sleep};
mod buffer;
pub(super) use buffer::Buffer;

struct Submission {
    original: Arc<Vec<Chunk>>,
    // None once the write has passed admission and metadata publication.
    metadata: Option<super::wire::Meta>,
    received: i64,
    id: Id,
    now: Instant,
    until: Instant,
    permit: Arc<Queued>,
}

impl Gateway {
    pub async fn submit(
        self: &Arc<Self>,
        batch: Batch,
        received: i64,
        release: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Outcome, WriteError> {
        let admission = Arc::new(
            self.client
                .net
                .admit(false)
                .await
                .map_err(|e| WriteError::Unavailable(e.to_string()))?,
        );
        let bound = batch.journal_bound();
        let cost = batch.byte_size().max(bound);
        if cost > self.config.max_ingest_mib << 20 || bound > 256 << 20 || cost > u32::MAX as usize
        {
            return Err(WriteError::TooLarge);
        }
        let permit = self
            .ingest
            .clone()
            .try_acquire_many_owned(cost as u32)
            .map_err(|_| WriteError::Busy)?;
        self.stats.queued_bytes.fetch_add(cost, Relaxed);
        let permit = Arc::new(Queued {
            stats: self.stats.clone(),
            cost,
            _capacity: permit,
            _admission: admission.clone(),
            _generation: self.client.clone(),
        });
        let now = Instant::now();
        let until = self.client.deadline();
        let grant = self.context.grant;
        let id = Id(
            u64::from_le_bytes([
                grant.request[0],
                grant.request[1],
                grant.request[2],
                grant.request[3],
                grant.request[4],
                grant.request[5],
                grant.request[6],
                grant.request[7],
            ]),
            u64::from_le_bytes([
                grant.request[8],
                grant.request[9],
                grant.request[10],
                grant.request[11],
                grant.request[12],
                grant.request[13],
                grant.request[14],
                grant.request[15],
            ]),
        );
        let parts = routing::partition_for(
            grant.tenant,
            grant.dictionary,
            &batch,
            self.client.cfg().shard_count,
            id,
            self.config.max_ingest_mib << 20,
            self.context.record.tenant.ha.as_ref(),
        )
        .map_err(|_| WriteError::TooLarge)?;
        let n = batch.len();
        let cutoff = received.saturating_sub(self.config.backfill_window.as_millis() as i64);
        // Keep per-point responses for stateful OTLP,
        // histograms, summaries and partial/out-of-window submissions. Their
        // replica commits still use the deployment's asynchronous WAL.
        let defer = self.client.cfg().write_mode.asynchronous()
            && n != 0
            && batch.summaries.is_empty()
            && batch
                .points
                .iter()
                .all(|p| p.ts >= cutoff && batch.sample(p).detail.is_empty());
        let mut job = Submission {
            original: Arc::new(parts),
            metadata: Some(batch.metadata.into_iter().collect()),
            received,
            id,
            now,
            until,
            permit,
        };
        if defer {
            let reservation = self.client.buffered.reserve(cost as u32, until).await?;
            // Remote Write v2 often carries metadata even for plain float
            // series. Replicate metadata before admission, and don't
            // replay an old description when a queued job is retried.
            // Check the current write fence even on metadata-free requests.
            // Obtaining queue space can overlap a backup or tenant change.
            let metadata = job.metadata.take();
            self.client
                .metadata(grant, metadata.as_ref(), received, id, until)
                .await
                .map_err(|e| {
                    e.downcast::<WriteError>()
                        .unwrap_or_else(|e| WriteError::Unavailable(e.to_string()))
                })?;
            // A queued request can outlive a health observation or grant.
            if !self.client.ready_for_queue(until).await
                || !grant.fresh(super::wall_ms())
                || Instant::now() >= until
            {
                return Err(WriteError::Unavailable(
                    "replica set or admission unavailable".into(),
                ));
            }
            let mut pending = reservation.accept(self.client.net.metrics.clone(), n);
            let gateway = self.clone();
            tokio::spawn(async move {
                let _admission = admission;
                let result = tokio::time::timeout_at(until, async {
                    let _worker = gateway.client.buffered.worker().await;
                    gateway.replicate(job).await
                })
                .await;
                match result {
                    Ok(Ok(out)) => {
                        pending.record(&out);
                        if out.rejected != 0 {
                            tracing::warn!(tenant=%grant.tenant,?id,rejected=out.rejected,
                                reason=?out.first_error,"queued samples rejected by storage");
                        }
                    }
                    err => tracing::error!(tenant=%grant.tenant,?id,count=n,?err,
                        "asynchronous replication incomplete, result uncertain"),
                }
                release.await;
                drop(pending);
            });
            // Remote Write v2 reports the number accepted at the receiver.
            // The storage counters advance separately, after RF3 application.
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
        let Submission {
            original,
            metadata,
            received,
            id,
            now,
            until,
            permit,
        } = job;
        let grant = self.context.grant;
        let cfg = self.client.cfg();
        let compact: Vec<_> = original
            .iter()
            .map(|chunk| {
                if cfg.grouped_log && cfg.indexed_log {
                    self.client.labels.compact(chunk)
                } else {
                    None
                }
            })
            .collect();
        let parts = &*original;
        let apply = async {
            let mut backoff = 3;
            let mut reason = String::from("insufficient replica acknowledgements");
            let mut attempts = 0;
            loop {
                ensure!(Instant::now() < until, "{reason}");
                let d = self
                    .client
                    .metadata(grant, metadata.as_ref(), received, id, until)
                    .await?;
                if parts.is_empty() {
                    return Ok::<_, anyhow::Error>(Outcome::default());
                }
                let route = &d.route;
                let mut dest = BTreeMap::<NodeId, Vec<(usize, Write)>>::new();
                let mut backups = BTreeMap::<NodeId, Vec<(usize, Write)>>::new();
                for (index, part) in parts.iter().enumerate() {
                    let chunk = compact[index].as_ref().unwrap_or(part);
                    for owner in route.owners(chunk.shard) {
                        let hint = route.hint(chunk.shard, owner);
                        let group = if hint { &mut backups } else { &mut dest };
                        group.entry(owner).or_default().push((
                            index,
                            Write {
                                handoff: hint.then(|| route.origins(chunk.shard)),
                                grant,
                                chunk: chunk.clone(),
                                received,
                                policy: d.epoch(grant.tenant),
                                epoch: route.revision(),
                            },
                        ));
                    }
                }
                // A detached third send retains its byte reservation. Returning
                // W acknowledgements must not cancel the remaining delivery.
                let mut tasks = FuturesUnordered::new();
                let send = |node, items: Vec<(usize, Write)>| {
                    let net = self.client.net.clone();
                    let held = permit.clone();
                    let original = original.clone();
                    tokio::spawn(async move {
                        let replies = deliver(net, node, items, &original, until).await;
                        drop(held);
                        (node, replies)
                    })
                };
                for (node, items) in dest {
                    tasks.push(send(node, items));
                }
                let fallback_at = Instant::now()
                    + (until.saturating_duration_since(Instant::now()) / 4)
                        .min(Duration::from_millis(250));
                let mut votes = vec![Vec::new(); parts.len()];
                let mut answers = vec![None; parts.len()];
                let mut left = parts.len();
                let mut stale = false;
                let mut quota = false;
                // Never send four copies on the healthy path. A black-holed
                // primary cannot spend the entire budget before handoff.
                loop {
                    let result = if backups.is_empty() {
                        tasks.next().await
                    } else {
                        tokio::time::timeout_at(fallback_at, tasks.next())
                            .await
                            .unwrap_or(None)
                    };
                    let Some(result) = result else {
                        if backups.is_empty() || quota {
                            break;
                        }
                        for (node, mut items) in std::mem::take(&mut backups) {
                            items.retain(|(index, w)| {
                                if answers[*index].is_some() {
                                    return false;
                                }
                                let seen = |id: &NodeId| votes[*index].iter().any(|(v, _)| v == id);
                                route.ranges(w.chunk.shard).any(|r| {
                                    r.spares.iter().any(|s| {
                                        s.node == node
                                            && (s.replaces.iter().any(|id| !seen(id))
                                                || r.owners.iter().all(seen))
                                    })
                                })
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
                    let (node, replies) = result?;
                    let replies = match replies {
                        Ok(v) => v,
                        Err(e) => {
                            reason = e.to_string();
                            continue;
                        }
                    };
                    for (index, reply) in replies {
                        if answers[index].is_some() {
                            continue;
                        }
                        match reply {
                            Reply::Written(out) => {
                                let slot = parts[index].shard;
                                votes[index].push((node, out));
                                if let Some(best) = confirmed(
                                    &votes[index],
                                    route,
                                    slot,
                                    self.client.cfg().write_mode.acks(),
                                ) {
                                    answers[index] = Some(best);
                                    left -= 1;
                                }
                            }
                            Reply::Quota => quota = true,
                            Reply::Error(e) => {
                                stale |= e == STALE_WRITE;
                                reason = e;
                            }
                            _ => reason = "invalid storage acknowledgement".into(),
                        }
                    }
                    if left == 0 {
                        let mut total = Outcome::default();
                        for out in answers.into_iter().flatten() {
                            total.inserted += out.inserted;
                            total.duplicate += out.duplicate;
                            total.rejected += out.rejected;
                            total.floats += out.floats;
                            total.histograms += out.histograms;
                            total.late += out.late;
                            if total.first_error.is_none() {
                                total.first_error = out.first_error;
                            }
                        }
                        return Ok(total);
                    }
                }
                if quota {
                    return Err(WriteError::Quota.into());
                }
                attempts += 1;
                ensure!(
                    stale
                        || route.pending.is_some()
                        || attempts < 4
                        || (cfg.write_mode.asynchronous() && grant.fresh(super::wall_ms())),
                    "{reason}"
                );
                sleep(Duration::from_millis(backoff + (id.1 % 4))).await;
                backoff = (backoff * 2).min(100);
            }
        };
        let out = tokio::time::timeout_at(until, apply)
            .await
            .map_err(|_| {
                WriteError::Unavailable(
                    "commit deadline, result uncertain; retry original batch".into(),
                )
            })?
            .map_err(|e| {
                e.downcast::<WriteError>()
                    .unwrap_or_else(|e| WriteError::Unavailable(format!("result uncertain: {e}")))
            })?;
        self.stats.written.fetch_add(out.inserted as u64, Relaxed);
        self.stats
            .duplicates
            .fetch_add(out.duplicate as u64, Relaxed);
        self.stats.rejected.fetch_add(out.rejected as u64, Relaxed);
        self.stats.late.fetch_add(out.late as u64, Relaxed);
        let metrics = &self.client.net.metrics;
        metrics
            .commit_ns
            .fetch_add(now.elapsed().as_nanos() as u64, Relaxed);
        metrics.commits.fetch_add(1, Relaxed);
        Ok(out)
    }
}
struct Queued {
    _generation: Arc<super::Client>,
    stats: Arc<crate::storage::Stats>,
    cost: usize,
    _capacity: tokio::sync::OwnedSemaphorePermit,
    // Detached sends must drain before a configuration or backup cut.
    _admission: Arc<Option<tokio::sync::OwnedRwLockReadGuard<()>>>,
}
impl Drop for Queued {
    fn drop(&mut self) {
        self.stats.queued_bytes.fetch_sub(self.cost, Relaxed);
    }
}

fn confirmed(
    votes: &[(NodeId, Outcome)],
    route: &super::ring::Route,
    slot: u32,
    need: usize,
) -> Option<Outcome> {
    for (_, candidate) in votes {
        let agrees = |node| {
            votes.iter().any(|(voter, o)| {
                *voter == node
                    && o.rejection_order == candidate.rejection_order
                    && o.rejected == candidate.rejected
                    && o.inserted + o.duplicate == candidate.inserted + candidate.duplicate
            })
        };
        if route.ranges(slot).all(|r| r.votes(agrees) >= need) {
            return Some(candidate.clone());
        }
    }
    None
}
async fn deliver(
    net: Arc<super::Network>,
    node: NodeId,
    items: Vec<(usize, Write)>,
    original: &[Chunk],
    until: Instant,
) -> Result<Vec<(usize, Reply)>> {
    let mut out = Vec::with_capacity(items.len());
    let mut items = items.into_iter().peekable();
    while items.peek().is_some() {
        let mut jobs = vec![];
        let mut ids = vec![];
        let mut bytes = 0;
        while let Some((i, w)) = items.next_if(|(i, _)| {
            let cost = original[*i].payload.len() + 256;
            jobs.is_empty() || (bytes + cost <= 8 << 20 && jobs.len() < 4096)
        }) {
            bytes += original[i].payload.len() + 256;
            ids.push(i);
            jobs.push(w);
        }
        let call = Call::WriteBatch(jobs);
        let Reply::Batch(mut replies) = net.call(node, &call, until).await? else {
            anyhow::bail!("unexpected batch response")
        };
        ensure!(ids.len() == replies.len(), "incomplete acknowledgement");
        // A restarted or repairing volume may lack the label sequence.
        // Retry only explicit misses on that volume under the same grant,
        // original digest and deadline. Never count a miss as an ACK.
        let Call::WriteBatch(jobs) = call else {
            unreachable!()
        };
        let mut retry = Vec::new();
        let mut indices = Vec::new();
        for (i, mut job) in jobs.into_iter().enumerate() {
            if matches!(&replies[i], Reply::Error(s) if s == labels::MISS)
                && labels::referenced(&job.chunk)
            {
                job.chunk = original[ids[i]].clone();
                retry.push(job);
                indices.push(i);
            }
        }
        if !retry.is_empty() {
            let Reply::Batch(full) = net.call(node, &Call::WriteBatch(retry), until).await? else {
                anyhow::bail!("unexpected label retry response")
            };
            ensure!(indices.len() == full.len(), "incomplete label retry");
            for (i, reply) in indices.into_iter().zip(full) {
                replies[i] = reply;
            }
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

        // Split outcomes on two replicas must NOT reach quorum (need = 2).
        let split = vec![(1, ok_outcome(5, 0)), (2, ok_outcome(4, 1))];
        assert!(confirmed(&split, &steady, 0, 2).is_none());

        // Inserted + duplicate equivalence counts as agreement (idempotent retry).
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

        // W3 with primary 1 missing and spare 4 agreeing satisfies need = 3.
        let handoff_ok = vec![
            (2, ok_outcome(5, 0)),
            (3, ok_outcome(5, 0)),
            (4, ok_outcome(5, 0)),
        ];
        assert!(confirmed(&handoff_ok, &steady, 0, 3).is_some());

        // During dual-ring cutover, BOTH old and pending rings must achieve quorum.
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
        // Nodes 1 and 2 satisfy old ring (2/3) but only 1/3 on new ring -> not confirmed!
        let only_old = vec![(1, ok_outcome(5, 0)), (2, ok_outcome(5, 0))];
        assert!(confirmed(&only_old, &dual, 0, 2).is_none());
        // Adding node 5 satisfies both rings -> confirmed!
        let both = vec![
            (1, ok_outcome(5, 0)),
            (2, ok_outcome(5, 0)),
            (5, ok_outcome(5, 0)),
        ];
        assert!(confirmed(&both, &dual, 0, 2).is_some());
    }
}

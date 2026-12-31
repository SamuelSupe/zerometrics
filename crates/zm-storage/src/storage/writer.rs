use super::{
    Core, Snapshot,
    checkpoint::wal_name,
    dictionary,
    head::{Head, Last, PagedLast, is_unresolved},
    journal::{Journal, WAL},
    maintenance::Seal,
    segment::Buffers,
    wal,
};
use crate::{
    config::WalMode,
    model::{Batch, HISTOGRAM, Point, SampleRef, SeriesId},
};
use anyhow::{Result, ensure};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use parking_lot::{RwLock, RwLockUpgradableReadGuard};
use std::{
    sync::{
        Arc,
        atomic::Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct Outcome {
    pub inserted: usize,
    pub duplicate: usize,
    pub rejected: usize,
    // The gateway must never combine two equal counts that refer to
    // different rejected samples. The common, fully accepted case is zero.
    pub rejection_order: u128,
    pub floats: usize,
    pub histograms: usize,
    pub late: usize,
    pub first_error: Option<String>,
}

impl Outcome {
    fn reject(&mut self, position: usize, reason: &str) {
        self.rejection_order = self
            .rejection_order
            .wrapping_mul(0x100000001b3)
            .wrapping_add(position as u128 + 1);
        self.rejected += 1;
        if self.first_error.is_none() {
            self.first_error = Some(reason.into());
        }
    }
}

// The standalone queue owns its data and response channel. The volume worker applies
// synchronously and can borrow the decoded batch without a reply channel.
pub(super) struct Write<B = Batch, R = oneshot::Sender<Result<Outcome, String>>> {
    pub batch: B,
    pub cost: usize,
    pub received: i64,
    pub reply: R,
    pub outcome: Outcome,
}

// Eight times the resident size covers both frame formats, including JSON
// escaping of label metadata. Larger individual writes run alone.
pub(super) const GROUP_BYTES: usize = super::journal::MAX_FRAME / 8;

pub(super) enum Command {
    Write(Box<Write>),
    Checkpoint(oneshot::Sender<Result<u64, String>>),
    Shutdown,
}

pub(super) struct Flush {
    defs: Option<std::fs::File>,
    defs_through: u64,
    file: std::fs::File,
    through: u64,
}

pub(super) enum MergeWake {
    Channel(Sender<()>),
    Notify(Arc<tokio::sync::Notify>),
}

impl MergeWake {
    pub(super) fn wake(&self) {
        match self {
            Self::Channel(tx) => {
                let _ = tx.try_send(());
            }
            Self::Notify(n) => n.notify_one(),
        }
    }
}

pub(super) struct NotifySender<T> {
    tx: Option<Sender<T>>,
    notify: Option<Arc<tokio::sync::Notify>>,
}

impl<T> NotifySender<T> {
    pub(super) fn new(tx: Sender<T>) -> Self {
        Self {
            tx: Some(tx),
            notify: None,
        }
    }
    pub(super) fn with_notify(tx: Sender<T>, notify: Arc<tokio::sync::Notify>) -> Self {
        Self {
            tx: Some(tx),
            notify: Some(notify),
        }
    }
    pub(super) fn is_full(&self) -> bool {
        self.tx.as_ref().is_none_or(Sender::is_full)
    }
    pub(super) fn send(&self, value: T) -> Result<(), crossbeam_channel::SendError<T>> {
        match &self.tx {
            Some(tx) => {
                tx.send(value)?;
                if let Some(n) = &self.notify {
                    n.notify_one();
                }
                Ok(())
            }
            None => Err(crossbeam_channel::SendError(value)),
        }
    }
}

impl<T> Drop for NotifySender<T> {
    fn drop(&mut self) {
        // Disconnect before waking so pooled receivers observe Disconnected
        // instead of racing back to notified().await.
        self.tx.take();
        if let Some(n) = &self.notify {
            n.notify_one();
        }
    }
}

fn record_sync(core: &Core, through: u64, start: Instant) {
    let stats = &core.stats;
    let ns = start.elapsed().as_nanos() as u64;
    stats.observe_wal_sync(ns);
    // A periodic sync on the previous fd can finish after a rotation barrier.
    stats.durable.fetch_max(through, Release);
}

pub(super) fn flush_one(core: &Core, task: Flush, previous: &mut Instant) -> Result<()> {
    let start = Instant::now();
    if let Some(defs) = &task.defs {
        zm_core::io_uring::fdatasync_ordered_pair(defs, &task.file)
            .map_err(|e| anyhow::Error::new(e).context("periodic dictionary/WAL sync failed"))?;
        core.stats
            .defs_durable
            .fetch_max(task.defs_through, Release);
    } else {
        task.file
            .sync_data()
            .map_err(|e| anyhow::Error::new(e).context("periodic WAL sync failed"))?;
    }
    record_sync(core, task.through, start);
    let gap = previous.elapsed().as_nanos() as u64;
    core.stats.wal_periodic_gap_ns.store(gap, Relaxed);
    core.stats.wal_periodic_max_gap_ns.fetch_max(gap, Relaxed);
    *previous = Instant::now();
    Ok(())
}

pub(super) fn flushes(core: Arc<Core>, rx: Receiver<Flush>) {
    let mut previous = Instant::now();
    while let Ok(task) = rx.recv() {
        if let Err(e) = flush_one(&core, task, &mut previous) {
            core.fail(e);
            return;
        }
    }
}

pub(super) struct Writer {
    core: Arc<Core>,
    wal: Journal,
    defs: Journal,
    defs_synced: u64,
    defs_compacted_series: usize,
    number: u64,
    last: PagedLast,
    records: wal::Encoder,
    run: Vec<u64>,
    definitions: Vec<u8>,
    pub(super) indexed: bool,
    pub(super) submitted: u64,
    synced: u64,
    last_sync: Instant,
    rotated: Instant,
    seals: NotifySender<Seal>,
    merge_wake: Option<MergeWake>,
    periodic: Option<NotifySender<Flush>>,
    scratch: Buffers,
    overlap: Vec<Point>,
}

impl Writer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        core: Arc<Core>,
        wal: Journal,
        defs: Journal,
        number: u64,
        last: PagedLast,
        seals: NotifySender<Seal>,
        merge_wake: Option<MergeWake>,
        periodic: Option<NotifySender<Flush>>,
    ) -> Self {
        let submitted = core.stats.recovered.load(Relaxed);
        let defs_synced = defs.length;
        Self {
            core,
            wal,
            defs,
            defs_synced,
            defs_compacted_series: 0,
            number,
            last,
            records: wal::Encoder::default(),
            run: Vec::new(),
            definitions: vec![],
            indexed: false,
            submitted,
            synced: submitted,
            last_sync: Instant::now(),
            rotated: Instant::now(),
            seals,
            merge_wake,
            periodic,
            scratch: Buffers::default(),
            overlap: vec![],
        }
    }

    pub(super) fn sync(&mut self) -> Result<()> {
        let need_defs = self.defs_synced < self.defs.length;
        let need_wal = self.core.stats.durable.load(Relaxed) < self.submitted;
        if need_defs && need_wal && !super::journal::fault_injection_active() {
            let start = Instant::now();
            self.defs.sync_pair_with(&self.wal)?;
            self.core
                .stats
                .defs_durable
                .fetch_max(self.defs.length, Release);
            self.defs_synced = self.defs.length;
            record_sync(&self.core, self.submitted, start);
            self.synced = self.submitted;
            self.last_sync = Instant::now();
            return Ok(());
        }
        if need_defs {
            self.defs.sync()?;
            self.core
                .stats
                .defs_durable
                .fetch_max(self.defs.length, Release);
            self.defs_synced = self.defs.length;
        }
        if !need_wal {
            return Ok(());
        }
        let start = Instant::now();
        self.wal.sync()?;
        record_sync(&self.core, self.submitted, start);
        self.synced = self.submitted;
        self.last_sync = Instant::now();
        Ok(())
    }

    fn maybe_compact_series_log(&mut self) -> Result<()> {
        const MIN_COMPACT_BYTES: u64 = 128 * 1024;
        let series = self.last.len();
        if self.core.replicated
            || self.core.exporting.load(Acquire)
            || self.defs.length < MIN_COMPACT_BYTES
            || self.defs_compacted_series >= series
        {
            return Ok(());
        }
        let before = self.defs.length;
        let compacted = dictionary::compact(
            &self.core.config.data_dir,
            &self.core.catalog,
            series,
            self.core.config.identity.as_ref(),
        )?;
        let after = compacted.length;
        self.defs = compacted;
        self.defs_synced = after;
        self.defs_compacted_series = series;
        self.core.stats.defs_durable.store(after, Release);
        tracing::info!(
            series,
            before_bytes = before,
            after_bytes = after,
            "compacted series.log"
        );
        Ok(())
    }

    fn rotate(&mut self, explicit: bool) -> Result<u64> {
        let start = Instant::now();
        self.sync()?;
        if explicit {
            self.maybe_compact_series_log()?;
        }
        if self.core.view.read().limit == 0 {
            if explicit {
                self.core.compact_l0_epoch.fetch_add(1, Release);
                if let Some(wake) = &self.merge_wake {
                    wake.wake();
                }
            }
            return Ok(self.number - 1);
        }
        let n = self.number;
        let log = Journal::new_bound(
            &self.core.config.data_dir,
            &wal_name(n + 1),
            WAL,
            self.core.config.identity.as_ref(),
        )?;
        let old = {
            let mut state = self.core.view.write();
            let old = std::mem::replace(
                &mut state.head,
                Arc::new(RwLock::new(Head::for_series(self.last.len()))),
            );
            state.limit = 0;
            state.head_min = i64::MAX;
            state.frozen.push((n, old.clone()));
            old
        };
        self.number += 1;
        self.wal = log;
        self.rotated = Instant::now();
        self.core.stats.wal_bytes.store(0, Relaxed);
        self.last.evict_cold_pages();
        self.seals
            .send(Seal {
                number: n,
                head: old,
                series: self.last.len(),
                total: self.submitted,
                explicit,
            })
            .map_err(|_| anyhow::anyhow!("checkpoint worker has stopped"))?;
        self.core
            .stats
            .rotation_max_ns
            .fetch_max(start.elapsed().as_nanos() as u64, Relaxed);
        Ok(n)
    }

    fn maintenance(&mut self) -> Result<()> {
        if self.core.stopping.load(Relaxed) {
            return Ok(());
        }
        if let Some(tx) = &self.periodic
            && (self.synced < self.submitted || self.defs_synced < self.defs.length)
            && self.last_sync.elapsed() >= self.core.config.flush_interval
        {
            if tx.is_full() {
                self.core.stats.wal_periodic_missed.fetch_add(1, Relaxed);
            }
            let defs_target = self.defs.length;
            let defs = (self.defs_synced < defs_target)
                .then(|| self.defs.sync_handle())
                .transpose()?;
            tx.send(Flush {
                defs,
                defs_through: defs_target,
                file: self.wal.sync_handle()?,
                through: self.submitted,
            })
            .map_err(|_| anyhow::anyhow!("WAL sync worker stopped"))?;
            self.defs_synced = defs_target;
            self.synced = self.submitted;
            self.last_sync = Instant::now();
        }
        let rotate = {
            let view = self.core.view.read();
            view.limit >= self.core.config.checkpoint_points
                || (view.limit > 0
                    && (self.rotated.elapsed() >= self.core.config.checkpoint_interval
                        || self.wal.length >= 1024 * 1024 * 1024))
        };
        if rotate {
            self.rotate(false)?;
        }
        Ok(())
    }

    fn series_limit(
        core: &Core,
        before: usize,
        maximum: usize,
        received: i64,
        rate: Option<u64>,
        births: &mut Option<(i64, u64)>,
    ) -> usize {
        let mut limit = maximum;
        if let (Some(rate), Some(bucket)) = (rate, births.as_mut()) {
            let second = received.div_euclid(1000);
            if second > bucket.0 {
                *bucket = (second, 0);
            }
            let shard = core.config.identity.as_ref().map_or(0, |i| i.shard);
            let shards = core.config.shards.max(1);
            let rotating = (shard.wrapping_add(bucket.0.rem_euclid(shards as i64) as u32)) % shards;
            let share = crate::tenant::share(rate, rotating, shards);
            limit = limit.min(before.saturating_add(share.saturating_sub(bucket.1) as usize));
        }
        limit
    }

    #[allow(clippy::too_many_arguments)]
    fn validate_summary(
        &mut self,
        snapshot: &Snapshot,
        cat: &crate::catalog::Catalog,
        head: &Head,
        batch: &Batch,
        range: std::ops::Range<usize>,
        cutoff: i64,
        limit: usize,
    ) -> Result<Option<&'static str>> {
        let mut needed = cat.len();
        let mut seen_new = smallvec::SmallVec::<[(u64, &[u8], SampleRef<'_>); 8]>::new();
        let mut seen_existing = smallvec::SmallVec::<[(SeriesId, SampleRef<'_>); 8]>::new();
        for member in &batch.points[range] {
            let point = batch.sample(member);
            if point.ts < cutoff {
                return Ok(Some("sample is outside the backfill window"));
            }
            let key_bytes = batch.key_bytes(member.key);
            let id = member
                .key
                .resolved()
                .or_else(|| cat.find(member.key.hash, key_bytes));
            if let Some(id) = id {
                if seen_existing
                    .iter()
                    .any(|&(sid, prev)| sid == id && prev.ts == point.ts && prev != point)
                {
                    return Ok(Some("conflicting timestamp"));
                }
                seen_existing.push((id, point));
                let last = self.last.resolve(id, point.ts, point.is_delta(), |sid| {
                    Ok::<_, anyhow::Error>(
                        snapshot
                            .latest_for_write(head, sid, &mut self.scratch, &mut self.overlap)?
                            .map(|pt| Last::from_sample(pt.as_ref()))
                            .unwrap_or_default(),
                    )
                })?;
                if last.ts != i64::MIN && point.is_delta() != last.is_delta() {
                    return Ok(Some("series temporality changed"));
                }
                if point.ts <= last.ts
                    && let Check::Reject(msg) = check_older(
                        snapshot,
                        head,
                        id,
                        point,
                        &last,
                        &mut self.scratch,
                        &mut self.overlap,
                    )?
                {
                    return Ok(Some(msg));
                }
            } else {
                let mut key_seen = false;
                for &(h, bytes, prev) in &seen_new {
                    if h == member.key.hash && bytes == key_bytes {
                        key_seen = true;
                        if prev.ts == point.ts && prev != point {
                            return Ok(Some("conflicting timestamp"));
                        }
                    }
                }
                if !key_seen {
                    needed += 1;
                }
                seen_new.push((member.key.hash, key_bytes, point));
            }
        }
        if needed > limit {
            return Ok(Some("active series limit reached"));
        }
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn try_append_run<const REPLICATED: bool>(
        &mut self,
        batch: &Batch,
        head: &mut Head,
        i: usize,
        id: SeriesId,
        ts: i64,
        first_insert: &mut i64,
        result: &mut Outcome,
    ) -> (usize, bool) {
        let max_len = (batch.len() - i).min(wal::MAX_RUN);
        let Some((latest, page_fresh)) = self.last.run_slice_mut(id, max_len, ts) else {
            return (1, false);
        };
        let input = &batch.points[i..i + latest.len()];
        let mut mask = 0;
        let fresh = if REPLICATED {
            let ok = crate::kernel::write::replica_gather(input, id, ts, latest, &mut self.run);
            ok || (page_fresh
                && self.run.len() >= 16
                && latest[..self.run.len()]
                    .iter()
                    .all(|l| is_unresolved(*l) || (l.ts < ts && l.sub_ns == 0 && l.flags == 0)))
        } else {
            mask = crate::kernel::write::gather(input, id, ts, &mut self.run);
            self.run.len() >= 16
                && (crate::kernel::write::fresh(&latest[..self.run.len()], ts)
                    || (page_fresh
                        && latest[..self.run.len()].iter().all(|l| {
                            is_unresolved(*l) || (l.ts < ts && l.sub_ns == 0 && l.flags == 0)
                        })))
        };
        let n = self.run.len();
        if n >= 16 && fresh {
            if !REPLICATED {
                self.records.push_run(id, ts, &self.run, mask);
            }
            head.append_run(id, ts, &self.run, &mut latest[..n]);
            *first_insert = (*first_insert).min(ts);
            result.inserted += n;
            result.floats += n;
            return (n, true);
        }
        (n, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_commit<const REPLICATED: bool>(
        core: &Core,
        first_insert: i64,
        limit: usize,
        min: i64,
        series: usize,
        has_definitions: bool,
        metadata: Option<Arc<std::collections::BTreeMap<String, crate::model::Metadata>>>,
        cuts: &[(String, i64)],
    ) {
        let mut published = core.view.write();
        published.version += 1;
        if REPLICATED {
            let version = published.version;
            let first = if !has_definitions {
                first_insert
            } else {
                i64::MIN
            };
            Arc::make_mut(&mut published.prefixes).change(first, version);
        }
        // Leave the newest five seconds uncached. Across concurrently
        // submitted batches, neighbouring timestamps can arrive in either
        // order without invalidating the whole historical prefix.
        let before = first_insert.saturating_sub(5_000);
        if first_insert < published.unchanged_before || has_definitions {
            published.range_epoch = published.version;
            published.unchanged_before = before;
        } else {
            published.unchanged_before = published.unchanged_before.max(before);
        }
        published.limit = limit;
        published.head_min = min;
        if let Some(metadata) = metadata {
            super::rollup::Manager::publish_type_changes(&mut published.rollups, cuts);
            published.metadata = metadata;
        }
        published.series = series;
    }

    // Replicated state is derived exclusively from committed commands. The
    // local dictionary and sealed pages are checkpoint material, never an
    // independent commit log or a second acknowledgement path.
    pub(super) fn commit<const REPLICATED: bool>(
        &mut self,
        writes: &mut [Write<impl std::borrow::Borrow<Batch>, impl Sized>],
        created: &mut Vec<usize>,
    ) -> Result<()> {
        let snapshot = self.core.snapshot();
        let core = &snapshot.core;
        let _order = (!core.config.tiers.is_empty()).then(|| core.ordered.lock());
        let rate = core.config.quotas.new_series_per_second;
        let mut births = rate.map(|_| core.manifest.lock().births);
        let mut cat = core.catalog.upgradable_read();
        let mut head = snapshot.state.head.write();
        let window = core.config.backfill_window.as_millis() as i64;
        let maximum = core
            .config
            .series_reservation
            .unwrap_or(usize::MAX)
            .min(core.config.max_series);
        self.definitions.clear();
        self.records.clear();
        let mut inserted = 0;
        let mut first_insert = i64::MAX;
        let mut metadata_changed = false;
        let mut type_changes = Vec::new();
        for request in writes.iter_mut() {
            let before = cat.len();
            let limit =
                Self::series_limit(core, before, maximum, request.received, rate, &mut births);
            let batch = request.batch.borrow();
            let cutoff = request
                .received
                .saturating_sub(window)
                .max(snapshot.state.retained_from)
                .max(core.sealed_before.load(Relaxed));
            let result = &mut request.outcome;
            let mut cached = None;
            let mut summaries = batch.summaries.iter().peekable();
            let mut skip = 0;
            let mut points = batch.points.iter().enumerate();
            // Summary groups are atomic. Keep every member on their original
            // validation path. A failed run is visited only once more, pointwise.
            let mut next_run = if batch.summaries.is_empty() && batch.len() >= 16 {
                0
            } else {
                batch.len()
            };
            while let Some((i, item)) = points.next() {
                if i < skip {
                    continue;
                }
                // Count and sum plus every quantile either all commit, or the
                // receiver reports exactly one rejected OTLP data point.
                if let Some(range) = summaries.next_if(|r| r.start == i)
                    && let Some(msg) = self.validate_summary(
                        &snapshot,
                        &cat,
                        &head,
                        batch,
                        range.clone(),
                        cutoff,
                        limit,
                    )?
                {
                    result.reject(i, msg);
                    skip = range.end;
                    continue;
                }
                let p = batch.sample(item);
                if p.ts < cutoff {
                    result.reject(i, "sample is outside the backfill window");
                    continue;
                }
                let id = if let Some(id) = item.key.resolved() {
                    if i >= next_run
                        && i + 16 <= batch.len()
                        && p.detail.is_empty()
                        && batch.points[i + 1].plain_at(id + 1, p.ts)
                        && batch.points[i + 2].plain_at(id + 2, p.ts)
                    {
                        let (n, applied) = self.try_append_run::<REPLICATED>(
                            batch,
                            &mut head,
                            i,
                            id,
                            p.ts,
                            &mut first_insert,
                            result,
                        );
                        next_run = i + n;
                        if applied {
                            points.nth(n - 2);
                            continue;
                        }
                    }
                    id
                } else {
                    let key = batch.key_bytes(item.key);
                    let id = if let Some((prior, id)) = cached
                        && std::ptr::eq(prior, key.as_ptr())
                    {
                        id
                    } else if let Some(id) = cat.find(item.key.hash, key) {
                        id
                    } else {
                        if cat.len() >= limit {
                            result.reject(i, "active series limit reached");
                            continue;
                        }
                        let mut write = RwLockUpgradableReadGuard::upgrade(cat);
                        let id = write.insert(item.key.hash, key)?;
                        cat = parking_lot::RwLockWriteGuard::downgrade_to_upgradable(write);
                        if REPLICATED {
                            created.push(i);
                        }
                        dictionary::define(&mut self.definitions, key);
                        self.last.push();
                        id
                    };
                    cached = Some((key.as_ptr(), id));
                    id
                };
                let last = self.last.resolve(id, p.ts, p.is_delta(), |sid| {
                    Ok::<_, anyhow::Error>(
                        snapshot
                            .latest_for_write(&head, sid, &mut self.scratch, &mut self.overlap)?
                            .map(|pt| Last::from_sample(pt.as_ref()))
                            .unwrap_or_default(),
                    )
                })?;
                let late = p.ts < last.ts;
                if last.ts != i64::MIN && p.is_delta() != last.is_delta() {
                    result.reject(i, "series temporality changed");
                    continue;
                }
                if p.is_delta()
                    && last.is_delta()
                    && (p.flags() ^ last.flags as u8) & HISTOGRAM != 0
                {
                    result.reject(i, "delta stream changed sample type");
                    continue;
                }
                let duplicate = if p.ts <= last.ts {
                    let check = check_older(
                        &snapshot,
                        &head,
                        id,
                        p,
                        &last,
                        &mut self.scratch,
                        &mut self.overlap,
                    )?;
                    match check {
                        Check::Reject(reason) => {
                            result.reject(i, reason);
                            continue;
                        }
                        Check::Duplicate => true,
                        Check::Accept => false,
                    }
                } else {
                    if p.is_delta() && (p.start_ns() as i128) < last.end_ns() {
                        result.reject(i, "overlapping delta interval");
                        continue;
                    }
                    false
                };
                if duplicate {
                    result.duplicate += 1;
                } else {
                    first_insert = first_insert.min(p.ts);
                    if !REPLICATED {
                        self.records.push(id, p, late);
                    }
                    head.append(id, p, late);
                    if !late {
                        self.last.set(id, Last::from_sample(p));
                    }
                    result.inserted += 1;
                    result.late += usize::from(late);
                }
                if p.histogram().is_some() {
                    result.histograms += 1;
                } else {
                    result.floats += 1;
                }
            }
            if let Some(bucket) = &mut births {
                bucket.1 += (cat.len() - before) as u64;
            }
            inserted += result.inserted as u64;
            for (name, meta) in &batch.metadata {
                if cat.metadata.get(name) != Some(meta) {
                    if cat.metadata.get(name).map(|m| m.kind).unwrap_or_default() != meta.kind
                        && cat.has_metric_before(name, snapshot.state.series)
                    {
                        type_changes.push(name.clone());
                    }
                    metadata_changed = true;
                    dictionary::metadata(&mut self.definitions, name, meta)?;
                    let mut write = RwLockUpgradableReadGuard::upgrade(cat);
                    write.metadata.insert(name.clone(), meta.clone());
                    cat = parking_lot::RwLockWriteGuard::downgrade_to_upgradable(write);
                }
            }
        }
        let limit = head.len();
        let min = head.min;
        let series = cat.len();
        let metadata = metadata_changed.then(|| Arc::new(cat.metadata.clone()));
        drop(head);
        drop(cat);
        if let Some(bucket) = births
            && series > snapshot.state.series
        {
            let mut manifest = core.manifest.lock();
            manifest.births = bucket;
            // A standalone ack may not outlive its allocation. Replicas
            // reconstruct the counter from the snapshot and log suffix.
            if !REPLICATED {
                manifest.publish(&core.config.data_dir)?;
            }
        }
        // Keep the worker from taking a snapshot of the old type after
        // invalidation and publishing it over the new type.
        let mut manifest = (!type_changes.is_empty()).then(|| core.manifest.lock());
        let cuts = if let Some(m) = manifest.as_mut() {
            core.tiers
                .prepare_type_changes(&core.config, m, &type_changes)?
        } else {
            Vec::new()
        };
        let new_points = inserted != 0;
        let fused_sync = !REPLICATED
            && core.config.wal == WalMode::Sync
            && !super::journal::fault_injection_active();
        if fused_sync
            && self.definitions.is_empty()
            && new_points
            && self.defs_synced == self.defs.length
        {
            // 99% steady-state sync commit: single linked WRITEV(wal) -> FSYNC_DATASYNC(wal).
            let frame = self.records.frame();
            let before = self.wal.length;
            let start = Instant::now();
            self.wal.append_and_sync(frame)?;
            self.core
                .stats
                .wal_appended
                .fetch_add(self.wal.length - before, Relaxed);
            self.submitted += inserted;
            record_sync(&self.core, self.submitted, start);
            self.synced = self.submitted;
            self.last_sync = Instant::now();
        } else if fused_sync
            && !self.definitions.is_empty()
            && let Some(defs_frame) = dictionary::encode_single_frame(&self.definitions, true)?
        {
            if new_points {
                // Single 4-op IOSQE_IO_LINK chain:
                // WRITEV(defs) -> FSYNC_DATASYNC(defs) -> WRITEV(wal) -> FSYNC_DATASYNC(wal).
                let wal_frame = self.records.frame();
                let wal_before = self.wal.length;
                let start = Instant::now();
                Journal::append_pair_synced(&mut self.defs, &defs_frame, &mut self.wal, wal_frame)?;
                core.stats.defs_durable.fetch_max(self.defs.length, Release);
                self.defs_synced = self.defs.length;
                self.core
                    .stats
                    .wal_appended
                    .fetch_add(self.wal.length - wal_before, Relaxed);
                self.submitted += inserted;
                record_sync(&self.core, self.submitted, start);
                self.synced = self.submitted;
                self.last_sync = Instant::now();
            } else {
                self.defs.append_and_sync(&defs_frame)?;
                core.stats.defs_durable.fetch_max(self.defs.length, Release);
                self.defs_synced = self.defs.length;
            }
        } else {
            if !self.definitions.is_empty() {
                // WAL rows are references. Write definitions to series.log strictly before
                // WAL append. In wal: sync mode, fdatasync per batch; in wal: async mode,
                // group-commit fdatasync(series.log) strictly before each periodic/rotation WAL flush.
                dictionary::append(
                    &mut self.defs,
                    &self.definitions,
                    !REPLICATED || self.indexed,
                )?;
                #[cfg(feature = "fault-injection")]
                super::crash_at("dictionary_before_sync");
                if !REPLICATED && core.config.wal == WalMode::Sync {
                    self.defs.sync()?;
                    core.stats.defs_durable.fetch_max(self.defs.length, Release);
                    self.defs_synced = self.defs.length;
                }
            }
            if REPLICATED {
                // Application advances the visible count. Only the volume's
                // WAL owner knows which prefix has reached durable storage.
                self.submitted += inserted;
            } else if new_points {
                let frame = self.records.frame();
                let before = self.wal.length;
                if fused_sync && self.defs_synced == self.defs.length {
                    let start = Instant::now();
                    self.wal.append_and_sync(frame)?;
                    self.core
                        .stats
                        .wal_appended
                        .fetch_add(self.wal.length - before, Relaxed);
                    self.submitted += inserted;
                    record_sync(&self.core, self.submitted, start);
                    self.synced = self.submitted;
                    self.last_sync = Instant::now();
                } else {
                    self.wal.append(frame)?;
                    self.core
                        .stats
                        .wal_appended
                        .fetch_add(self.wal.length - before, Relaxed);
                    self.submitted += inserted;
                    if core.config.wal == WalMode::Sync {
                        self.sync()?;
                    }
                    #[cfg(feature = "fault-injection")]
                    super::crash_at("wal_before_publish");
                }
            }
        }
        if new_points || !self.definitions.is_empty() {
            Self::publish_commit::<REPLICATED>(
                core,
                first_insert,
                limit,
                min,
                series,
                !self.definitions.is_empty(),
                metadata,
                &cuts,
            );
        }
        drop(manifest);
        let stats = &core.stats;
        if new_points {
            stats.last_write_ms.store(super::now_ms(), Relaxed);
        }
        stats.written.fetch_add(inserted, Relaxed);
        stats.wal_bytes.store(self.wal.length, Relaxed);
        for w in writes {
            stats.late.fetch_add(w.outcome.late as u64, Relaxed);
            stats.rejected.fetch_add(w.outcome.rejected as u64, Relaxed);
            stats
                .duplicates
                .fetch_add(w.outcome.duplicate as u64, Relaxed);
        }
        Ok(())
    }

    pub fn run(mut self, rx: Receiver<Command>) -> Result<()> {
        let mut pending = None;
        let mut group = Vec::new();
        loop {
            ensure!(self.core.failure.lock().is_none(), "storage worker failed");
            self.maintenance()?;
            let wait = if self.submitted > self.synced || self.defs_synced < self.defs.length {
                self.core
                    .config
                    .flush_interval
                    .saturating_sub(self.last_sync.elapsed())
                    .min(Duration::from_millis(250))
            } else {
                Duration::from_millis(250)
            };
            let cmd = match pending.take() {
                Some(cmd) => cmd,
                None => match rx.recv_timeout(wait) {
                    Ok(cmd) => cmd,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                },
            };
            if !self.dispatch(cmd, &rx, &mut pending, &mut group)? {
                break;
            }
        }
        self.sync()
    }

    pub(super) fn step(
        &mut self,
        rx: &Receiver<Command>,
        pending: &mut Option<Command>,
    ) -> Result<bool> {
        ensure!(self.core.failure.lock().is_none(), "storage worker failed");
        if self.periodic.is_none()
            && !self.core.stopping.load(Relaxed)
            && (self.submitted > self.synced || self.defs_synced < self.defs.length)
            && self.last_sync.elapsed() >= self.core.config.flush_interval
        {
            self.sync()?;
        }
        self.maintenance()?;
        if let Some(cmd) = pending.take().or_else(|| rx.try_recv().ok()) {
            return self.dispatch(cmd, rx, pending, &mut Vec::new());
        }
        Ok(false)
    }

    fn dispatch(
        &mut self,
        cmd: Command,
        rx: &Receiver<Command>,
        pending: &mut Option<Command>,
        group: &mut Vec<Write>,
    ) -> Result<bool> {
        match cmd {
            Command::Shutdown => return Ok(false),
            Command::Checkpoint(reply) => match self.rotate(true) {
                Ok(n) => {
                    let _ = reply.send(Ok(n));
                }
                Err(e) => {
                    let message = format!("{e:#}");
                    self.core.fail(e);
                    let _ = reply.send(Err(message));
                    return Ok(false);
                }
            },
            Command::Write(w) => {
                let mut n = w.batch.len();
                let mut bytes = w.cost;
                group.push(*w);
                // Coalesce arrivals only during sustained sync writes. A lone
                // request after an idle period never waits for a neighbour.
                let gathering = Instant::now();
                let until = self.last_sync + Duration::from_millis(4);
                while n < 131_072 && bytes < GROUP_BYTES && group.len() < 64 {
                    let next = if self.core.config.wal == WalMode::Sync
                        && n < 16_384
                        && Instant::now() < until
                    {
                        rx.recv_deadline(until).ok()
                    } else {
                        rx.try_recv().ok()
                    };
                    match next {
                        Some(Command::Write(next)) if next.cost <= GROUP_BYTES - bytes => {
                            n += next.batch.len();
                            bytes += next.cost;
                            group.push(*next);
                        }
                        Some(other) => {
                            *pending = Some(other);
                            break;
                        }
                        None => break,
                    }
                }
                let start = Instant::now();
                let waited = start.duration_since(gathering).as_nanos() as u64;
                self.core.stats.group_wait_ns.fetch_add(waited, Relaxed);
                self.core.stats.group_wait_max_ns.fetch_max(waited, Relaxed);
                let result = self.commit::<false>(group, &mut Vec::new());
                let stats = &self.core.stats;
                let ns = start.elapsed().as_nanos() as u64;
                stats.commits.fetch_add(1, Relaxed);
                stats.commit_ns.fetch_add(ns, Relaxed);
                stats.commit_max_ns.fetch_max(ns, Relaxed);
                stats.queued.fetch_sub(group.len(), Relaxed);
                stats.queued_bytes.fetch_sub(bytes, Relaxed);
                // The client can check readiness as soon as the first
                // error arrives, before the writer thread has exited.
                if let Err(e) = result {
                    let message = format!("{e:#}");
                    self.core.fail(e);
                    for w in group.drain(..) {
                        let _ = w.reply.send(Err(message.clone()));
                    }
                    return Ok(false);
                }
                for w in group.drain(..) {
                    #[cfg(feature = "fault-injection")]
                    super::crash_at("published_before_response");
                    let _ = w.reply.send(Ok(w.outcome));
                }
            }
        }
        Ok(true)
    }
}

enum Check {
    Accept,
    Duplicate,
    Reject(&'static str),
}
fn check_older(
    snapshot: &Snapshot,
    head: &Head,
    id: SeriesId,
    p: SampleRef<'_>,
    last: &Last,
    buf: &mut Buffers,
    rows: &mut Vec<Point>,
) -> Result<Check> {
    let (lo, hi) = if p.is_delta() {
        ((p.start_ns() / 1_000_000) as i64, last.ts)
    } else {
        (p.ts, p.ts)
    };
    rows.clear();
    head.collect(id, head.len(), lo, hi, rows);
    if !p.is_delta() && !rows.is_empty() {
        return Ok(if rows[0].as_ref() == p {
            Check::Duplicate
        } else {
            Check::Reject("conflicting timestamp")
        });
    }
    for (_, frozen) in &snapshot.state.frozen {
        let f = frozen.read();
        f.collect(id, f.len(), lo, hi, rows);
    }
    for seg in &snapshot.state.segments {
        seg.collect(&[id], lo, hi, std::slice::from_mut(rows), buf)?;
    }
    // A late interval may bridge the raw retention boundary. The archived
    // prefix still owns its end instant, even when no raw row remains.
    if p.is_delta()
        && lo < snapshot.state.retained_from
        && let Some(prefix) = &snapshot.state.boundary
    {
        prefix.collect(&[id], lo, hi, std::slice::from_mut(rows), buf)?;
    }
    for v in rows {
        let q = v.as_ref();
        if q == p {
            return Ok(Check::Duplicate);
        }
        if q.ts == p.ts {
            return Ok(Check::Reject("conflicting timestamp"));
        }
        if p.is_delta() && q.end_ns() > p.start_ns() as i128 && p.end_ns() > q.start_ns() as i128 {
            return Ok(Check::Reject("overlapping delta interval"));
        }
    }
    Ok(Check::Accept)
}

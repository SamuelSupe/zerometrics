use super::{
    Core, Snapshot,
    checkpoint::wal_name,
    codec::miniblock::MiniCursor,
    dictionary,
    head::{Head, Last, PagedLast, is_empty_last, is_unresolved, last_from_sample},
    journal::{Journal, WAL},
    maintenance::Seal,
    segment::{Buffers, PageRef, decode_raw_page_points, for_each_matching_col},
    wal,
};
use crate::{
    config::{CardinalityConfig, WalMode},
    model::{Batch, HISTOGRAM, NAME, Point, SampleRef, SeriesId},
};
use anyhow::{Result, bail, ensure};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TrySendError};
use hashbrown::{HashMap, HashSet};
use parking_lot::{RwLock, RwLockUpgradableReadGuard, RwLockWriteGuard};
use smallvec::SmallVec;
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
    pub rejection_order: u128,
    pub floats: usize,
    pub histograms: usize,
    pub late: usize,
    #[serde(default)]
    pub exemplars_written: usize,
    pub first_error: Option<String>,
}
impl Outcome {
    fn reject(&mut self, position: usize, reason: &str) {
        self.rejection_order = self
            .rejection_order
            .wrapping_mul(0x100000001b3)
            .wrapping_add(position as u128 + 1);
        self.rejected += 1;
        self.first_error.get_or_insert_with(|| reason.into());
    }
}

const MAX_OFFENDER_NAME_BYTES: usize = 256;

#[inline]
fn bounded_offender_name(s: &str) -> Arc<str> {
    if s.len() <= MAX_OFFENDER_NAME_BYTES {
        Arc::from(s)
    } else {
        let end = s.floor_char_boundary(MAX_OFFENDER_NAME_BYTES);
        Arc::from(&s[..end])
    }
}

#[derive(Clone)]
enum CardinalityReject {
    Metric {
        metric: Arc<str>,
        reason: &'static str,
    },
    Label {
        label: Arc<str>,
        reason: &'static str,
    },
    Shape {
        metric: Arc<str>,
        reason: &'static str,
    },
}
impl CardinalityReject {
    #[inline]
    fn reason(&self) -> &'static str {
        match self {
            Self::Metric { reason, .. }
            | Self::Label { reason, .. }
            | Self::Shape { reason, .. } => reason,
        }
    }
    fn record(&self, core: &Core, ts_ms: i64) {
        match self {
            Self::Metric { metric, reason } => {
                core.stats.cardinality_rejected_metric.fetch_add(1, Relaxed);
                core.cardinality_tracker
                    .lock()
                    .record_metric(metric, reason, ts_ms);
            }
            Self::Label { label, reason } => {
                core.stats.cardinality_rejected_label.fetch_add(1, Relaxed);
                core.cardinality_tracker
                    .lock()
                    .record_label(label, reason, ts_ms);
            }
            Self::Shape { metric, reason } => {
                core.stats.cardinality_rejected_shape.fetch_add(1, Relaxed);
                core.cardinality_tracker
                    .lock()
                    .record_shape(metric, reason, ts_ms);
            }
        }
    }
}

#[derive(Default)]
struct PendingCardinality<'a> {
    metric_added: HashMap<&'a str, usize>,
    label_new_vals: HashMap<&'a str, HashSet<&'a str>>,
}

fn check_series_cardinality<'a>(
    cat: &crate::catalog::Catalog,
    key: &'a [u8],
    cfg: &CardinalityConfig,
    pending: Option<&mut PendingCardinality<'a>>,
    commit_pending: bool,
) -> std::result::Result<(), CardinalityReject> {
    if !cfg.is_active() {
        return Ok(());
    }
    let pairs: SmallVec<[(&'a str, &'a str); 16]> = crate::model::labels(key).collect();
    let metric = pairs
        .iter()
        .find_map(|&(k, v)| (k == NAME).then_some(v))
        .unwrap_or("");
    if let Some(max_labels) = cfg.max_label_names_per_series
        && pairs.len() > max_labels
    {
        return Err(CardinalityReject::Shape {
            metric: bounded_offender_name(metric),
            reason: "series exceeds max_label_names_per_series",
        });
    }
    if let Some(max_vlen) = cfg.max_label_value_len
        && pairs.iter().any(|&(_, v)| v.len() > max_vlen)
    {
        return Err(CardinalityReject::Shape {
            metric: bounded_offender_name(metric),
            reason: "label value exceeds max_label_value_len",
        });
    }
    let metric_lim = cfg.limit_for_metric(metric);
    if let Some(lim) = metric_lim {
        let added = pending
            .as_deref()
            .and_then(|p| p.metric_added.get(metric).copied())
            .unwrap_or(0);
        if cat.metric_series_count(metric).saturating_add(added) >= lim {
            return Err(CardinalityReject::Metric {
                metric: bounded_offender_name(metric),
                reason: "per-metric series cardinality limit reached",
            });
        }
    }
    let mut new_label_vals: SmallVec<[(&'a str, &'a str); 8]> = SmallVec::new();
    for &(k, v) in &pairs {
        let Some(lim) = cfg.limit_for_label(k) else {
            continue;
        };
        if cat.has_label_value(k, v)
            || pending
                .as_deref()
                .and_then(|p| p.label_new_vals.get(k))
                .is_some_and(|set| set.contains(v))
        {
            continue;
        }
        let added = pending
            .as_deref()
            .and_then(|p| p.label_new_vals.get(k).map(HashSet::len))
            .unwrap_or(0);
        if cat.label_value_count(k).saturating_add(added) >= lim {
            return Err(CardinalityReject::Label {
                label: bounded_offender_name(k),
                reason: "per-label value cardinality limit reached",
            });
        }
        new_label_vals.push((k, v));
    }
    if commit_pending && let Some(p) = pending {
        if metric_lim.is_some() {
            *p.metric_added.entry(metric).or_insert(0) += 1;
        }
        for (k, v) in new_label_vals {
            p.label_new_vals.entry(k).or_default().insert(v);
        }
    }
    Ok(())
}

enum PreSlot {
    Unresolved,
    Resolved(SeriesId),
    Rejected(CardinalityReject),
}

enum SummaryReject {
    Message(&'static str),
    Cardinality(CardinalityReject),
}

pub(super) struct Write<B = Batch, R = oneshot::Sender<Result<Outcome, String>>> {
    pub batch: B,
    pub cost: usize,
    pub received: i64,
    pub reply: R,
    pub outcome: Outcome,
}

pub(super) const GROUP_BYTES: usize = super::journal::MAX_FRAME / 8;

pub(super) enum Command {
    Write(Box<Write>),
    Checkpoint(oneshot::Sender<Result<u64, String>>),
    Shutdown,
}

pub(super) struct Flush {
    defs: Option<std::fs::File>,
    defs_epoch: u64,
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
        let Some(tx) = &self.tx else {
            return Err(crossbeam_channel::SendError(value));
        };
        tx.send(value)?;
        self.notify.iter().for_each(|n| n.notify_one());
        Ok(())
    }
    pub(super) fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let Some(tx) = &self.tx else {
            return Err(TrySendError::Disconnected(value));
        };
        tx.try_send(value)?;
        self.notify.iter().for_each(|n| n.notify_one());
        Ok(())
    }
}
impl<T> Drop for NotifySender<T> {
    fn drop(&mut self) {
        self.tx.take();
        self.notify.iter().for_each(|n| n.notify_one());
    }
}

fn record_sync(core: &Core, through: u64, start: Instant) {
    core.stats
        .observe_wal_sync(start.elapsed().as_nanos() as u64);
    core.stats.durable.fetch_max(through, Release);
}

pub(super) fn flush_one(core: &Core, task: Flush, previous: &mut Instant) -> Result<()> {
    let start = Instant::now();
    if let Some(defs) = &task.defs {
        zm_core::io_uring::fdatasync_ordered_pair(defs, &task.file)
            .map_err(|e| anyhow::Error::new(e).context("periodic dictionary/WAL sync failed"))?;
        core.record_defs_durable(task.defs_epoch, task.defs_through);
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
    defs_epoch: u64,
    defs_enqueued: u64,
    defs_synced_local: u64,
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
        let (submitted, defs_len, now) = (
            core.stats.recovered.load(Relaxed),
            defs.length,
            Instant::now(),
        );
        Self {
            core,
            wal,
            defs,
            defs_epoch: 0,
            defs_enqueued: defs_len,
            defs_synced_local: defs_len,
            defs_compacted_series: 0,
            number,
            last,
            records: wal::Encoder::default(),
            run: Vec::new(),
            definitions: Vec::new(),
            indexed: false,
            submitted,
            synced: submitted,
            last_sync: now,
            rotated: now,
            seals,
            merge_wake,
            periodic,
            scratch: Buffers::default(),
            overlap: Vec::new(),
        }
    }

    #[inline]
    fn mark_defs_synced(&mut self) {
        let len = self.defs.length;
        self.core.record_defs_durable(self.defs_epoch, len);
        (self.defs_synced_local, self.defs_enqueued) = (len, len);
    }

    #[inline]
    fn defs_are_durable(&mut self) -> bool {
        if self.defs_synced_local >= self.defs.length {
            return true;
        }
        if self.core.is_defs_durable(self.defs_epoch, self.defs.length) {
            self.defs_synced_local = self.defs.length;
            return true;
        }
        false
    }

    pub(super) fn sync(&mut self) -> Result<()> {
        let (need_defs, need_wal) = (
            !self.defs_are_durable(),
            self.core.stats.durable.load(Acquire) < self.submitted,
        );
        if need_defs && need_wal && !super::journal::fault_injection_active() {
            let start = Instant::now();
            self.defs.sync_pair_with(&self.wal)?;
            self.mark_defs_synced();
            record_sync(&self.core, self.submitted, start);
            (self.synced, self.last_sync) = (self.submitted, Instant::now());
            return Ok(());
        }
        if need_defs {
            self.defs.sync()?;
            self.mark_defs_synced();
        }
        if need_wal {
            let start = Instant::now();
            self.wal.sync()?;
            record_sync(&self.core, self.submitted, start);
            (self.synced, self.last_sync) = (self.submitted, Instant::now());
        }
        Ok(())
    }

    fn maybe_compact_series_log(&mut self) -> Result<()> {
        let series = self.last.len();
        if self.core.replicated
            || self.core.exporting.load(Acquire)
            || self.defs.length < 128 * 1024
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
        self.defs_epoch = self.defs_epoch.wrapping_add(1);
        (
            self.defs_synced_local,
            self.defs_enqueued,
            self.defs_compacted_series,
        ) = (after, after, series);
        self.core.reset_defs_durable(self.defs_epoch, after);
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
        self.core.persist_exemplars();
        if explicit {
            self.maybe_compact_series_log()?;
        }
        if self.core.view.read().limit == 0 {
            if explicit {
                self.core.compact_l0_epoch.fetch_add(1, Release);
                self.merge_wake.iter().for_each(MergeWake::wake);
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
            (state.limit, state.head_min) = (0, i64::MAX);
            state.frozen.push((n, old.clone()));
            old
        };
        (self.number, self.wal, self.rotated) = (n + 1, log, Instant::now());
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
        if self.core.stopping.load(Acquire) {
            return Ok(());
        }
        if let Some(tx) = &self.periodic
            && (self.synced < self.submitted || self.defs_enqueued < self.defs.length)
            && self.last_sync.elapsed() >= self.core.config.flush_interval
        {
            let defs_target = self.defs.length;
            let defs = (self.defs_enqueued < defs_target)
                .then(|| self.defs.sync_handle())
                .transpose()?;
            let task = Flush {
                defs,
                defs_epoch: self.defs_epoch,
                defs_through: defs_target,
                file: self.wal.sync_handle()?,
                through: self.submitted,
            };
            match tx.try_send(task) {
                Ok(()) => {
                    (self.defs_enqueued, self.synced, self.last_sync) =
                        (defs_target, self.submitted, Instant::now())
                }
                Err(TrySendError::Full(_)) => {
                    self.core.stats.wal_periodic_missed.fetch_add(1, Relaxed);
                }
                Err(TrySendError::Disconnected(_)) => bail!("WAL sync worker stopped"),
            }
        }
        let rotate = !self.seals.is_full() && {
            let v = self.core.view.read();
            v.limit >= self.core.config.checkpoint_points
                || (v.limit > 0
                    && (self.rotated.elapsed() >= self.core.config.checkpoint_interval
                        || self.wal.length >= 1 << 30))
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
        let (Some(rate), Some(bucket)) = (rate, births.as_mut()) else {
            return maximum;
        };
        let second = received.div_euclid(1000);
        if second > bucket.0 {
            *bucket = (second, 0);
        }
        let (shard, shards) = (
            core.config.identity.as_ref().map_or(0, |i| i.shard),
            core.config.shards.max(1),
        );
        let share = crate::tenant::share(
            rate,
            (shard.wrapping_add(bucket.0.rem_euclid(shards as i64) as u32)) % shards,
            shards,
        );
        maximum.min(before.saturating_add(share.saturating_sub(bucket.1) as usize))
    }

    fn resolve_last(
        &mut self,
        snapshot: &Snapshot,
        head: &Head,
        id: SeriesId,
        p: SampleRef<'_>,
    ) -> Result<Last> {
        self.last.resolve(id, p.ts, p.is_delta(), |sid| {
            Ok::<_, anyhow::Error>(
                snapshot
                    .latest_for_write(head, sid, &mut self.scratch, &mut self.overlap)?
                    .map_or_else(Last::default, |pt| last_from_sample(pt.as_ref())),
            )
        })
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
        cardinality: &CardinalityConfig,
        preprobed: Option<&PreprobedLate>,
    ) -> Result<Option<SummaryReject>> {
        let (mut needed, mut seen_new, mut seen_ex, mut pending_card) = (
            cat.len(),
            smallvec::SmallVec::<[(u64, &[u8], SampleRef<'_>); 8]>::new(),
            smallvec::SmallVec::<[(SeriesId, SampleRef<'_>); 8]>::new(),
            PendingCardinality::default(),
        );
        for member in &batch.points[range] {
            let point = batch.sample(member);
            if point.ts < cutoff {
                return Ok(Some(SummaryReject::Message(
                    "sample is outside the backfill window",
                )));
            }
            let key_bytes = batch.key_bytes(member.key);
            if let Some(id) = member
                .key
                .resolved()
                .or_else(|| cat.find(member.key.hash, key_bytes))
            {
                if let Some(msg) = check_intra_batch(
                    seen_ex
                        .iter()
                        .filter_map(|&(sid, prev)| (sid == id).then_some(prev)),
                    point,
                ) {
                    return Ok(Some(SummaryReject::Message(msg)));
                }
                seen_ex.push((id, point));
                let last = self.resolve_last(snapshot, head, id, point)?;
                if let Check::Reject(msg) = check_against_last(
                    snapshot,
                    head,
                    id,
                    point,
                    &last,
                    preprobed,
                    &mut self.scratch,
                    &mut self.overlap,
                )? {
                    return Ok(Some(SummaryReject::Message(msg)));
                }
            } else {
                let mut key_seen = false;
                for &(h, bytes, prev) in &seen_new {
                    if h == member.key.hash && bytes == key_bytes {
                        key_seen = true;
                        if let Some(msg) = check_intra_batch(std::iter::once(prev), point) {
                            return Ok(Some(SummaryReject::Message(msg)));
                        }
                    }
                }
                if !key_seen {
                    if let Err(rej) = check_series_cardinality(
                        cat,
                        key_bytes,
                        cardinality,
                        Some(&mut pending_card),
                        true,
                    ) {
                        return Ok(Some(SummaryReject::Cardinality(rej)));
                    }
                    needed += 1;
                }
                seen_new.push((member.key.hash, key_bytes, point));
            }
        }
        Ok((needed > limit).then_some(SummaryReject::Message("active series limit reached")))
    }

    fn preregister_batch<const REPLICATED: bool>(
        &mut self,
        cat: &mut RwLockUpgradableReadGuard<'_, crate::catalog::Catalog>,
        batch: &Batch,
        cutoff: i64,
        limit: usize,
        cardinality: &CardinalityConfig,
        created: &mut Vec<usize>,
    ) -> Result<Vec<PreSlot>> {
        let (mut uniq, mut pt_slot, mut last_key) = (
            Vec::<(usize, u64, &[u8])>::new(),
            Vec::with_capacity(batch.points.len()),
            None::<(*const u8, usize)>,
        );
        for (i, item) in batch.points.iter().enumerate() {
            if item.key.resolved().is_some() || item.ts < cutoff {
                pt_slot.push(u32::MAX);
                continue;
            }
            let key = batch.key_bytes(item.key);
            let cur_key = (key.as_ptr(), key.len());
            if last_key != Some(cur_key) {
                last_key = Some(cur_key);
                uniq.push((i, item.key.hash, key));
            }
            pt_slot.push((uniq.len() - 1) as u32);
        }
        if uniq.is_empty() {
            return Ok(Vec::new());
        }
        let queries: Vec<_> = uniq.iter().map(|&(_, h, k)| (h, k)).collect();
        let mut resolved = cat.find_batch(&queries);
        let (avail, mut missing, mut idx, mut mmap) = (
            limit.saturating_sub(cat.len()),
            Vec::<(usize, u64, &[u8])>::new(),
            hashbrown::HashTable::<usize>::new(),
            vec![None; uniq.len()],
        );
        let mut card_pending = PendingCardinality::default();
        let mut rej_unique: Vec<(u64, &[u8], CardinalityReject)> = Vec::new();
        let mut rej_idx = hashbrown::HashTable::<usize>::new();
        let mut rej_map: Vec<Option<usize>> = vec![None; uniq.len()];
        let enforce_card = cardinality.is_active();
        for (u, (&(pt_i, h, k), slot)) in uniq.iter().zip(&resolved).enumerate() {
            if slot.is_some() {
                continue;
            }
            if let Some(&m) = idx.find(h, |&m| missing[m].1 == h && missing[m].2 == k) {
                mmap[u] = Some(m);
            } else if enforce_card
                && let Some(&r) = rej_idx.find(h, |&r| rej_unique[r].0 == h && rej_unique[r].1 == k)
            {
                rej_map[u] = Some(r);
            } else if enforce_card
                && let Err(rej) = check_series_cardinality(
                    cat,
                    k,
                    cardinality,
                    Some(&mut card_pending),
                    missing.len() < avail,
                )
            {
                let r = rej_unique.len();
                rej_unique.push((h, k, rej));
                rej_idx.insert_unique(h, r, |&r| rej_unique[r].0);
                rej_map[u] = Some(r);
            } else if missing.len() < avail {
                let m = missing.len();
                missing.push((pt_i, h, k));
                idx.insert_unique(h, m, |&m| missing[m].1);
                mmap[u] = Some(m);
            }
        }
        if !missing.is_empty() {
            let to_insert: Vec<_> = missing.iter().map(|&(_, h, k)| (h, k)).collect();
            let inserted =
                RwLockUpgradableReadGuard::with_upgraded(cat, |w| w.insert_batch(&to_insert))?;
            for (&(pt_i, _, k), &sid) in missing.iter().zip(&inserted) {
                if sid as usize >= self.last.len() {
                    if REPLICATED {
                        created.push(pt_i);
                    }
                    dictionary::define(&mut self.definitions, k);
                    self.last.push();
                }
            }
            for (u, m) in mmap.into_iter().enumerate() {
                if let Some(m) = m {
                    resolved[u] = Some(inserted[m]);
                }
            }
        }
        Ok(pt_slot
            .into_iter()
            .map(|u| {
                if u == u32::MAX {
                    return PreSlot::Unresolved;
                }
                let ui = u as usize;
                if let Some(id) = resolved[ui] {
                    PreSlot::Resolved(id)
                } else if let Some(r) = rej_map[ui] {
                    PreSlot::Rejected(rej_unique[r].2.clone())
                } else {
                    PreSlot::Unresolved
                }
            })
            .collect())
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
        let Some((latest, page_fresh)) =
            self.last
                .run_slice_mut(id, (batch.len() - i).min(wal::MAX_RUN), ts)
        else {
            return (1, false);
        };
        let input = &batch.points[i..i + latest.len()];
        let all_fresh = |s: &[Last]| {
            s.iter()
                .all(|l| is_unresolved(*l) || (l.ts < ts && l.sub_ns == 0 && l.flags == 0))
        };
        let mut mask = 0;
        let fresh = if REPLICATED {
            crate::kernel::write::replica_gather(input, id, ts, latest, &mut self.run)
                || (page_fresh && self.run.len() >= 16 && all_fresh(&latest[..self.run.len()]))
        } else {
            mask = crate::kernel::write::gather(input, id, ts, &mut self.run);
            self.run.len() >= 16
                && (crate::kernel::write::fresh(&latest[..self.run.len()], ts)
                    || (page_fresh && all_fresh(&latest[..self.run.len()])))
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

    fn persist_wal_sync(&mut self, inserted: u64, wal_before: u64, start: Instant) {
        self.core
            .stats
            .wal_appended
            .fetch_add(self.wal.length - wal_before, Relaxed);
        self.submitted += inserted;
        record_sync(&self.core, self.submitted, start);
        (self.synced, self.last_sync) = (self.submitted, Instant::now());
    }

    fn persist_commit<const REPLICATED: bool>(&mut self, core: &Core, inserted: u64) -> Result<()> {
        let (new_points, has_defs) = (inserted != 0, !self.definitions.is_empty());
        let sync_mode = !REPLICATED && core.config.wal == WalMode::Sync;
        let fused = sync_mode && !super::journal::fault_injection_active();
        if has_defs {
            if fused && let Some(df) = dictionary::encode_single_frame(&self.definitions, true)? {
                if new_points {
                    let (before, start) = (self.wal.length, Instant::now());
                    Journal::append_pair_synced(
                        &mut self.defs,
                        &df,
                        &mut self.wal,
                        self.records.frame(),
                    )?;
                    self.mark_defs_synced();
                    self.persist_wal_sync(inserted, before, start);
                    return Ok(());
                }
                self.defs.append_and_sync(&df)?;
                self.mark_defs_synced();
                return Ok(());
            }
            dictionary::append(
                &mut self.defs,
                &self.definitions,
                !REPLICATED || self.indexed,
            )?;
            #[cfg(feature = "fault-injection")]
            super::crash_at("dictionary_before_sync");
            if sync_mode {
                self.defs.sync()?;
                self.mark_defs_synced();
            }
        }
        if REPLICATED {
            self.submitted += inserted;
        } else if new_points {
            let (before, start) = (self.wal.length, Instant::now());
            if fused && self.defs_are_durable() {
                self.wal.append_and_sync(self.records.frame())?;
                self.persist_wal_sync(inserted, before, start);
            } else {
                self.wal.append(self.records.frame())?;
                self.core
                    .stats
                    .wal_appended
                    .fetch_add(self.wal.length - before, Relaxed);
                self.submitted += inserted;
                if sync_mode {
                    self.sync()?;
                }
                #[cfg(feature = "fault-injection")]
                super::crash_at("wal_before_publish");
            }
        }
        Ok(())
    }

    /// Pre-probe immutable segments in ONE batched cached `visit_pages` pass per overlapping
    /// segment BEFORE acquiring `head.write()`, eliminating per-sample uncached page reads.
    fn preprobe_late_segments(
        &mut self,
        snapshot: &Snapshot,
        writes: &[Write<impl std::borrow::Borrow<Batch>, impl Sized>],
        window: i64,
    ) -> Result<Option<PreprobedLate>> {
        if snapshot.state.segments.is_empty() {
            return Ok(None);
        }
        let (mut seg_min, mut seg_max) = (i64::MAX, i64::MIN);
        for seg in &snapshot.state.segments {
            if seg.part.count > 0 {
                seg_min = seg_min.min(seg.part.min);
                seg_max = seg_max.max(seg.part.max);
            }
        }
        if seg_min > seg_max {
            return Ok(None);
        }
        let core = &snapshot.core;
        let floor_sealed = snapshot
            .state
            .retained_from
            .max(core.sealed_before.load(Relaxed));
        let vis = snapshot.state.series;
        let mut probed: Vec<(SeriesId, i64)> = Vec::new();
        {
            let mut cat_guard = None;
            for request in writes {
                let cutoff = request.received.saturating_sub(window).max(floor_sealed);
                if seg_max < cutoff {
                    continue;
                }
                let batch = request.batch.borrow();
                for item in &batch.points {
                    if item.ts < cutoff || item.ts < seg_min || item.ts > seg_max {
                        continue;
                    }
                    if batch.sample(item).is_delta() {
                        continue;
                    }
                    let id = match item.key.resolved() {
                        Some(id) => id,
                        None => {
                            let cat = cat_guard.get_or_insert_with(|| core.catalog.read());
                            match cat.find(item.key.hash, batch.key_bytes(item.key)) {
                                Some(id) => id,
                                None => continue,
                            }
                        }
                    };
                    if (id as usize) < vis && self.last.might_need_segment_probe(id, item.ts) {
                        probed.push((id, item.ts));
                    }
                }
            }
        }
        if probed.is_empty() {
            return Ok(None);
        }
        probed.sort_unstable();
        probed.dedup();
        let mut probe_ids = Vec::new();
        let mut probe_ts = Vec::with_capacity(probed.len());
        let mut id_ranges = Vec::new();
        let (mut min_ts, mut max_ts) = (i64::MAX, i64::MIN);
        let mut idx = 0usize;
        while idx < probed.len() {
            let sid = probed[idx].0;
            let start = probe_ts.len();
            while idx < probed.len() && probed[idx].0 == sid {
                let t = probed[idx].1;
                min_ts = min_ts.min(t);
                max_ts = max_ts.max(t);
                probe_ts.push(t);
                idx += 1;
            }
            probe_ids.push(sid);
            id_ranges.push((start, probe_ts.len()));
        }
        let mut hits: HashMap<(SeriesId, i64), SmallVec<[Point; 1]>> = HashMap::new();
        let mut col_hits = Vec::new();
        for seg in &snapshot.state.segments {
            if seg.part.max < min_ts || seg.part.min > max_ts {
                continue;
            }
            core.blocks.visit_pages(
                seg,
                &probe_ids,
                (min_ts, max_ts),
                &mut self.scratch,
                &core.stats,
                &|| Ok(()),
                true,
                |page, p_idx, ks, ks_len| {
                    let mut mini_cur = MiniCursor::default();
                    for_each_matching_col(
                        PageRef::from_cached(page),
                        &probe_ids,
                        ks,
                        ks_len,
                        |k, col| {
                            let (a, b) = id_ranges[k];
                            let ts_slice = &probe_ts[a..b];
                            if ts_slice[0] > p_idx.hi || *ts_slice.last().unwrap() < p_idx.lo {
                                return Ok(());
                            }
                            col_hits.clear();
                            page.probe_col_ts_sorted(col, &mut mini_cur, ts_slice, &mut col_hits)?;
                            let sid = probe_ids[k];
                            for pt in col_hits.drain(..) {
                                hits.entry((sid, pt.ts)).or_default().push(pt);
                            }
                            Ok(())
                        },
                    )
                },
            )?;
        }
        Ok(Some(PreprobedLate { probed, hits }))
    }

    pub(super) fn commit<const REPLICATED: bool>(
        &mut self,
        writes: &mut [Write<impl std::borrow::Borrow<Batch>, impl Sized>],
        created: &mut Vec<usize>,
    ) -> Result<()> {
        let snapshot = self.core.snapshot();
        let core = &snapshot.core;
        let _order = (!core.config.tiers.is_empty()).then(|| core.ordered.lock());
        let window = core.config.backfill_window.as_millis() as i64;
        let preprobed = self.preprobe_late_segments(&snapshot, writes, window)?;
        let rate = core.config.quotas.new_series_per_second;
        let mut births = rate.map(|_| core.manifest.lock().births);
        let cardinality = core.controls.read().cardinality.clone();
        let (mut cat, mut head) = (core.catalog.upgradable_read(), snapshot.state.head.write());
        let maximum = core
            .config
            .series_reservation
            .unwrap_or(usize::MAX)
            .min(core.config.max_series);
        self.definitions.clear();
        self.records.clear();
        let (mut inserted, mut first_insert, mut metadata_changed, mut type_changes) =
            (0u64, i64::MAX, false, Vec::new());
        for request in writes.iter_mut() {
            let (before, batch) = (cat.len(), request.batch.borrow());
            let limit =
                Self::series_limit(core, before, maximum, request.received, rate, &mut births);
            let cutoff = request
                .received
                .saturating_sub(window)
                .max(snapshot.state.retained_from)
                .max(core.sealed_before.load(Relaxed));
            let pre = if batch.summaries.is_empty() {
                self.preregister_batch::<REPLICATED>(
                    &mut cat,
                    batch,
                    cutoff,
                    limit,
                    &cardinality,
                    created,
                )?
            } else {
                Vec::new()
            };
            let result = &mut request.outcome;
            let (mut cached, mut summaries, mut skip) =
                (None, batch.summaries.iter().peekable(), 0usize);
            let mut next_run = if batch.summaries.is_empty() && batch.len() >= 16 {
                0
            } else {
                batch.len()
            };
            let mut points = batch.points.iter().enumerate();
            while let Some((i, item)) = points.next() {
                if i < skip {
                    continue;
                }
                if let Some(range) = summaries.next_if(|r| r.start == i)
                    && let Some(rej) = self.validate_summary(
                        &snapshot,
                        &cat,
                        &head,
                        batch,
                        range.clone(),
                        cutoff,
                        limit,
                        &cardinality,
                        preprobed.as_ref(),
                    )?
                {
                    match rej {
                        SummaryReject::Message(msg) => result.reject(i, msg),
                        SummaryReject::Cardinality(crej) => {
                            crej.record(core, request.received);
                            result.reject(i, crej.reason());
                        }
                    }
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
                } else if let Some(PreSlot::Resolved(id)) = pre.get(i) {
                    *id
                } else if let Some(PreSlot::Rejected(rej)) = pre.get(i) {
                    rej.record(core, request.received);
                    result.reject(i, rej.reason());
                    continue;
                } else {
                    let key = batch.key_bytes(item.key);
                    let id = if let Some((prior, id)) = cached
                        && std::ptr::eq(prior, key.as_ptr())
                    {
                        id
                    } else if let Some(id) = cat.find(item.key.hash, key) {
                        id
                    } else {
                        if let Err(rej) =
                            check_series_cardinality(&cat, key, &cardinality, None, false)
                        {
                            rej.record(core, request.received);
                            result.reject(i, rej.reason());
                            continue;
                        }
                        if cat.len() >= limit {
                            result.reject(i, "active series limit reached");
                            continue;
                        }
                        let mut write = RwLockUpgradableReadGuard::upgrade(cat);
                        let id = write.insert(item.key.hash, key)?;
                        cat = RwLockWriteGuard::downgrade_to_upgradable(write);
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
                let last = self.resolve_last(&snapshot, &head, id, p)?;
                let late = !is_empty_last(last) && p.ts < last.ts;
                match check_against_last(
                    &snapshot,
                    &head,
                    id,
                    p,
                    &last,
                    preprobed.as_ref(),
                    &mut self.scratch,
                    &mut self.overlap,
                )? {
                    Check::Reject(reason) => {
                        result.reject(i, reason);
                        continue;
                    }
                    Check::Duplicate => result.duplicate += 1,
                    Check::Accept => {
                        first_insert = first_insert.min(p.ts);
                        if !REPLICATED {
                            self.records.push(id, p, late);
                        }
                        head.append(id, p, late);
                        if !late {
                            self.last.set(id, last_from_sample(p));
                        }
                        result.inserted += 1;
                        result.late += usize::from(late);
                    }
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
                    RwLockUpgradableReadGuard::with_upgraded(&mut cat, |w| {
                        w.metadata.insert(name.clone(), meta.clone());
                    });
                }
            }
        }
        let (limit, min, series) = (head.len(), head.min, cat.len());
        let metadata = metadata_changed.then(|| Arc::new(cat.metadata.clone()));
        drop((head, cat));
        if let Some(bucket) = births
            && series > snapshot.state.series
        {
            let mut m = core.manifest.lock();
            m.births = bucket;
            if !REPLICATED {
                m.publish(&core.config.data_dir)?;
            }
        }
        let mut manifest = (!type_changes.is_empty()).then(|| core.manifest.lock());
        let cuts = manifest
            .as_mut()
            .map(|m| {
                core.tiers
                    .prepare_type_changes(&core.config, m, &type_changes)
            })
            .transpose()?
            .unwrap_or_default();
        self.persist_commit::<REPLICATED>(core, inserted)?;
        let (new_points, has_defs) = (inserted != 0, !self.definitions.is_empty());
        if new_points || has_defs {
            let mut pub_v = core.view.write();
            pub_v.version += 1;
            if REPLICATED {
                let v = pub_v.version;
                Arc::make_mut(&mut pub_v.prefixes)
                    .change(if has_defs { i64::MIN } else { first_insert }, v);
            }
            let before = first_insert.saturating_sub(5_000);
            if first_insert < pub_v.unchanged_before || has_defs {
                (pub_v.range_epoch, pub_v.unchanged_before) = (pub_v.version, before);
            } else {
                pub_v.unchanged_before = pub_v.unchanged_before.max(before);
            }
            (pub_v.limit, pub_v.head_min, pub_v.series) = (limit, min, series);
            if let Some(meta) = metadata {
                super::rollup::Manager::publish_type_changes(&mut pub_v.rollups, &cuts);
                pub_v.metadata = meta;
            }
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
        let (mut pending, mut group) = (None, Vec::new());
        loop {
            ensure!(self.core.failure.lock().is_none(), "storage worker failed");
            self.maintenance()?;
            let wait = if self.submitted > self.synced || self.defs_enqueued < self.defs.length {
                self.core
                    .config
                    .flush_interval
                    .saturating_sub(self.last_sync.elapsed())
                    .min(Duration::from_millis(250))
            } else {
                Duration::from_millis(250)
            };
            let cmd = match pending.take() {
                Some(c) => c,
                None => match rx.recv_timeout(wait) {
                    Ok(c) => c,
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
            && !self.core.stopping.load(Acquire)
            && (self.submitted > self.synced || !self.defs_are_durable())
            && self.last_sync.elapsed() >= self.core.config.flush_interval
        {
            self.sync()?;
        }
        self.maintenance()?;
        match pending.take().or_else(|| rx.try_recv().ok()) {
            Some(cmd) => self.dispatch(cmd, rx, pending, &mut Vec::new()),
            None => Ok(false),
        }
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
                    let msg = format!("{e:#}");
                    self.core.fail(e);
                    let _ = reply.send(Err(msg));
                    return Ok(false);
                }
            },
            Command::Write(w) => {
                let (mut n, mut bytes, gathering, until) = (
                    w.batch.len(),
                    w.cost,
                    Instant::now(),
                    self.last_sync + Duration::from_millis(4),
                );
                group.push(*w);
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
                let (stats, ns) = (&self.core.stats, start.elapsed().as_nanos() as u64);
                stats.commits.fetch_add(1, Relaxed);
                stats.commit_ns.fetch_add(ns, Relaxed);
                stats.commit_max_ns.fetch_max(ns, Relaxed);
                stats.queued.fetch_sub(group.len(), Relaxed);
                stats.queued_bytes.fetch_sub(bytes, Relaxed);
                if let Err(e) = result {
                    let msg = format!("{e:#}");
                    self.core.fail(e);
                    group.drain(..).for_each(|w| {
                        let _ = w.reply.send(Err(msg.clone()));
                    });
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

fn check_sample_pair(prev: SampleRef<'_>, p: SampleRef<'_>) -> Check {
    if prev.is_delta() != p.is_delta() {
        return Check::Reject("series temporality changed");
    }
    if p.is_delta() && (p.flags() ^ prev.flags()) & HISTOGRAM != 0 {
        return Check::Reject("delta stream changed sample type");
    }
    if prev == p {
        return Check::Duplicate;
    }
    if prev.ts == p.ts {
        return Check::Reject("conflicting timestamp");
    }
    if p.is_delta() && prev.end_ns() > p.start_ns() as i128 && p.end_ns() > prev.start_ns() as i128
    {
        return Check::Reject("overlapping delta interval");
    }
    Check::Accept
}

fn check_intra_batch<'a>(
    priors: impl Iterator<Item = SampleRef<'a>>,
    point: SampleRef<'a>,
) -> Option<&'static str> {
    priors
        .filter_map(|prev| match check_sample_pair(prev, point) {
            Check::Reject(msg) => Some(msg),
            _ => None,
        })
        .next()
}

struct PreprobedLate {
    probed: Vec<(SeriesId, i64)>,
    hits: HashMap<(SeriesId, i64), SmallVec<[Point; 1]>>,
}
impl PreprobedLate {
    #[inline]
    fn was_probed(&self, id: SeriesId, ts: i64) -> bool {
        self.probed.binary_search(&(id, ts)).is_ok()
    }
    #[inline]
    fn hits_for(&self, id: SeriesId, ts: i64) -> &[Point] {
        self.hits.get(&(id, ts)).map_or(&[], SmallVec::as_slice)
    }
}

#[allow(clippy::too_many_arguments)]
fn check_against_last(
    snapshot: &Snapshot,
    head: &Head,
    id: SeriesId,
    p: SampleRef<'_>,
    last: &Last,
    preprobed: Option<&PreprobedLate>,
    buf: &mut Buffers,
    rows: &mut Vec<Point>,
) -> Result<Check> {
    if is_empty_last(*last) {
        return Ok(Check::Accept);
    }
    if p.is_delta() != last.is_delta() {
        return Ok(Check::Reject("series temporality changed"));
    }
    if p.is_delta() && last.is_delta() && (p.flags() ^ last.flags as u8) & HISTOGRAM != 0 {
        return Ok(Check::Reject("delta stream changed sample type"));
    }
    if p.ts > last.ts {
        return Ok(if p.is_delta() && (p.start_ns() as i128) < last.end_ns() {
            Check::Reject("overlapping delta interval")
        } else {
            Check::Accept
        });
    }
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
    if !p.is_delta()
        && let Some(pre) = preprobed
        && pre.was_probed(id, p.ts)
    {
        for v in rows.iter().chain(pre.hits_for(id, p.ts)) {
            match check_sample_pair(v.as_ref(), p) {
                Check::Accept => {}
                other => return Ok(other),
            }
        }
        return Ok(Check::Accept);
    }
    if (id as usize) < snapshot.state.series {
        let target = [p.ts];
        let ids = [id];
        for seg in &snapshot.state.segments {
            if seg.part.max < lo || seg.part.min > hi || !seg.has_overlapping_page(id, lo, hi) {
                continue;
            }
            snapshot.core.blocks.visit_pages(
                seg,
                &ids,
                (lo, hi),
                buf,
                &snapshot.core.stats,
                &|| Ok(()),
                false,
                |page, _, ks, ks_len| {
                    if !p.is_delta() {
                        let mut mini_cur = MiniCursor::default();
                        for_each_matching_col(
                            PageRef::from_cached(page),
                            &ids,
                            ks,
                            ks_len,
                            |_, col| page.probe_col_ts_sorted(col, &mut mini_cur, &target, rows),
                        )
                    } else {
                        decode_raw_page_points(
                            PageRef::from_cached(page),
                            &ids,
                            ks,
                            ks_len,
                            (lo, hi),
                            std::slice::from_mut(rows),
                            false,
                        )
                    }
                },
            )?;
        }
        if p.is_delta()
            && lo < snapshot.state.retained_from
            && let Some(prefix) = &snapshot.state.boundary
            && prefix.part.max >= lo
            && prefix.part.min <= hi
            && prefix.has_overlapping_page(id, lo, hi)
        {
            snapshot.core.blocks.visit_pages(
                prefix,
                &ids,
                (lo, hi),
                buf,
                &snapshot.core.stats,
                &|| Ok(()),
                false,
                |page, _, ks, ks_len| {
                    decode_raw_page_points(
                        PageRef::from_cached(page),
                        &ids,
                        ks,
                        ks_len,
                        (lo, hi),
                        std::slice::from_mut(rows),
                        false,
                    )
                },
            )?;
        }
    }
    for v in rows {
        match check_sample_pair(v.as_ref(), p) {
            Check::Accept => {}
            other => return Ok(other),
        }
    }
    Ok(Check::Accept)
}

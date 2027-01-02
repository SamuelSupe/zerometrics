use crate::{catalog::StatEntry, config::CardinalityConfig};
use hashbrown::HashMap;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed},
};

const MAX_TRACKED_OFFENDERS: usize = 256;
const MAX_RECENT_EVENTS: usize = 64;

const SYNC_MS: [u64; 12] = [1, 2, 4, 8, 16, 32, 50, 100, 250, 500, 1000, 2000];

/// Common millisecond bounds for standalone WAL and replicated journal I/O.
#[derive(Default)]
pub struct SyncBuckets([AtomicU64; SYNC_MS.len() + 1]);

impl SyncBuckets {
    pub fn observe(&self, ns: u64) {
        self.0[SYNC_MS.partition_point(|ms| ms * 1_000_000 < ns)].fetch_add(1, Relaxed);
    }
    pub fn cumulative(&self) -> impl Iterator<Item = (Option<u64>, u64)> + '_ {
        let mut total = 0;
        self.0.iter().enumerate().map(move |(i, bin)| {
            total += bin.load(Relaxed);
            (SYNC_MS.get(i).copied(), total)
        })
    }
}

macro_rules! define_stats {
    (
        u64: [$($u64_f:ident),* $(,)?],
        i64: [$($i64_f:ident),* $(,)?],
        usize: [$($usz_f:ident),* $(,)?],
    ) => {
        #[derive(Default)]
        pub struct Stats {
            $(pub $u64_f: AtomicU64,)*
            $(pub $i64_f: AtomicI64,)*
            $(pub $usz_f: AtomicUsize,)*
            wal_sync_buckets: SyncBuckets,
        }
    };
}

define_stats! {
    u64: [
        written, recovered, durable, defs_durable, duplicates, rejected, late, wal_bytes,
        wal_appended, group_wait_ns, group_wait_max_ns, wal_syncs, wal_sync_ns, wal_sync_max_ns,
        wal_periodic_gap_ns, wal_periodic_max_gap_ns, wal_periodic_missed, commits, commit_ns,
        commit_max_ns, rotation_max_ns, checkpoint, checkpoint_count, merges, busy, write_errors,
        queries, batch_queries, batch_fallbacks, query_block_hits, query_block_misses,
        query_errors, query_ns, startup_ms,
        exemplars_ingested, exemplars_dropped, exemplars_rejected,
        cardinality_rejected_metric, cardinality_rejected_label, cardinality_rejected_shape,
    ],
    i64: [last_write_ms],
    usize: [queued, queued_bytes, active_batch, exemplars_stored],
}

impl Stats {
    pub(super) fn observe_wal_sync(&self, ns: u64) {
        self.wal_sync_buckets.observe(ns);
        self.wal_syncs.fetch_add(1, Relaxed);
        self.wal_sync_ns.fetch_add(ns, Relaxed);
        self.wal_sync_max_ns.fetch_max(ns, Relaxed);
    }
    pub fn wal_sync_histogram(&self) -> impl Iterator<Item = (Option<u64>, u64)> + '_ {
        self.wal_sync_buckets.cumulative()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CardinalityRejectionEvent {
    pub kind: String,
    pub target: String,
    pub reason: String,
    pub timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CardinalityStatus {
    pub limits: CardinalityConfig,
    pub rejected_metric: u64,
    pub rejected_label: u64,
    pub rejected_shape: u64,
    pub rejected_total: u64,
    pub top_offending_metrics: Vec<StatEntry>,
    pub top_offending_labels: Vec<StatEntry>,
    pub recent_rejections: Vec<CardinalityRejectionEvent>,
}

#[derive(Default)]
pub(super) struct CardinalityTracker {
    offending_metrics: HashMap<String, u64>,
    offending_labels: HashMap<String, u64>,
    recent: VecDeque<CardinalityRejectionEvent>,
}

impl CardinalityTracker {
    fn bump_bounded(map: &mut HashMap<String, u64>, key: &str) {
        if let Some(cnt) = map.get_mut(key) {
            *cnt = cnt.saturating_add(1);
            return;
        }
        if map.len() >= MAX_TRACKED_OFFENDERS
            && let Some(evict) = map.iter().min_by_key(|&(_, &c)| c).map(|(k, _)| k.clone())
        {
            map.remove(&evict);
        }
        map.insert(key.to_owned(), 1);
    }

    pub(super) fn record_metric(&mut self, metric: &str, reason: &str, ts_ms: i64) {
        Self::bump_bounded(&mut self.offending_metrics, metric);
        self.push_event("metric", metric, reason, ts_ms);
    }

    pub(super) fn record_label(&mut self, label: &str, reason: &str, ts_ms: i64) {
        Self::bump_bounded(&mut self.offending_labels, label);
        self.push_event("label", label, reason, ts_ms);
    }

    pub(super) fn record_shape(&mut self, metric: &str, reason: &str, ts_ms: i64) {
        if !metric.is_empty() {
            Self::bump_bounded(&mut self.offending_metrics, metric);
        }
        self.push_event("shape", metric, reason, ts_ms);
    }

    fn push_event(&mut self, kind: &str, target: &str, reason: &str, ts_ms: i64) {
        if self.recent.len() >= MAX_RECENT_EVENTS {
            self.recent.pop_front();
        }
        self.recent.push_back(CardinalityRejectionEvent {
            kind: kind.to_owned(),
            target: target.to_owned(),
            reason: reason.to_owned(),
            timestamp_ms: ts_ms,
        });
    }

    pub(super) fn snapshot(
        &self,
        limits: CardinalityConfig,
        stats: &Stats,
        top_n: usize,
    ) -> CardinalityStatus {
        let top = |map: &HashMap<String, u64>| -> Vec<StatEntry> {
            let mut v: Vec<StatEntry> = map
                .iter()
                .map(|(k, &val)| StatEntry {
                    name: k.clone(),
                    value: val,
                })
                .collect();
            v.sort_unstable_by(|a, b| b.value.cmp(&a.value).then_with(|| a.name.cmp(&b.name)));
            v.truncate(top_n);
            v
        };
        let rejected_metric = stats.cardinality_rejected_metric.load(Relaxed);
        let rejected_label = stats.cardinality_rejected_label.load(Relaxed);
        let rejected_shape = stats.cardinality_rejected_shape.load(Relaxed);
        CardinalityStatus {
            limits,
            rejected_metric,
            rejected_label,
            rejected_shape,
            rejected_total: rejected_metric
                .saturating_add(rejected_label)
                .saturating_add(rejected_shape),
            top_offending_metrics: top(&self.offending_metrics),
            top_offending_labels: top(&self.offending_labels),
            recent_rejections: self.recent.iter().cloned().collect(),
        }
    }
}

macro_rules! define_overview {
    ($($f:ident : $t:ty),* $(,)?) => {
        #[derive(Serialize)]
        pub struct Overview { $(pub $f: $t,)* }
    };
}

define_overview!(
    series: usize, version: u64, written: u64, recovered: u64, durable: u64, rejected: u64,
    duplicates: u64, late: u64, queued: usize, queued_bytes: usize, wal_bytes: u64,
    checkpoint: u64, head_points: usize, head_bytes: usize, pending_checkpoints: usize,
    blocks: usize, block_bytes: u64, block_points: u64, merges: u64, merge_pending_bytes: u64,
    merge_oldest_ms: u64, startup_ms: u64, exemplars_stored: usize, exemplars_ingested: u64,
    exemplars_dropped: u64, exemplars_rejected: u64, cardinality_rejected: u64,
    error: Option<String>,
);

impl super::Database {
    pub fn stats(&self) -> &Stats {
        &self.inner.core.stats
    }
    pub fn overview(&self) -> Overview {
        let (core, s) = (&self.inner.core, &self.inner.core.stats);
        let v = core.view.read();
        let (merge_pending_bytes, merge_oldest_ms) = super::maintenance::backlog_for(core, &v);
        macro_rules! load {
            ($f:ident) => {
                s.$f.load(Relaxed)
            };
        }
        let cardinality_rejected = load!(cardinality_rejected_metric)
            .saturating_add(load!(cardinality_rejected_label))
            .saturating_add(load!(cardinality_rejected_shape));
        Overview {
            merge_pending_bytes,
            merge_oldest_ms,
            series: v.series,
            version: v.version,
            written: load!(written),
            recovered: load!(recovered),
            durable: load!(durable),
            rejected: load!(rejected),
            duplicates: load!(duplicates),
            late: load!(late),
            queued: load!(queued),
            queued_bytes: load!(queued_bytes),
            wal_bytes: load!(wal_bytes),
            checkpoint: load!(checkpoint),
            head_points: v.limit,
            head_bytes: v.head.read().bytes(),
            pending_checkpoints: v.frozen.len(),
            blocks: v.segments.len(),
            block_bytes: v.segments.iter().map(|p| p.part.size).sum(),
            block_points: v.segments.iter().map(|p| p.part.count).sum(),
            merges: load!(merges),
            startup_ms: load!(startup_ms),
            exemplars_stored: load!(exemplars_stored),
            exemplars_ingested: load!(exemplars_ingested),
            exemplars_dropped: load!(exemplars_dropped),
            exemplars_rejected: load!(exemplars_rejected),
            cardinality_rejected,
            error: core.failure.lock().clone(),
        }
    }
}

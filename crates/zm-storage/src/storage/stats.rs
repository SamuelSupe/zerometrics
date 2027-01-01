use serde::Serialize;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};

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
    ],
    i64: [last_write_ms],
    usize: [queued, queued_bytes, active_batch],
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
    merge_oldest_ms: u64, startup_ms: u64, error: Option<String>,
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
            error: core.failure.lock().clone(),
        }
    }
}

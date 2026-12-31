use serde::Serialize;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};

const SYNC_MS: [u64; 12] = [1, 2, 4, 8, 16, 32, 50, 100, 250, 500, 1000, 2000];

/// Common millisecond bounds for standalone WAL and replicated journal I/O.
#[derive(Default)]
pub struct SyncBuckets([AtomicU64; SYNC_MS.len() + 1]);

impl SyncBuckets {
    pub fn observe(&self, ns: u64) {
        let bucket = SYNC_MS.partition_point(|ms| ms * 1_000_000 < ns);
        self.0[bucket].fetch_add(1, Relaxed);
    }

    pub fn cumulative(&self) -> impl Iterator<Item = (Option<u64>, u64)> + '_ {
        let mut total = 0;
        self.0.iter().enumerate().map(move |(i, bin)| {
            total += bin.load(Relaxed);
            (SYNC_MS.get(i).copied(), total)
        })
    }
}

#[derive(Default)]
pub struct Stats {
    pub written: AtomicU64,
    pub recovered: AtomicU64,
    pub durable: AtomicU64,
    pub defs_durable: AtomicU64,
    pub last_write_ms: AtomicI64,
    pub duplicates: AtomicU64,
    pub rejected: AtomicU64,
    pub late: AtomicU64,
    pub wal_bytes: AtomicU64,
    pub wal_appended: AtomicU64,
    pub group_wait_ns: AtomicU64,
    pub group_wait_max_ns: AtomicU64,
    pub wal_syncs: AtomicU64,
    pub wal_sync_ns: AtomicU64,
    pub wal_sync_max_ns: AtomicU64,
    wal_sync_buckets: SyncBuckets,
    pub wal_periodic_gap_ns: AtomicU64,
    pub wal_periodic_max_gap_ns: AtomicU64,
    pub wal_periodic_missed: AtomicU64,
    pub commits: AtomicU64,
    pub commit_ns: AtomicU64,
    pub commit_max_ns: AtomicU64,
    pub rotation_max_ns: AtomicU64,
    pub checkpoint: AtomicU64,
    pub checkpoint_count: AtomicU64,
    pub merges: AtomicU64,
    pub queued: AtomicUsize,
    pub queued_bytes: AtomicUsize,
    pub busy: AtomicU64,
    pub write_errors: AtomicU64,
    pub queries: AtomicU64,
    pub active_batch: AtomicUsize,
    pub batch_queries: AtomicU64,
    pub batch_fallbacks: AtomicU64,
    pub query_block_hits: AtomicU64,
    pub query_block_misses: AtomicU64,
    pub query_errors: AtomicU64,
    pub query_ns: AtomicU64,
    pub startup_ms: AtomicU64,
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

#[derive(Serialize)]
pub struct Overview {
    pub series: usize,
    pub version: u64,
    pub written: u64,
    pub recovered: u64,
    pub durable: u64,
    pub rejected: u64,
    pub duplicates: u64,
    pub late: u64,
    pub queued: usize,
    pub queued_bytes: usize,
    pub wal_bytes: u64,
    pub checkpoint: u64,
    pub head_points: usize,
    pub head_bytes: usize,
    pub pending_checkpoints: usize,
    pub blocks: usize,
    pub block_bytes: u64,
    pub block_points: u64,
    pub merges: u64,
    pub merge_pending_bytes: u64,
    pub merge_oldest_ms: u64,
    pub startup_ms: u64,
    pub error: Option<String>,
}

impl super::Database {
    pub fn stats(&self) -> &Stats {
        &self.inner.core.stats
    }
    pub fn overview(&self) -> Overview {
        let core = &self.inner.core;
        let s = &core.stats;
        let v = core.view.read();
        let head = v.head.read();
        let (merge_pending_bytes, merge_oldest_ms) =
            super::maintenance::backlog_for(core, &v.segments);
        Overview {
            merge_pending_bytes,
            merge_oldest_ms,
            series: v.series,
            version: v.version,
            written: s.written.load(Relaxed),
            recovered: s.recovered.load(Relaxed),
            durable: s.durable.load(Relaxed),
            rejected: s.rejected.load(Relaxed),
            duplicates: s.duplicates.load(Relaxed),
            late: s.late.load(Relaxed),
            queued: s.queued.load(Relaxed),
            queued_bytes: s.queued_bytes.load(Relaxed),
            wal_bytes: s.wal_bytes.load(Relaxed),
            checkpoint: s.checkpoint.load(Relaxed),
            head_points: v.limit,
            head_bytes: head.bytes(),
            pending_checkpoints: v.frozen.len(),
            blocks: v.segments.len(),
            block_bytes: v.segments.iter().map(|p| p.part.size).sum(),
            block_points: v.segments.iter().map(|p| p.part.count).sum(),
            merges: s.merges.load(Relaxed),
            startup_ms: s.startup_ms.load(Relaxed),
            error: core.failure.lock().clone(),
        }
    }
}

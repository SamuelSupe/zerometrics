//! Historical range results. Each HTTP router owns a separate cache,
//! tied to one database. No entries survive a restart.
use super::{Evaluation, Parameters, Query, Snapshot, evaluate, execute};
mod shift;
#[cfg(test)]
mod tests;
use anyhow::Result;
use bytes::Bytes;
use parking_lot::Mutex;
pub use shift::Prefix as ShiftPrefix;
pub(super) use shift::Scan;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};

const MAX_ENTRY_BYTES: usize = 256 * 1024;

#[derive(Eq, PartialEq, Hash)]
struct Key {
    epoch: u64,
    expression: String,
    params: Parameters,
}

struct Entry {
    version: u64,
    body: Bytes,
    scan: Option<Scan>,
}

#[derive(Default)]
struct Entries {
    results: HashMap<Arc<Key>, Entry>,
    order: VecDeque<Arc<Key>>,
    bytes: usize,
}

impl Entries {
    fn evict_oldest(&mut self) {
        let oldest = self.order.pop_front().unwrap();
        let old = self.results.remove(&oldest).unwrap();
        self.bytes -= oldest.expression.len() + old.body.len();
    }
}

pub struct RangeCache {
    entries: Mutex<Entries>,
    hits: AtomicU64,
    shifts: AtomicU64,
    capacity: AtomicUsize,
    ceiling: usize,
}

impl RangeCache {
    pub fn new(query_memory_mib: usize) -> Self {
        Self {
            entries: Mutex::default(),
            hits: AtomicU64::new(0),
            shifts: AtomicU64::new(0),
            capacity: AtomicUsize::new(Self::limit(query_memory_mib)),
            ceiling: Self::limit(query_memory_mib),
        }
    }

    pub fn limit(query_memory_mib: usize) -> usize {
        query_memory_mib.min(128) * 128 * 1024
    }
    pub fn resize(&self, share: usize) {
        let mut entries = self.entries.lock();
        let capacity = self.ceiling.min(share);
        self.capacity.store(capacity, Relaxed);
        while entries.bytes > capacity {
            entries.evict_oldest();
        }
    }
    pub fn usage(&self) -> (u64, usize, u64) {
        (
            self.hits.load(Relaxed),
            self.entries.lock().bytes,
            self.shifts.load(Relaxed),
        )
    }

    fn key(snapshot: &Snapshot, q: &Query, cancelled: &AtomicBool) -> Option<(Key, i64)> {
        let (epoch, before) = snapshot.range_boundary()?;
        if !snapshot.config().query_result_cache
            || q.params.step_ns <= 0
            || !q.stats.is_empty()
            || q.expr.len() > 4096
            || q.timeout.is_zero()
            || cancelled.load(Relaxed)
        {
            return None;
        }
        let key = Key {
            epoch,
            expression: q.expr.clone(),
            params: Parameters {
                timeout_ns: 0,
                ..q.params
            },
        };
        Some((key, before))
    }

    fn lookup(&self, entries: &Entries, key: &Key, version: u64) -> Option<Bytes> {
        // A request can take its snapshot and then wait behind another query.
        // Never let that older snapshot consume a newer answer.
        let entry = entries.results.get(key)?;
        if entry.version > version {
            return None;
        }
        self.hits.fetch_add(1, Relaxed);
        Some(entry.body.clone())
    }

    /// After admission, a complete immutable response needs no blocking
    /// worker. A contended cache still follows the normal worker path.
    pub fn try_hit(&self, snapshot: &Snapshot, q: &Query, cancelled: &AtomicBool) -> Option<Bytes> {
        let (key, _) = Self::key(snapshot, q, cancelled)?;
        let entries = self.entries.try_lock()?;
        self.lookup(&entries, &key, snapshot.version())
    }

    pub fn evaluate(
        &self,
        snapshot: Snapshot,
        mut q: Query,
        cancelled: Arc<AtomicBool>,
    ) -> Result<(u16, Bytes)> {
        let Some((key, before)) = Self::key(&snapshot, &q, &cancelled) else {
            return evaluate(snapshot, q, cancelled).map(|(code, body)| (code, Bytes::from(body)));
        };
        let version = snapshot.version();
        let previous = {
            let entries = self.entries.lock();
            if let Some(body) = self.lookup(&entries, &key, version) {
                return Ok((200, body));
            }
            entries.previous(&key, version, before)
        };
        let mut joined = None;
        if let Some(prefix) = previous {
            let start = Instant::now();
            let mut tail = q.clone();
            tail.params.start_ms = prefix.next_ms;
            let result = execute(snapshot.clone(), tail, cancelled.clone())?;
            joined = prefix.join(result, &snapshot, q.params.end_ms);
            q.timeout = q.timeout.saturating_sub(start.elapsed());
        }
        // Ambiguous shapes, annotations, and uncertain resource use go
        // through the original engine for the entire range.
        let Evaluation {
            status,
            body,
            through,
            scan,
        } = match joined {
            Some(result) => {
                self.shifts.fetch_add(1, Relaxed);
                result
            }
            None => execute(snapshot, q, cancelled)?,
        };
        let bytes = body.len() + key.expression.len();
        let cacheable = status == 200
            && through != i64::MIN
            && through < before
            && bytes <= self.capacity.load(Relaxed).min(MAX_ENTRY_BYTES);
        let body = if cacheable {
            // Trim spare capacity before charging the shared cache.
            Bytes::from(body.into_boxed_slice())
        } else {
            Bytes::from(body)
        };
        if cacheable {
            let mut entries = self.entries.lock();
            let capacity = self.capacity.load(Relaxed);
            if bytes <= capacity && !entries.results.contains_key(&key) {
                // Keep the other panels of a dashboard warm when one new
                // range crosses the byte or entry limit.
                while entries.results.len() >= 512 || entries.bytes + bytes > capacity {
                    entries.evict_oldest();
                }
                entries.bytes += bytes;
                let scan = scan.filter(|_| through == key.params.end_ms);
                let key = Arc::new(key);
                entries.order.push_back(key.clone());
                entries.results.insert(
                    key,
                    Entry {
                        version,
                        scan,
                        body: body.clone(),
                    },
                );
            }
        }
        Ok((status, body))
    }

    /// Cluster-side `RangeCache` lookup using the safe cluster-wide watermark `(epoch, before)`.
    pub fn lookup_cluster(
        &self,
        epoch: u64,
        before: i64,
        q: &Query,
        enabled: bool,
        cancelled: &AtomicBool,
    ) -> (Option<Bytes>, Option<ShiftPrefix>) {
        if !enabled
            || q.params.step_ns <= 0
            || !q.stats.is_empty()
            || q.expr.len() > 4096
            || q.timeout.is_zero()
            || cancelled.load(Relaxed)
        {
            return (None, None);
        }
        let key = Key {
            epoch,
            expression: q.expr.clone(),
            params: Parameters {
                timeout_ns: 0,
                ..q.params
            },
        };
        let entries = self.entries.lock();
        if let Some(body) = self.lookup(&entries, &key, u64::MAX) {
            return (Some(body), None);
        }
        let prefix = entries.previous(&key, u64::MAX, before);
        (None, prefix)
    }

    pub fn record_shift(&self) {
        self.shifts.fetch_add(1, Relaxed);
    }

    pub fn store_cluster(
        &self,
        epoch: u64,
        before: i64,
        q: &Query,
        eval: Evaluation,
    ) -> (u16, Bytes) {
        let Evaluation {
            status,
            body,
            through,
            scan,
        } = eval;
        if q.params.step_ns <= 0 || !q.stats.is_empty() || q.expr.len() > 4096 {
            return (status, Bytes::from(body));
        }
        let key = Key {
            epoch,
            expression: q.expr.clone(),
            params: Parameters {
                timeout_ns: 0,
                ..q.params
            },
        };
        let bytes = body.len() + key.expression.len();
        let cacheable = status == 200
            && through != i64::MIN
            && through < before
            && bytes <= self.capacity.load(Relaxed).min(MAX_ENTRY_BYTES);
        let body = if cacheable {
            Bytes::from(body.into_boxed_slice())
        } else {
            Bytes::from(body)
        };
        if cacheable {
            let mut entries = self.entries.lock();
            let capacity = self.capacity.load(Relaxed);
            if bytes <= capacity && !entries.results.contains_key(&key) {
                while entries.results.len() >= 512 || entries.bytes + bytes > capacity {
                    entries.evict_oldest();
                }
                entries.bytes += bytes;
                let scan = scan.filter(|_| through == key.params.end_ms);
                let key = Arc::new(key);
                entries.order.push_back(key.clone());
                entries.results.insert(
                    key,
                    Entry {
                        version: 0,
                        scan,
                        body: body.clone(),
                    },
                );
            }
        }
        (status, body)
    }
}

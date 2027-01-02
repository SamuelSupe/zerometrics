//! Historical range results cache (in-memory per HTTP router).
use super::{Evaluation, Parameters, Query, Snapshot, evaluate, execute};
mod shift;
#[cfg(test)]
mod tests;
use anyhow::Result;
use bytes::Bytes;
use parking_lot::Mutex;
pub use shift::Prefix as ShiftPrefix;
pub(super) use shift::Scan;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

const MAX_ENTRY_BYTES: usize = 256 * 1024;
#[derive(Eq, PartialEq, Hash)]
struct Key(u64, u64, String, Parameters);
struct Entry(u64, Bytes, Option<Scan>);
#[derive(Default)]
struct Entries {
    results: HashMap<Arc<Key>, Entry>,
    order: VecDeque<Arc<Key>>,
    bytes: usize,
}
impl Entries {
    fn evict_oldest(&mut self) -> bool {
        let Some(k) = self.order.pop_front() else {
            return false;
        };
        if let Some(old) = self.results.remove(&k) {
            self.bytes = self.bytes.saturating_sub(k.2.len() + old.1.len());
        }
        true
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
        let ceiling = Self::limit(query_memory_mib);
        Self {
            entries: Mutex::default(),
            hits: 0.into(),
            shifts: 0.into(),
            capacity: ceiling.into(),
            ceiling,
        }
    }
    pub fn limit(query_memory_mib: usize) -> usize {
        query_memory_mib.min(128) * 128 * 1024
    }
    pub fn resize(&self, share: usize) {
        let mut e = self.entries.lock();
        let cap = self.ceiling.min(share);
        self.capacity.store(cap, Relaxed);
        while e.bytes > cap && e.evict_oldest() {}
    }
    pub fn usage(&self) -> (u64, usize, u64) {
        let used = self.entries.lock().bytes;
        (self.hits.load(Relaxed), used, self.shifts.load(Relaxed))
    }
    fn make_key(epoch: u64, q: &Query, on: bool, cancel: Option<&AtomicBool>) -> Option<Key> {
        let off = !on || q.params.step_ns <= 0 || !q.stats.is_empty() || q.expr.len() > 4096;
        if off || cancel.is_some_and(|c| q.timeout.is_zero() || c.load(Relaxed)) {
            return None;
        }
        let mut p = q.params;
        p.timeout_ns = 0;
        Some(Key(epoch, q.rbac_scope_hash, q.expr.clone(), p))
    }
    fn key(snap: &Snapshot, q: &Query, cancel: &AtomicBool) -> Option<(Key, i64)> {
        let (epoch, before) = snap.range_boundary()?;
        let k = Self::make_key(epoch, q, snap.config().query_result_cache, Some(cancel))?;
        Some((k, before))
    }
    fn lookup(&self, entries: &Entries, key: &Key, ver: u64) -> Option<Bytes> {
        let e = entries.results.get(key).filter(|e| e.0 <= ver)?;
        self.hits.fetch_add(1, Relaxed);
        Some(e.1.clone())
    }
    pub fn try_hit(&self, snap: &Snapshot, q: &Query, cancel: &AtomicBool) -> Option<Bytes> {
        let (key, _) = Self::key(snap, q, cancel)?;
        let e = self.entries.try_lock()?;
        self.lookup(&e, &key, snap.version())
    }
    fn store_entry(&self, key: Key, ver: u64, before: i64, eval: Evaluation) -> (u16, Bytes) {
        let bytes = eval.body.len() + key.2.len();
        let cap = self.capacity.load(Relaxed).min(MAX_ENTRY_BYTES);
        let ok =
            eval.status == 200 && eval.through != i64::MIN && eval.through < before && bytes <= cap;
        let mut v = eval.body;
        if ok {
            v.shrink_to_fit();
        }
        let body = Bytes::from(v);
        if ok {
            let mut e = self.entries.lock();
            let cap = self.capacity.load(Relaxed);
            if bytes <= cap && !e.results.contains_key(&key) {
                while (e.results.len() >= 512 || e.bytes.saturating_add(bytes) > cap)
                    && e.evict_oldest()
                {}
                e.bytes = e.bytes.saturating_add(bytes);
                let scan = eval.scan.filter(|_| eval.through == key.3.end_ms);
                let key = Arc::new(key);
                e.order.push_back(key.clone());
                e.results.insert(key, Entry(ver, body.clone(), scan));
            }
        }
        (eval.status, body)
    }
    pub fn evaluate(&self, s: Snapshot, mut q: Query, c: Arc<AtomicBool>) -> Result<(u16, Bytes)> {
        let Some((key, before)) = Self::key(&s, &q, &c) else {
            return evaluate(s, q, c).map(|(code, b)| (code, Bytes::from(b)));
        };
        let ver = s.version();
        let prev = {
            let e = self.entries.lock();
            if let Some(body) = self.lookup(&e, &key, ver) {
                return Ok((200, body));
            }
            e.previous(&key, ver, before)
        };
        if let Some(prefix) = prev {
            let (t0, mut tail) = (Instant::now(), q.clone());
            tail.params.start_ms = prefix.next_ms;
            let res = execute(s.clone(), tail, c.clone())?;
            q.timeout = q.timeout.saturating_sub(t0.elapsed());
            if let Some(r) = prefix.join(res, &s, q.params.end_ms) {
                self.shifts.fetch_add(1, Relaxed);
                return Ok(self.store_entry(key, ver, before, r));
            }
        }
        let eval = execute(s, q, c)?;
        Ok(self.store_entry(key, ver, before, eval))
    }
    pub fn lookup_cluster(
        &self,
        epoch: u64,
        before: i64,
        q: &Query,
        on: bool,
        c: &AtomicBool,
    ) -> (Option<Bytes>, Option<ShiftPrefix>) {
        let Some(key) = Self::make_key(epoch, q, on, Some(c)) else {
            return (None, None);
        };
        let e = self.entries.lock();
        match self.lookup(&e, &key, u64::MAX) {
            Some(body) => (Some(body), None),
            None => (None, e.previous(&key, u64::MAX, before)),
        }
    }
    pub fn record_shift(&self) {
        self.shifts.fetch_add(1, Relaxed);
    }
    pub fn store_cluster(
        &self,
        epoch: u64,
        before: i64,
        q: &Query,
        ev: Evaluation,
    ) -> (u16, Bytes) {
        match Self::make_key(epoch, q, true, None) {
            Some(key) => self.store_entry(key, 0, before, ev),
            None => (ev.status, Bytes::from(ev.body)),
        }
    }
}

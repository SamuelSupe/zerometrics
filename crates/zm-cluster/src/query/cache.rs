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

#[cfg(test)]
mod rbac_isolation_tests {
    use super::*;
    use crate::{
        config::Config,
        model::{Batch, NAME, SampleRef},
        storage::Database,
    };

    #[test]
    fn cluster_cache_isolates_exact_hits_and_shift_prefixes_across_rbac_scope_hashes() {
        let cache = RangeCache::new(4);
        let cancel = AtomicBool::new(false);
        let opts_w1 = [("start", "10"), ("end", "20"), ("step", "1")].into();
        let opts_w2 = [("start", "12"), ("end", "22"), ("step", "1")].into();

        // Two queries with IDENTICAL PromQL `expr` and timestamps, differing ONLY in `rbac_scope_hash`.
        let mut q_admin_w1 = Query::from_http("up", &opts_w1, true, 60_000, "").unwrap();
        q_admin_w1.rbac_scope_hash = 0;

        let mut q_team_a_w1 = Query::from_http("up", &opts_w1, true, 60_000, "").unwrap();
        q_team_a_w1.rbac_scope_hash = 0xaaaa_bbbb_cccc_dddd;

        let mut q_team_b_w1 = Query::from_http("up", &opts_w1, true, 60_000, "").unwrap();
        q_team_b_w1.rbac_scope_hash = 0x1111_2222_3333_4444;

        let mut q_admin_w2 = Query::from_http("up", &opts_w2, true, 60_000, "").unwrap();
        q_admin_w2.rbac_scope_hash = 0;

        let mut q_team_a_w2 = Query::from_http("up", &opts_w2, true, 60_000, "").unwrap();
        q_team_a_w2.rbac_scope_hash = 0xaaaa_bbbb_cccc_dddd;

        let mut q_team_b_w2 = Query::from_http("up", &opts_w2, true, 60_000, "").unwrap();
        q_team_b_w2.rbac_scope_hash = 0x1111_2222_3333_4444;

        let admin_body = br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"namespace":"secret"},"values":[[10,"1"]]}]}}"#;
        let team_a_body = br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"namespace":"team-a"},"values":[[10,"1"]]}]}}"#;

        // Store admin's shift-eligible entry (with Scan metadata and through == end_ms).
        cache.store_cluster(
            1,
            30_000,
            &q_admin_w1,
            Evaluation {
                status: 200,
                body: admin_body.to_vec(),
                through: 20_000,
                scan: Some(Scan(1024, 1, 100_000)),
            },
        );
        // Store team-a's shift-eligible entry.
        cache.store_cluster(
            1,
            30_000,
            &q_team_a_w1,
            Evaluation {
                status: 200,
                body: team_a_body.to_vec(),
                through: 20_000,
                scan: Some(Scan(512, 1, 100_000)),
            },
        );

        // 1. Exact cache hit isolation: admin gets admin, team-a gets team-a, team-b gets MISS!
        let (hit_adm, _) = cache.lookup_cluster(1, 30_000, &q_admin_w1, true, &cancel);
        assert_eq!(hit_adm.as_deref(), Some(&admin_body[..]));

        let (hit_a, _) = cache.lookup_cluster(1, 30_000, &q_team_a_w1, true, &cancel);
        assert_eq!(hit_a.as_deref(), Some(&team_a_body[..]));

        let (hit_b, pfx_b) = cache.lookup_cluster(1, 30_000, &q_team_b_w1, true, &cancel);
        assert!(hit_b.is_none(), "team-b MUST NOT hit admin or team-a cache");
        assert!(pfx_b.is_none());

        // 2. Sliding-window ShiftPrefix isolation:
        //    - admin & team-a each get their OWN shift prefix (next_ms == 21_000)
        //    - team-b MUST NOT receive a ShiftPrefix from admin OR team-a!
        let (h_adm2, pfx_adm2) = cache.lookup_cluster(1, 30_000, &q_admin_w2, true, &cancel);
        assert!(h_adm2.is_none());
        assert_eq!(pfx_adm2.as_ref().map(|p| p.next_ms), Some(21_000));

        let (h_a2, pfx_a2) = cache.lookup_cluster(1, 30_000, &q_team_a_w2, true, &cancel);
        assert!(h_a2.is_none());
        assert_eq!(pfx_a2.as_ref().map(|p| p.next_ms), Some(21_000));

        let (h_b2, pfx_b2) = cache.lookup_cluster(1, 30_000, &q_team_b_w2, true, &cancel);
        assert!(h_b2.is_none());
        assert!(
            pfx_b2.is_none(),
            "team-b MUST NOT borrow ShiftPrefix from another rbac_scope_hash!"
        );
    }

    #[tokio::test]
    async fn local_range_cache_shift_prefix_never_crosses_rbac_scope_hash() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(Config {
            data_dir: dir.path().into(),
            expected_series: 8,
            ..Default::default()
        })
        .unwrap();
        let mut batch = Batch::default();
        for (ns, val) in [("team-a", 10.0), ("team-b", 20.0)] {
            let key = batch
                .key(&mut [(NAME, "req_total"), ("namespace", ns)])
                .unwrap();
            for t in 1..=40 {
                batch
                    .push(key, SampleRef::float(t * 1000, val * t as f64))
                    .unwrap();
            }
        }
        db.write_at(batch, 90_000).await.unwrap();
        // Advance unchanged_before watermark so [10s..25s] is cacheable & shift-eligible.
        let mut tick = Batch::default();
        let k = tick
            .key(&mut [(NAME, "req_total"), ("namespace", "team-a")])
            .unwrap();
        tick.push(k, SampleRef::float(80_000, 999.0)).unwrap();
        db.write_at(tick, 90_000).await.unwrap();

        let cache = RangeCache::new(8);
        let mk_q = |start: &str, end: &str, expr: &str, hash: u64| {
            let opts = [("start", start), ("end", end), ("step", "1")].into();
            let mut q = Query::from_http(expr, &opts, true, 90_000, "").unwrap();
            q.rbac_scope_hash = hash;
            q
        };

        // Warm cache with unrestricted admin query [10..23] and shift [12..25] (1 shift).
        let (_, b_adm1) = cache
            .evaluate(
                db.snapshot(),
                mk_q("10", "23", "rate(req_total[5s])", 0),
                Arc::default(),
            )
            .unwrap();
        let s_adm1 = String::from_utf8(b_adm1.to_vec()).unwrap();
        assert!(s_adm1.contains("team-a") && s_adm1.contains("team-b"));

        let (_, b_adm2) = cache
            .evaluate(
                db.snapshot(),
                mk_q("12", "25", "rate(req_total[5s])", 0),
                Arc::default(),
            )
            .unwrap();
        assert!(
            String::from_utf8(b_adm2.to_vec())
                .unwrap()
                .contains("team-b")
        );
        assert_eq!(cache.usage().2, 1, "admin sliding window should shift-hit");

        // Now a restricted scope queries [10..23] and [12..25] with its OWN hash and scoped expr.
        let shifts_before = cache.usage().2;
        let (_, b_a1) = cache
            .evaluate(
                db.snapshot(),
                mk_q("10", "23", r#"rate(req_total{namespace="team-a"}[5s])"#, 42),
                Arc::default(),
            )
            .unwrap();
        let s_a1 = String::from_utf8(b_a1.to_vec()).unwrap();
        assert!(s_a1.contains("team-a") && !s_a1.contains("team-b"));

        // Different scope hash with identical expr string MUST NOT shift-hit admin's entry!
        let shifts_mid = cache.usage().2;
        assert_eq!(shifts_mid, shifts_before);
        let (_, b_a2) = cache
            .evaluate(
                db.snapshot(),
                mk_q("12", "25", r#"rate(req_total{namespace="team-a"}[5s])"#, 42),
                Arc::default(),
            )
            .unwrap();
        let s_a2 = String::from_utf8(b_a2.to_vec()).unwrap();
        assert!(s_a2.contains("team-a") && !s_a2.contains("team-b"));
        assert_eq!(
            cache.usage().2,
            shifts_mid + 1,
            "same-scope sliding window should shift-hit cleanly"
        );

        // A third scope hash (99) querying the SAME shifted window [12..25] MUST NOT shift-hit hash 42!
        let shifts_before_99 = cache.usage().2;
        let _ = cache
            .evaluate(
                db.snapshot(),
                mk_q("12", "25", r#"rate(req_total{namespace="team-a"}[5s])"#, 99),
                Arc::default(),
            )
            .unwrap();
        assert_eq!(
            cache.usage().2,
            shifts_before_99,
            "different rbac_scope_hash MUST NOT shift-hit hash 42"
        );
    }
}

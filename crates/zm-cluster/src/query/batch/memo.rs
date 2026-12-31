//! Reuse a storage node's float windows only when every participating
//! snapshot proves that the selected raw interval is unchanged. No leases,
//! query credentials, admission decisions or cross-replica votes are cached.
use super::Plan;
use crate::{
    cluster::{
        machine::Lease,
        wire::{Digest, Fold, Row, ScanResult},
    },
    tenant::TenantId,
};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

#[derive(Hash, PartialEq, Eq)]
pub(super) struct Key {
    tenant: TenantId,
    epoch: u64,
    policy: u64,
    dictionary: u64,
    slices: Vec<(u32, u64, u64, usize)>,
    plan: Box<[u8]>,
    version: u32,
    bytes: usize,
    series: usize,
}

struct Value {
    fold: Option<Box<Fold>>,
    rows: Vec<Row>,
    proofs: Vec<(u32, Digest)>,
    costs: Vec<(u32, u64, u64)>,
    matched: u64,
    charge: u64,
    size: usize,
}

#[derive(Default)]
struct Entries {
    items: HashMap<Arc<Key>, Arc<Value>>,
    fifo: VecDeque<Arc<Key>>,
    bytes: usize,
}

pub struct WindowCache {
    capacity: usize,
    entries: Mutex<Entries>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl crate::storage::replica::WindowStore for WindowCache {
    fn clear_tenant(&self, id: TenantId) {
        self.clear(id);
    }
    fn used_bytes(&self) -> usize {
        self.usage().0
    }
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }
}

impl WindowCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Mutex::default(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    pub fn usage(&self) -> (usize, u64, u64) {
        (
            self.entries.lock().bytes,
            self.hits.load(Relaxed),
            self.misses.load(Relaxed),
        )
    }

    pub fn clear(&self, tenant: TenantId) {
        let mut e = self.entries.lock();
        e.fifo.retain(|k| k.tenant != tenant);
        e.items.retain(|k, _| k.tenant != tenant);
        e.bytes = e.items.values().map(|v| v.size).sum();
    }

    pub(super) fn key(
        &self,
        views: &[Arc<Lease>],
        (plan, version): (&[u8], u32),
        p: &Plan,
        bytes: usize,
        series: usize,
    ) -> Option<Key> {
        if self.capacity == 0 || plan.len() > 16 << 10 {
            return None;
        }
        let grant = views.first()?.ticket.grant;
        let mut slices = Vec::with_capacity(views.len());
        for v in views {
            let (core, epoch) = v.snapshot.window_stamp(p.start - p.window + 1, p.end)?;
            slices.push((v.ticket.shard, core, epoch, v.snapshot.series_count()));
        }
        Some(Key {
            tenant: grant.tenant,
            epoch: grant.auth_epoch,
            policy: grant.policy_version,
            dictionary: grant.dictionary,
            slices,
            plan: plan.into(),
            version,
            bytes,
            series,
        })
    }

    pub(super) fn fill(&self, key: &Key, result: &mut ScanResult) -> bool {
        let Some(v) = self.entries.lock().items.get(key).cloned() else {
            self.misses.fetch_add(1, Relaxed);
            return false;
        };
        self.hits.fetch_add(1, Relaxed);
        result.fold.clone_from(&v.fold);
        result.rows.clone_from(&v.rows);
        result.proofs.clone_from(&v.proofs);
        result.window_costs.clone_from(&v.costs);
        result.matched = v.matched;
        result.charge = v.charge;
        true
    }

    pub(super) fn put(&self, key: Key, result: &ScanResult, views: &[Arc<Lease>]) {
        // Include both the row vector and its individual owned allocations.
        // Avoid caching scans big enough to monopolize the node's budget.
        let size = 512
            + result
                .fold
                .as_ref()
                .map_or(0, |f| f.data.len() + size_of::<Fold>())
            + key.plan.len()
            + size_of_val(key.slices.as_slice())
            + size_of_val(result.proofs.as_slice())
            + size_of_val(result.window_costs.as_slice())
            + size_of_val(result.rows.as_slice())
            + result
                .rows
                .iter()
                .map(|r| r.key.len() + r.body.len() + 32)
                .sum::<usize>();
        if size > (self.capacity / 4).min(8 << 20) {
            return;
        }
        let value = Arc::new(Value {
            fold: result.fold.clone(),
            rows: result.rows.clone(),
            proofs: result.proofs.clone(),
            costs: result.window_costs.clone(),
            matched: result.matched,
            charge: result.charge,
            size,
        });
        let mut e = self.entries.lock();
        // Physical purge revokes the snapshots before clearing this cache.
        if !views.iter().all(|v| v.valid()) || e.items.contains_key(&key) {
            return;
        }
        while e.bytes.saturating_add(size) > self.capacity {
            let Some(front) = e.fifo.pop_front() else {
                break;
            };
            if let Some(old) = e.items.remove(&front) {
                e.bytes = e.bytes.saturating_sub(old.size);
            }
        }
        let key = Arc::new(key);
        e.bytes = e.bytes.saturating_add(size);
        e.fifo.push_back(key.clone());
        e.items.insert(key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        Orders,
        machine::Lease,
        wire::{Id, Ticket},
    };
    use crate::config::Config;
    use crate::storage::replica::{Replica, Shared};
    use crate::tenant::auth::{Action, Grant};

    fn test_lease(tmp: &tempfile::TempDir, tenant: TenantId, shard: u32) -> Arc<Lease> {
        let cfg = Config {
            data_dir: tmp.path().into(),
            expected_series: 4,
            ..Default::default()
        };
        let shared = Shared::new(
            1,
            crate::storage::object::Pool::new(&cfg.platform, "test", tmp.path()),
            Arc::new(crate::storage::replica::NoopWindows),
        );
        let dir = tmp.path().join(format!("t-{tenant}-{shard}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Replica::open(cfg, &shared, &dir, true).unwrap();
        let snap = db.snapshot(60_000);
        let ticket = Ticket {
            grant: Grant {
                ingress: 1,
                actor: [0; 32],
                delegate: None,
                tenant,
                auth_epoch: 1,
                policy_version: 1,
                dictionary: 1,
                request: [0; 16],
                until: crate::storage::now_ms() + 60_000,
                action: Action::Read,
            },
            shard,
            epoch: 2,
            policy: 1,
            applied: 1,
            id: Id(shard as u64 + 1, 1),
        };
        let work = tempfile::tempdir_in(tmp.path()).unwrap();
        Arc::new(Lease::for_test(
            ticket,
            snap,
            Arc::new(parking_lot::RwLock::new(Orders::default())),
            Arc::new(work),
        ))
    }

    #[test]
    fn window_cache_evicts_clears_by_tenant_and_rejects_revoked_leases() {
        let tmp = tempfile::tempdir().unwrap();
        let t1: TenantId = "101".parse().unwrap();
        let t2: TenantId = "202".parse().unwrap();
        let l1 = test_lease(&tmp, t1, 0);
        let l2 = test_lease(&tmp, t2, 0);

        let cache = WindowCache::new(4096);
        let make_key = |tenant: TenantId, shard: u32, tag: u8| Key {
            tenant,
            epoch: 1,
            policy: 1,
            dictionary: 1,
            slices: vec![(shard, 1, 1, 1)],
            plan: vec![tag].into_boxed_slice(),
            version: 1,
            bytes: 1024,
            series: 10,
        };
        let sample_res = ScanResult {
            matched: 3,
            charge: 64,
            ..Default::default()
        };

        // Valid lease inserts and hits.
        let k1 = make_key(t1, 0, 1);
        cache.put(k1, &sample_res, std::slice::from_ref(&l1));
        let mut dst = ScanResult::default();
        assert!(cache.fill(&make_key(t1, 0, 1), &mut dst));
        assert_eq!((dst.matched, dst.charge), (3, 64));

        // Second tenant entry coexists and survives clearing tenant 1.
        cache.put(make_key(t2, 0, 2), &sample_res, std::slice::from_ref(&l2));
        cache.clear(t1);
        assert!(!cache.fill(&make_key(t1, 0, 1), &mut ScanResult::default()));
        assert!(cache.fill(&make_key(t2, 0, 2), &mut ScanResult::default()));

        // Closed/revoked lease must never populate the cache.
        l1.close();
        cache.put(make_key(t1, 0, 3), &sample_res, std::slice::from_ref(&l1));
        assert!(!cache.fill(&make_key(t1, 0, 3), &mut ScanResult::default()));

        // FIFO eviction under repeated distinct keys never exceeds capacity or panics.
        for i in 10..40u8 {
            cache.put(make_key(t2, 0, i), &sample_res, std::slice::from_ref(&l2));
            assert!(cache.usage().0 <= 4096);
        }
    }
}

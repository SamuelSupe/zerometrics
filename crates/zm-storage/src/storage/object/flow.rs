//! Acquire a tenant permit before entering either node-wide FIFO. A tenant
//! with thousands of shards can only queue its own share of work on the node.
use crate::tenant::{NodeResources, Quotas, TenantId};
use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[derive(Default)]
pub(super) struct Lanes(Mutex<BTreeMap<(TenantId, u64), Weak<Lane>>>);

pub(super) struct Lane {
    pub archive: Arc<Semaphore>,
    pub cold: Semaphore,
    rate: Option<u64>,
    next: Mutex<Instant>,
}
impl Lanes {
    pub fn get(&self, id: TenantId, version: u64, q: &Quotas, limits: &NodeResources) -> Arc<Lane> {
        let mut lanes = self.0.lock();
        if let Some(lane) = lanes.get(&(id, version)).and_then(Weak::upgrade) {
            return lane;
        }
        if lanes.len() >= limits.max_open_tenants {
            lanes.retain(|_, lane| lane.strong_count() > 0);
        }
        let lane = Arc::new(Lane::new(q, limits));
        lanes.insert((id, version), Arc::downgrade(&lane));
        lane
    }
}
impl Lane {
    fn new(q: &Quotas, limits: &NodeResources) -> Self {
        let archive = q
            .archive_concurrency
            .unwrap_or(1)
            .min(limits.archive_upload_concurrency as u64);
        Self {
            archive: Arc::new(Semaphore::new(archive as usize)),
            cold: Semaphore::new(q.cold_parallelism(limits)),
            rate: q.archive_mib_per_second.map(|v| v.saturating_mul(1 << 20)),
            next: Mutex::new(Instant::now()),
        }
    }
    /// One immutable object can be larger than a second's allowance.
    /// Finish its publish/verify protocol and defer the next turn instead
    /// of endlessly rejecting the same object or sleeping in a node permit.
    pub fn debit(&self, bytes: u64) {
        if let Some(rate) = self.rate
            && rate > 0
            && let Ok(duration) = Duration::try_from_secs_f64(bytes as f64 / rate as f64)
        {
            let mut next = self.next.lock();
            let start = (*next).max(Instant::now());
            *next = start + duration;
        }
    }
    pub fn delay(&self) -> Duration {
        if self.rate.is_none() {
            return Duration::ZERO;
        }
        self.next.lock().saturating_duration_since(Instant::now())
    }
}

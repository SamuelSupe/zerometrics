//! Volatile ingress. Per-request byte and tenant reservations outlive the
//! client response. Both waiting and executing jobs have hard limits.
use crate::{
    cluster::rpc::Metrics,
    storage::{Outcome, WriteError},
};
use std::sync::{Arc, atomic::Ordering::Relaxed};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout_at};

const JOBS: u32 = 1024;
pub(in crate::cluster) struct Buffer {
    slots: Arc<Semaphore>,
    workers: Arc<Semaphore>,
    delivery: Arc<Semaphore>,
    bytes: u32,
}
impl Buffer {
    pub(in crate::cluster) fn new(capacity: usize) -> Self {
        // Admission already charged the entire request against max_ingest.
        // Reserve half that budget for requests still waiting for a turn.
        // A single larger legal request can use the delivery budget alone.
        let bytes = (capacity / 2).clamp(1, u32::MAX as usize) as u32;
        Self {
            slots: Arc::new(Semaphore::new(JOBS as usize)),
            workers: Arc::new(Semaphore::new(128)),
            delivery: Arc::new(Semaphore::new(bytes as usize)),
            bytes,
        }
    }

    pub(super) async fn reserve(
        &self,
        cost: u32,
        until: Instant,
    ) -> Result<Reservation, WriteError> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| WriteError::Busy)?;
        let delivery = timeout_at(
            until,
            self.delivery
                .clone()
                .acquire_many_owned(self.bytes.min(cost)),
        )
        .await
        .map_err(|_| WriteError::Busy)?
        .expect("delivery budget is never closed");
        Ok(Reservation {
            _slot: slot,
            _delivery: delivery,
        })
    }
    pub(super) async fn worker(&self) -> OwnedSemaphorePermit {
        self.workers
            .clone()
            .acquire_owned()
            .await
            .expect("worker pool is never closed")
    }
    pub(in crate::cluster) async fn drain(&self) {
        // HTTP and gRPC have already stopped accepting requests. The last
        // slot is returned only after delivery and quota release finish.
        let _all = self
            .slots
            .acquire_many(JOBS)
            .await
            .expect("queue is never closed");
    }
}

pub(super) struct Reservation {
    _slot: OwnedSemaphorePermit,
    _delivery: OwnedSemaphorePermit,
}
impl Reservation {
    pub(super) fn accept(self, metrics: Arc<Metrics>, samples: usize) -> Pending {
        let samples = samples as u64;
        metrics.async_requests.fetch_add(1, Relaxed);
        metrics.async_accepted.fetch_add(samples, Relaxed);
        metrics.async_pending_requests.fetch_add(1, Relaxed);
        metrics.async_pending.fetch_add(samples, Relaxed);
        Pending {
            metrics,
            samples,
            applied: 0,
            _reservation: self,
        }
    }
}

// Count cancellation, timeout or task unwind as uncertain. Never equate
// queue admission with a completed write or silently discard a partial batch.
pub(super) struct Pending {
    metrics: Arc<Metrics>,
    samples: u64,
    applied: u64,
    _reservation: Reservation,
}
impl Pending {
    pub(super) fn record(&mut self, out: &Outcome) {
        self.applied = (out.inserted + out.duplicate) as u64;
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        let m = &self.metrics;
        let applied = self.applied.min(self.samples);
        if applied != self.samples {
            m.async_failed_requests.fetch_add(1, Relaxed);
            m.async_failed.fetch_add(self.samples - applied, Relaxed);
        }
        m.async_applied.fetch_add(applied, Relaxed);
        m.async_pending.fetch_sub(self.samples, Relaxed);
        m.async_pending_requests.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn saturated_delivery_backpressures_before_ack_and_releases_on_cancellation() {
        let queue = Buffer::new(100);
        let metrics = Arc::new(Metrics::default());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut first = queue
            .reserve(45, deadline)
            .await
            .unwrap()
            .accept(metrics.clone(), 7);
        let second = queue.reserve(10, deadline);
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(matches!(
            queue.reserve(6, Instant::now()).await,
            Err(WriteError::Busy)
        ));
        assert_eq!(metrics.async_accepted.load(Relaxed), 7);
        first.record(&Outcome {
            inserted: 6,
            duplicate: 1,
            ..Outcome::default()
        });
        drop(first);
        let accepted = second.await.unwrap().accept(metrics.clone(), 3);
        assert_eq!(metrics.async_pending.load(Relaxed), 3);
        drop(accepted);
        let big = queue.reserve(100, deadline).await.unwrap();
        drop(big);
        timeout_at(deadline, queue.drain()).await.unwrap();
        assert_eq!(metrics.async_applied.load(Relaxed), 7);
        assert_eq!(metrics.async_failed.load(Relaxed), 3);
        assert_eq!(metrics.async_failed_requests.load(Relaxed), 1);
        assert_eq!(metrics.async_pending.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn concurrent_async_buffer_respects_caps_and_drains_without_leaks() {
        let queue = Arc::new(Buffer::new(200));
        let metrics = Arc::new(Metrics::default());
        let mut tasks = Vec::new();
        for i in 0..32u64 {
            let q = queue.clone();
            let m = metrics.clone();
            tasks.push(tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(2);
                let res = q.reserve(25, deadline).await.unwrap();
                let mut pending = res.accept(m, 4);
                let _worker = q.worker().await;
                tokio::task::yield_now().await;
                if i % 4 != 0 {
                    pending.record(&Outcome {
                        inserted: 3,
                        duplicate: 1,
                        ..Outcome::default()
                    });
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        queue.drain().await;
        assert_eq!(metrics.async_pending.load(Relaxed), 0);
        assert_eq!(metrics.async_pending_requests.load(Relaxed), 0);
        assert_eq!(metrics.async_accepted.load(Relaxed), 32 * 4);
        assert_eq!(metrics.async_applied.load(Relaxed), 24 * 4);
        assert_eq!(metrics.async_failed.load(Relaxed), 8 * 4);
        assert_eq!(metrics.async_failed_requests.load(Relaxed), 8);
    }
}

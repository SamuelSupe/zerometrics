//! Wait for every slot's read requirement. Only surplus responses can time
//! out early, and only before an expression has used its first scan.
use super::{Arc, AtomicU64, Duration, Instant, Reader, Relaxed, Result, timeout_at};
use crate::tenant::auth::Action;
use futures_util::{Stream, StreamExt};

pub(super) struct Coverage {
    counts: Vec<usize>,
    required: Vec<usize>,
    missing: usize,
    started: Instant,
    until: Instant,
    can_trim: bool,
    trim_at: Option<Instant>,
    trim_limit: Instant,
    progress: Arc<AtomicU64>,
    observed: u64,
}
impl Coverage {
    pub(super) fn new(reader: &Reader, first: bool) -> Self {
        let cfg = reader.gateway.client.cfg();
        let action = reader.gateway.context.grant.action;
        let slots = cfg.shard_count as usize;
        Self {
            counts: vec![0; slots],
            required: (0..cfg.shard_count)
                .map(|slot| {
                    if action == Action::Export {
                        3
                    } else {
                        reader
                            .gateway
                            .client
                            .net
                            .catalog
                            .route
                            .ring
                            .range(slot)
                            .reads(cfg.write_mode)
                    }
                })
                .collect(),
            missing: slots,
            started: Instant::now(),
            until: reader.until,
            can_trim: first && action == Action::Read,
            trim_at: None,
            trim_limit: reader.until,
            progress: reader.credit_progress.clone(),
            observed: reader.credit_progress.load(Relaxed),
        }
    }
    pub(super) fn seed(&mut self, empty: &[u8]) {
        for (slot, &copies) in empty.iter().enumerate() {
            for _ in 0..copies {
                self.add(slot as u32);
            }
        }
    }
    pub(super) fn add(&mut self, slot: u32) {
        let count = &mut self.counts[slot as usize];
        *count += 1;
        if *count != self.required[slot as usize] {
            return;
        }
        self.missing -= 1;
        if self.can_trim && self.missing == 0 {
            // Give healthy replicas a chance to vote even for a fast quorum.
            // Reserve the remaining query budget for merge and evaluation.
            let now = Instant::now();
            let grace = now
                .duration_since(self.started)
                .clamp(Duration::from_millis(100), Duration::from_millis(1500))
                .min(self.until.saturating_duration_since(now) / 2);
            self.trim_at = Some(now + grace);
            self.trim_limit = now
                + Duration::from_millis(1500).min(self.until.saturating_duration_since(now) / 2);
        }
    }
    pub(super) async fn next<S: Stream + Unpin>(&mut self, pending: &mut S) -> Option<S::Item> {
        self.next_scan(pending, false).await
    }
    pub(super) async fn next_scan<S: Stream + Unpin>(
        &mut self,
        pending: &mut S,
        awaiting_evaluator: bool,
    ) -> Option<S::Item> {
        let Some(mut deadline) = self.trim_at else {
            return pending.next().await;
        };
        // Digest-only replies can reach R before the evaluator has finished
        // the same scan. Give it a bounded head start over a full raw retry.
        // Anchor this to the original trim time, never to the latest reply.
        if awaiting_evaluator {
            deadline = self.trim_limit.min(deadline + Duration::from_millis(250));
        }
        loop {
            if let Ok(item) = timeout_at(deadline, pending.next()).await {
                return item;
            }
            // A metered scan can still be making progress across several
            // object ranges. Avoid discarding its credit ACK in transit.
            // A stalled peer never extends the existing upper bound.
            let progress = self.progress.load(Relaxed);
            let now = Instant::now();
            if progress == self.observed || now >= self.trim_limit {
                return None;
            }
            self.observed = progress;
            deadline = self.trim_limit.min(now + Duration::from_millis(150));
            self.trim_at = Some(deadline);
        }
    }
    pub(super) fn check(&self) -> Result<()> {
        if self.missing > 0 {
            if let Some((slot, got)) = self
                .counts
                .iter()
                .enumerate()
                .find(|(s, k)| **k < self.required[*s])
            {
                anyhow::bail!(
                    "incomplete read coverage for slot {slot}, got {got} of {} required copies",
                    self.required[slot]
                );
            }
            anyhow::bail!("incomplete read coverage");
        }
        Ok(())
    }
    pub(super) fn total(&self) -> usize {
        self.counts.iter().sum()
    }
    pub(super) fn degraded(&self) -> bool {
        !crate::kernel::distributed::covered(&self.counts, 3)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_coverage(required: Vec<usize>, can_trim: bool) -> Coverage {
        let slots = required.len();
        let now = Instant::now();
        Coverage {
            counts: vec![0; slots],
            required,
            missing: slots,
            started: now,
            until: now + Duration::from_secs(5),
            can_trim,
            trim_at: None,
            trim_limit: now + Duration::from_secs(5),
            progress: Arc::new(AtomicU64::new(0)),
            observed: 0,
        }
    }

    #[test]
    fn coverage_tracks_required_copies_empty_seeds_and_degraded_state() {
        let mut cov = test_coverage(vec![2, 2, 3], true);
        assert!(cov.check().is_err());
        assert!(cov.degraded());

        cov.seed(&[2, 0, 0]);
        assert_eq!(cov.missing, 2);
        assert!(cov.trim_at.is_none());

        cov.add(1);
        assert_eq!(cov.missing, 2);
        cov.add(1);
        assert_eq!(cov.missing, 1);

        cov.add(2);
        cov.add(2);
        assert!(cov.check().is_err());
        cov.add(2);
        assert!(cov.check().is_ok());
        assert!(cov.trim_at.is_some());
        // Slots 0 and 1 only have 2 copies (< 3), so vector is still degraded.
        assert!(cov.degraded());
        cov.add(0);
        cov.add(1);
        assert!(!cov.degraded());
        assert_eq!(cov.total(), 9);
    }
}

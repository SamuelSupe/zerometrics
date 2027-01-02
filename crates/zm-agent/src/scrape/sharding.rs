//! Deterministic Rendezvous Hash (HRW) cluster scrape sharding.
//!
//! Guarantees exact `replication_factor` distinct owners per target and minimal `~1/(N+1)`
//! target movement during cluster scaling, with zero-config Kubernetes `POD_NAME` ordinal
//! auto-detection via [`ClusterConfig::resolve_from_env`].

use crate::config::ClusterConfig;
use anyhow::{Result, ensure};
use xxhash_rust::xxh3::Xxh3;

/// Consistent-hash target sharder for horizontal `zeroagent` clusters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TargetSharder {
    members_count: usize,
    member_num: usize,
    replication_factor: usize,
}

impl TargetSharder {
    /// Construct a validated [`TargetSharder`] with explicit parameters.
    pub fn new(members_count: usize, member_num: usize, replication_factor: usize) -> Result<Self> {
        ensure!(members_count >= 1, "members_count must be >= 1");
        ensure!(
            member_num < members_count,
            "member_num ({member_num}) must be < members_count ({members_count})"
        );
        ensure!(
            replication_factor >= 1 && replication_factor <= members_count,
            "replication_factor ({replication_factor}) must be in 1..={members_count}"
        );
        Ok(Self {
            members_count,
            member_num,
            replication_factor,
        })
    }

    /// Construct a [`TargetSharder`] from [`ClusterConfig`], resolving `member_num` from `POD_NAME`
    /// when omitted.
    pub fn from_config(cfg: &ClusterConfig) -> Result<Self> {
        let member_num = cfg.resolve_from_env()?;
        Self::new(cfg.members_count, member_num, cfg.replication_factor)
    }

    /// Construct a [`TargetSharder`] from [`ClusterConfig`] using an explicit `pod_name` override.
    pub fn from_config_with_pod(cfg: &ClusterConfig, pod_name: Option<&str>) -> Result<Self> {
        let member_num = cfg.resolve_member_num(pod_name)?;
        Self::new(cfg.members_count, member_num, cfg.replication_factor)
    }

    #[inline]
    pub fn members_count(&self) -> usize {
        self.members_count
    }

    #[inline]
    pub fn member_num(&self) -> usize {
        self.member_num
    }

    #[inline]
    pub fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    /// Returns `true` if this member owns `target_key` under Rendezvous Hashing.
    pub fn owns(&self, target_key: &str) -> bool {
        if self.members_count == 1 || self.replication_factor >= self.members_count {
            return true;
        }
        if self.replication_factor == 1 {
            let mut best_member = 0usize;
            let mut best_score = rendezvous_score(target_key, 0);
            for m in 1..self.members_count {
                let s = rendezvous_score(target_key, m);
                if s > best_score {
                    best_score = s;
                    best_member = m;
                }
            }
            return best_member == self.member_num;
        }
        // Count how many members strictly outrank `self.member_num` (tie-break: lower member id wins).
        let my_score = rendezvous_score(target_key, self.member_num);
        let mut better = 0usize;
        for m in 0..self.members_count {
            if m == self.member_num {
                continue;
            }
            let s = rendezvous_score(target_key, m);
            if s > my_score || (s == my_score && m < self.member_num) {
                better += 1;
                if better >= self.replication_factor {
                    return false;
                }
            }
        }
        true
    }

    /// Compute the exact `replication_factor` distinct owners for `target_key`,
    /// ordered from primary owner to highest replica rank.
    pub fn owners(&self, target_key: &str) -> Vec<usize> {
        let mut scored: Vec<(u64, usize)> = (0..self.members_count)
            .map(|m| (rendezvous_score(target_key, m), m))
            .collect();
        scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        scored
            .into_iter()
            .take(self.replication_factor)
            .map(|(_, m)| m)
            .collect()
    }
}

/// Domain-separated 64-bit xxh3 Rendezvous Hash weight for `(target_key, member_idx)`.
#[inline]
pub fn rendezvous_score(target_key: &str, member_idx: usize) -> u64 {
    let mut h = Xxh3::new();
    h.update(b"zm-hrw-v1:");
    h.update(&(target_key.len() as u64).to_le_bytes());
    h.update(target_key.as_bytes());
    h.update(&(member_idx as u64).to_le_bytes());
    h.digest()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn single_member_owns_everything() {
        let sharder = TargetSharder::new(1, 0, 1).unwrap();
        for i in 0..100 {
            let k = format!("job/10.0.0.{i}:9100");
            assert!(sharder.owns(&k));
            assert_eq!(sharder.owners(&k), vec![0]);
        }
    }

    #[test]
    fn pod_name_ordinal_auto_detect() {
        let cfg = ClusterConfig {
            members_count: 4,
            member_num: None,
            replication_factor: 2,
        };
        let s = TargetSharder::from_config_with_pod(&cfg, Some("zeroagent-2")).unwrap();
        assert_eq!(s.member_num(), 2);
        assert_eq!(s.members_count(), 4);
        assert_eq!(s.replication_factor(), 2);

        // Out-of-bounds ordinal rejected.
        assert!(TargetSharder::from_config_with_pod(&cfg, Some("zeroagent-4")).is_err());
        assert!(TargetSharder::from_config_with_pod(&cfg, None).is_err());
    }

    #[test]
    fn exact_r_distinct_owners_and_balanced_distribution() {
        let n = 5usize;
        let r = 2usize;
        let sharders: Vec<TargetSharder> = (0..n)
            .map(|m| TargetSharder::new(n, m, r).unwrap())
            .collect();
        let mut counts = vec![0usize; n];
        let total_targets = 2000usize;

        for i in 0..total_targets {
            let key = format!("k8s-pods|10.244.{}.{}:8080", i / 256, i % 256);
            let owners = sharders[0].owners(&key);
            assert_eq!(owners.len(), r);
            let uniq: HashSet<usize> = owners.iter().copied().collect();
            assert_eq!(uniq.len(), r, "owners must be distinct");

            let owned_by: Vec<usize> = (0..n).filter(|&m| sharders[m].owns(&key)).collect();
            assert_eq!(owned_by.len(), r);
            for &m in &owned_by {
                assert!(uniq.contains(&m));
                counts[m] += 1;
            }
        }

        // Expected average per shard = total_targets * r / n = 800.
        // Allow generous +/-15% statistical tolerance.
        for (m, &c) in counts.iter().enumerate() {
            assert!(
                (680..=920).contains(&c),
                "shard {m} got unbalanced target count {c}"
            );
        }
    }

    #[test]
    fn rendezvous_minimal_movement_on_scale_out() {
        let n_old = 4usize;
        let n_new = 5usize;
        let old_sharder = TargetSharder::new(n_old, 0, 1).unwrap();
        let new_sharder = TargetSharder::new(n_new, 0, 1).unwrap();

        let total = 5000usize;
        let mut moved = 0usize;
        for i in 0..total {
            let key = format!("node-exporter|host-{i:04}:9100");
            let o1 = old_sharder.owners(&key)[0];
            let o2 = new_sharder.owners(&key)[0];
            if o1 != o2 {
                // In HRW, any moved target MUST move to the newly added member (n_old)!
                assert_eq!(
                    o2, n_old,
                    "HRW must only relocate targets to the new member"
                );
                moved += 1;
            }
        }
        // Ideal movement is 1/5 = 20% = 1000 targets. Check within [17%, 23%].
        let ratio = moved as f64 / total as f64;
        assert!(
            (0.17..=0.23).contains(&ratio),
            "expected ~20% movement on 4->5 scale-out, got {:.2}%",
            ratio * 100.0
        );
    }
}

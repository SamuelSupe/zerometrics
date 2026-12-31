use super::{Tenant, TenantId};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Creating,
    #[default]
    Active,
    ReadOnly,
    Frozen,
    PendingDeletion,
    Purged,
}
impl State {
    pub fn readable(self) -> bool {
        matches!(self, Self::Active | Self::ReadOnly)
    }
    pub fn writable(self) -> bool {
        self == Self::Active
    }
    pub fn maintenance(self) -> bool {
        self.readable()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Record {
    pub tenant: Tenant,
    pub auth_epoch: u64,
    pub policy_version: u64,
    pub quota_version: u64,
    pub binding_version: u64,
    /// Pin all historical object namespaces without storing connection details.
    pub bindings: std::collections::BTreeMap<String, std::collections::BTreeMap<u64, [u8; 32]>>,
    pub dictionary: u64,
    pub deletion_generation: u64,
    pub delete_after: Option<i64>,
    pub effective_at: i64,
    pub tier_since: std::collections::BTreeMap<String, i64>,
    /// A reserved ID stays inaccessible until every restored shard is verified.
    pub restoring: Option<[u8; 32]>,
    /// Remains pending, but cannot be cancelled once reclamation may have begun.
    pub purge_started_at: Option<i64>,
    pub temporary_reads: std::collections::BTreeMap<String, i64>,
}
impl Record {
    pub fn new(tenant: Tenant, binding_version: u64) -> Self {
        Self {
            tenant,
            auth_epoch: 1,
            policy_version: 1,
            quota_version: 1,
            binding_version,
            bindings: Default::default(),
            dictionary: 1,
            deletion_generation: 0,
            delete_after: None,
            effective_at: i64::MIN,
            tier_since: Default::default(),
            restoring: None,
            purge_started_at: None,
            temporary_reads: Default::default(),
        }
    }
    pub fn id(&self) -> TenantId {
        self.tenant.id
    }
    pub fn transition(&self, state: State, now: i64, grace: i64) -> Result<Self> {
        use State::*;
        let mut next = self.clone();
        ensure!(self.restoring.is_none(), "restore is still in progress");
        ensure!(
            self.purge_started_at.is_none(),
            "irreversible deletion has started"
        );
        let prior = self.tenant.state;
        ensure!(prior != Purged, "tenant id is permanently retired");
        if prior == state {
            return Ok(next);
        }
        ensure!(
            matches!(
                (prior, state),
                (Creating, Active | Frozen | PendingDeletion)
                    | (
                        Active | ReadOnly | Frozen,
                        Active | ReadOnly | Frozen | PendingDeletion
                    )
                    | (PendingDeletion, Frozen | Purged)
            ),
            "invalid tenant state transition"
        );
        if state == Purged {
            ensure!(
                !self.tenant.retention_hold && self.delete_after.is_some_and(|d| now >= d),
                "tenant is protected"
            );
            next.purge_started_at = Some(now);
            next.auth_epoch += 1;
            return Ok(next);
        }
        next.delete_after = (state == PendingDeletion).then(|| now.saturating_add(grace));
        if state == PendingDeletion {
            next.deletion_generation += 1;
        }
        next.auth_epoch += 1;
        if !state.readable() {
            next.temporary_reads.clear();
        }
        next.tenant.state = state;
        Ok(next)
    }
    pub fn purging(&self) -> bool {
        self.tenant.state == State::PendingDeletion && self.purge_started_at.is_some()
    }
    pub fn finish_purge(&mut self, epoch: u64) -> Result<()> {
        ensure!(
            self.auth_epoch == epoch
                && !self.tenant.retention_hold
                && self.purge_started_at.is_some(),
            "wrong deletion generation"
        );
        self.tenant.state = State::Purged;
        self.tenant.name.clear();
        self.tenant.placement_id.clear();
        self.tenant.storage_binding = None;
        self.tenant.storage_binding_version = None;
        self.bindings.clear();
        self.tenant.policy = Default::default();
        self.tenant.quotas = Default::default();
        self.tenant.ha = None;
        self.binding_version = 0;
        self.tier_since.clear();
        Ok(())
    }
    /// Latest UTC boundary shared by every newly added rollup interval.
    pub fn tier_boundary(&self, record: &Self, at: i64) -> Result<i64> {
        let mut step = 1i64;
        for t in &record.tenant.policy.tiers {
            if self.tenant.policy.tiers.iter().any(|v| v.name == t.name) {
                continue;
            }
            let interval = t.interval.as_millis() as i64;
            let (mut a, mut b) = (step, interval);
            while b != 0 {
                (a, b) = (b, a % b);
            }
            step = (step / a)
                .checked_mul(interval)
                .ok_or_else(|| anyhow::anyhow!("new tiers have no representable common step"))?;
        }
        at.checked_sub(at.rem_euclid(step))
            .ok_or_else(|| anyhow::anyhow!("invalid policy boundary"))
    }
    pub fn revise(&self, mut next: Self, boundary: i64) -> Result<Self> {
        ensure!(
            self.restoring.is_none()
                && self.id() == next.id()
                && self.tenant.state == next.tenant.state
                && !matches!(self.tenant.state, State::PendingDeletion | State::Purged),
            "invalid tenant revision"
        );
        for (id, history) in &self.bindings {
            let target = next.bindings.entry(id.clone()).or_default();
            for (&v, &fingerprint) in history {
                ensure!(
                    target
                        .insert(v, fingerprint)
                        .is_none_or(|other| other == fingerprint),
                    "a binding version cannot be relocated"
                );
            }
        }
        let old = &self.tenant.policy;
        let new = &next.tenant.policy;
        ensure!(
            !old.raw_storage.remote() || new.raw_storage.remote(),
            "raw object storage cannot be disabled until history is restored locally"
        );
        for tier in &old.tiers {
            let candidate = new.tiers.iter().find(|t| t.name == tier.name);
            ensure!(
                candidate.is_some_and(|c| c.interval == tier.interval
                    && c.rules == tier.rules
                    && c.storage.location == tier.storage.location),
                "preserve existing tiers and use a new name for changed semantics"
            );
        }
        ensure!(
            boundary >= self.effective_at,
            "policy activation precedes the current generation"
        );
        next.auth_epoch = self.auth_epoch + 1;
        next.policy_version = self.policy_version
            + u64::from(
                old != new
                    || self.tenant.storage_binding != next.tenant.storage_binding
                    || self.binding_version != next.binding_version,
            );
        next.quota_version =
            self.quota_version + u64::from(self.tenant.quotas != next.tenant.quotas);
        next.tier_since.clone_from(&self.tier_since);
        for tier in new
            .tiers
            .iter()
            .filter(|t| old.tiers.iter().all(|v| v.name != t.name))
        {
            ensure!(
                boundary.rem_euclid(tier.interval.as_millis() as i64) == 0,
                "activation must align with each new UTC window"
            );
            next.tier_since.insert(tier.name.clone(), boundary);
        }
        next.effective_at = if self.tier_since == next.tier_since {
            self.effective_at
        } else {
            boundary
        };
        next.dictionary = self.dictionary;
        next.deletion_generation = self.deletion_generation;
        next.temporary_reads.clone_from(&self.temporary_reads);
        Ok(next)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Audit {
    pub at: i64,
    pub request: [u8; 16],
    pub actor: String,
    pub grantee: Option<String>,
    pub tenant: TenantId,
    pub source: Option<TenantId>,
    pub operation: String,
    pub reason: String,
    pub result: String,
}
impl Audit {
    pub fn cleared(audits: &[Self], tenant: TenantId) -> Result<Self> {
        let mut audit = audits
            .iter()
            .rev()
            .find(|v| v.tenant == tenant && v.operation == "purge")
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing purge audit"))?;
        audit.result = "serving_data_removed".into();
        Ok(audit)
    }
}
#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deletion {
    pub logical_inaccessible: bool,
    pub physical_complete: bool,
    pub blockers: std::collections::BTreeSet<String>,
}
impl Deletion {
    pub fn begin(r: &Record, now: i64) -> Self {
        let mut d = Self {
            logical_inaccessible: matches!(r.tenant.state, State::PendingDeletion | State::Purged),
            ..Default::default()
        };
        if r.tenant.retention_hold {
            d.blockers.insert("retention_hold".into());
        }
        if r.tenant.state == State::PendingDeletion && !r.purging() {
            d.blockers.insert(
                if r.delete_after.is_some_and(|n| n > now) {
                    "cancellation_window"
                } else {
                    "awaiting_purge"
                }
                .into(),
            );
        }
        d
    }
    pub fn finish(&mut self, r: &Record) {
        self.physical_complete = r.tenant.state == State::Purged && self.blockers.is_empty();
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Revision {
    pub next: Record,
    pub audit: Audit,
}
impl Revision {
    /// Only a change of archive destination needs a live provider. In
    /// particular, an outage must never impede revocation or a freeze.
    pub fn changes_archive(&self, current: Option<&Record>) -> bool {
        let remote = |r: &Record| r.tenant.policy.remote();
        remote(&self.next)
            && current.is_none_or(|old| {
                !remote(old)
                    || old.binding_version != self.next.binding_version
                    || old.tenant.storage_binding != self.next.tenant.storage_binding
            })
    }
    pub fn check(&self, current: Option<&Record>) -> Result<()> {
        ensure!(
            self.next.id() == self.audit.tenant
                && !self.audit.reason.trim().is_empty()
                && self.audit.reason.len() <= 1024
                && !self.audit.actor.is_empty(),
            "invalid audit context"
        );
        if let Some(old) = current {
            ensure!(
                old.tenant.state != State::Purged
                    && !old.purging()
                    && self.next.tenant.state != State::Purged
                    && self.next.auth_epoch == old.auth_epoch + 1
                    && old.dictionary == self.next.dictionary,
                "stale or reused tenant identity"
            );
        } else {
            ensure!(
                self.next.auth_epoch == 1 && self.next.dictionary == 1,
                "invalid initial generation"
            );
        }
        Ok(())
    }
}

use super::{Tenant, TenantId};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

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

macro_rules! dir_types {
    {
        record { $($rf:ident : $rt:ty = $rd:expr),+ $(,)? }
        structs { $($(#[$m:meta])* pub struct $sn:ident { $($f:ident : $t:ty),+ $(,)? })+ }
    } => {
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
        pub struct Record { pub tenant: Tenant, $(pub $rf: $rt,)+ }
        impl Record {
            pub fn new(tenant: Tenant, bv: u64) -> Self { let mut r = Self { tenant, $($rf: $rd,)+ }; r.binding_version = bv; r }
        }
        $($(#[$m])* pub struct $sn { $(pub $f: $t,)+ })+
    };
}
dir_types! {
    record {
        auth_epoch: u64 = 1, policy_version: u64 = 1, quota_version: u64 = 1, binding_version: u64 = 0,
        bindings: BTreeMap<String, BTreeMap<u64, [u8; 32]>> = Default::default(), dictionary: u64 = 1,
        deletion_generation: u64 = 0, delete_after: Option<i64> = None, effective_at: i64 = i64::MIN,
        tier_since: BTreeMap<String, i64> = Default::default(), restoring: Option<[u8; 32]> = None,
        purge_started_at: Option<i64> = None, temporary_reads: BTreeMap<String, i64> = Default::default(),
    }
    structs {
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
        pub struct Audit { at: i64, request: [u8; 16], actor: String, grantee: Option<String>, tenant: TenantId, source: Option<TenantId>, operation: String, reason: String, result: String }
        #[derive(Default, Clone, Debug, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
        pub struct Deletion { logical_inaccessible: bool, physical_complete: bool, blockers: BTreeSet<String> }
        #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
        pub struct Revision { next: Record, audit: Audit }
    }
}

impl Record {
    pub fn id(&self) -> TenantId {
        self.tenant.id
    }
    pub fn purging(&self) -> bool {
        self.tenant.state == State::PendingDeletion && self.purge_started_at.is_some()
    }
    pub fn transition(&self, state: State, now: i64, grace: i64) -> Result<Self> {
        use State::*;
        let (mut next, prior) = (self.clone(), self.tenant.state);
        let ready = self.restoring.is_none() && self.purge_started_at.is_none() && prior != Purged;
        ensure!(ready, "tenant state cannot transition");
        if prior == state {
            return Ok(next);
        }
        let ok = matches!(
            (prior, state),
            (Creating, Active | Frozen | PendingDeletion)
                | (
                    Active | ReadOnly | Frozen,
                    Active | ReadOnly | Frozen | PendingDeletion
                )
                | (PendingDeletion, Frozen | Purged)
        );
        ensure!(ok, "invalid tenant state transition");
        if state == Purged {
            let can = !self.tenant.retention_hold && self.delete_after.is_some_and(|d| now >= d);
            ensure!(can, "tenant is protected");
            (next.purge_started_at, next.auth_epoch) = (Some(now), next.auth_epoch + 1);
            return Ok(next);
        }
        next.delete_after = (state == PendingDeletion).then(|| now.saturating_add(grace));
        next.deletion_generation += u64::from(state == PendingDeletion);
        next.auth_epoch += 1;
        if !state.readable() {
            next.temporary_reads.clear();
        }
        next.tenant.state = state;
        Ok(next)
    }
    pub fn finish_purge(&mut self, epoch: u64) -> Result<()> {
        let ok = self.auth_epoch == epoch
            && !self.tenant.retention_hold
            && self.purge_started_at.is_some();
        ensure!(ok, "wrong deletion generation");
        let t = &mut self.tenant;
        (t.state, t.storage_binding, t.storage_binding_version) = (State::Purged, None, None);
        (t.ha, t.policy, t.quotas, self.binding_version) =
            (None, Default::default(), Default::default(), 0);
        t.name.clear();
        t.placement_id.clear();
        self.bindings.clear();
        self.tier_since.clear();
        Ok(())
    }
    pub fn tier_boundary(&self, rec: &Self, at: i64) -> Result<i64> {
        let mut step = 1i64;
        for t in &rec.tenant.policy.tiers {
            if self.tenant.policy.tiers.iter().any(|v| v.name == t.name) {
                continue;
            }
            let iv = t.interval.as_millis() as i64;
            let (mut a, mut b) = (step, iv);
            while b != 0 {
                (a, b) = (b, a % b);
            }
            step = (step / a).checked_mul(iv).context("no common tier step")?;
        }
        at.checked_sub(at.rem_euclid(step))
            .context("invalid policy boundary")
    }
    pub fn revise(&self, mut next: Self, boundary: i64) -> Result<Self> {
        let (ot, nt) = (&self.tenant, &next.tenant);
        let live = !matches!(ot.state, State::PendingDeletion | State::Purged);
        let ok = self.restoring.is_none() && ot.id == nt.id && ot.state == nt.state && live;
        ensure!(ok, "invalid revision");
        for (id, hist) in &self.bindings {
            let dst = next.bindings.entry(id.clone()).or_default();
            for (&v, &fp) in hist {
                let same = dst.insert(v, fp).is_none_or(|o| o == fp);
                ensure!(same, "binding relocated");
            }
        }
        let (old, new) = (&ot.policy, &nt.policy);
        let raw_ok = !old.raw_storage.remote() || new.raw_storage.remote();
        ensure!(raw_ok, "raw object storage locked");
        for t in &old.tiers {
            let ok = |c: &crate::config::Tier| {
                c.interval == t.interval
                    && c.rules == t.rules
                    && c.storage.location == t.storage.location
            };
            let hit = new.tiers.iter().find(|c| c.name == t.name).is_some_and(ok);
            ensure!(hit, "tier incompatible");
        }
        ensure!(
            boundary >= self.effective_at,
            "policy activation precedes current generation"
        );
        let pol = old != new
            || ot.storage_binding != nt.storage_binding
            || self.binding_version != next.binding_version;
        next.auth_epoch = self.auth_epoch + 1;
        next.policy_version = self.policy_version + u64::from(pol);
        next.quota_version = self.quota_version + u64::from(ot.quotas != nt.quotas);
        next.tier_since.clone_from(&self.tier_since);
        for t in &new.tiers {
            if old.tiers.iter().any(|v| v.name == t.name) {
                continue;
            }
            let aligned = boundary.rem_euclid(t.interval.as_millis() as i64) == 0;
            ensure!(aligned, "unaligned tier boundary");
            next.tier_since.insert(t.name.clone(), boundary);
        }
        next.effective_at = if self.tier_since == next.tier_since {
            self.effective_at
        } else {
            boundary
        };
        (next.dictionary, next.deletion_generation) = (self.dictionary, self.deletion_generation);
        next.temporary_reads.clone_from(&self.temporary_reads);
        Ok(next)
    }
}

impl Audit {
    pub fn cleared(audits: &[Self], tenant: TenantId) -> Result<Self> {
        let mut a = audits
            .iter()
            .rev()
            .find(|v| v.tenant == tenant && v.operation == "purge")
            .cloned()
            .context("missing purge audit")?;
        a.result = "serving_data_removed".into();
        Ok(a)
    }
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
            let b = if r.delete_after.is_some_and(|n| n > now) {
                "cancellation_window"
            } else {
                "awaiting_purge"
            };
            d.blockers.insert(b.into());
        }
        d
    }
    pub fn finish(&mut self, r: &Record) {
        self.physical_complete = r.tenant.state == State::Purged && self.blockers.is_empty();
    }
}
impl Revision {
    pub fn changes_archive(&self, cur: Option<&Record>) -> bool {
        let n = &self.next;
        let ch = |o: &Record| {
            !o.tenant.policy.remote()
                || o.binding_version != n.binding_version
                || o.tenant.storage_binding != n.tenant.storage_binding
        };
        n.tenant.policy.remote() && cur.is_none_or(ch)
    }
    pub fn check(&self, cur: Option<&Record>) -> Result<()> {
        let a = &self.audit;
        let ok = self.next.id() == a.tenant
            && !a.reason.trim().is_empty()
            && a.reason.len() <= 1024
            && !a.actor.is_empty();
        ensure!(ok, "invalid audit context");
        match cur {
            Some(o) => {
                let live = o.tenant.state != State::Purged
                    && !o.purging()
                    && self.next.tenant.state != State::Purged;
                let ok = live
                    && self.next.auth_epoch == o.auth_epoch + 1
                    && o.dictionary == self.next.dictionary;
                ensure!(ok, "stale tenant identity");
            }
            None => {
                let ok = self.next.auth_epoch == 1 && self.next.dictionary == 1;
                ensure!(ok, "invalid initial generation");
            }
        }
        Ok(())
    }
}

//! One non-transferable share per signed gateway identity. Storage quotas
//! are divided by slot in Record::engine and never consume gateway credits.
use super::{
    Client,
    config::{Deployment, QuotaStrategy},
};
use crate::tenant::{
    Quotas, TenantId,
    auth::Grant,
    quota::{Charge, Ledger, Report},
};
use anyhow::{Result, ensure};
use parking_lot::Mutex;
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Budgets(Mutex<BTreeMap<TenantId, Ledger>>);

fn allot(total: u64, index: u32, count: u32, mode: QuotaStrategy, burst: u64) -> u64 {
    let base = crate::tenant::share(total, index, count);
    match mode {
        QuotaStrategy::StrictStatic => base,
        QuotaStrategy::ElasticLocal => {
            base.saturating_add(base.saturating_mul(burst).div_ceil(100))
        }
    }
}
fn local(cfg: &Deployment, who: &str, mut q: Quotas) -> Result<Quotas> {
    let insert = who.starts_with("insert-");
    let prefix = if insert { "insert-" } else { "select-" };
    let ids = cfg
        .transport
        .clients
        .iter()
        .filter(|s| s.starts_with(prefix));
    let count = ids.clone().count() as u32;
    let index = ids.into_iter().position(|s| s == who);
    ensure!(index.is_some(), "gateway has no assigned budget");
    let shares: &mut [&mut Option<u64>] = if insert {
        &mut [
            &mut q.samples_per_second,
            &mut q.decoded_bytes_per_second,
            &mut q.queued_bytes,
        ]
    } else {
        &mut [
            &mut q.concurrent_queries,
            &mut q.queued_queries,
            &mut q.cold_read_mib_per_second,
        ]
    };
    for limit in shares {
        **limit = limit.map(|v| {
            allot(
                v,
                index.unwrap() as u32,
                count,
                cfg.quota_strategy,
                cfg.burst_percent,
            )
        });
    }
    Ok(q)
}
impl Client {
    pub(super) fn charge(&self, grant: Grant, op: Charge) -> Result<bool> {
        let d = self.current()?;
        let record = d
            .available(grant.tenant)
            .ok_or_else(|| anyhow::anyhow!("tenant unavailable"))?;
        let at = super::wall_ms();
        ensure!(
            grant.ingress == xxhash_rust::xxh3::xxh3_64(self.net.id.as_bytes())
                && grant.permits(record, grant.action)
                && (grant.fresh(at) || matches!(op, Charge::Release { .. })),
            "stale quota grant"
        );
        let limits = local(self.cfg(), &self.net.id, record.tenant.quotas.clone())?;
        Ok(self
            .budgets
            .0
            .lock()
            .entry(grant.tenant)
            .or_default()
            .charge(&limits, at, op))
    }
    pub(super) fn report(&self, tenant: TenantId) -> Report {
        self.budgets
            .0
            .lock()
            .entry(tenant)
            .or_default()
            .report(super::wall_ms())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_shares_do_not_create_extra_credits_when_budget_is_small() {
        for budget in [1, 3, 10, 1_000_000, u64::MAX] {
            let total: u128 = (0..7)
                .map(|i| u128::from(allot(budget, i, 7, QuotaStrategy::StrictStatic, 50)))
                .sum();
            assert_eq!(total, u128::from(budget));
        }
        assert_eq!(allot(100, 1, 4, QuotaStrategy::ElasticLocal, 20), 30);
    }
}

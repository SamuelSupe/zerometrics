//! The 0.3 tenant bundle is an interchange format only. Never open an old
//! node's catalog, WAL or storage directory. The row frames are unchanged,
//! but bincode has no tagged fields, so the v3 root needs its original layout.
use super::*;
use crate::{
    config::{Tier, duration},
    tenant::{Policy, State, Tenant},
};
use std::{collections::BTreeMap, time::Duration};

#[derive(Deserialize)]
struct Tenant03 {
    id: TenantId,
    name: String,
    state: State,
    placement_id: String,
    storage_binding: Option<String>,
    storage_binding_version: Option<u64>,
    retention_hold: bool,
    // Source rate limits never grant any rights on the destination.
    _quotas: [Option<u64>; 20],
    #[serde(with = "duration")]
    backfill_window: Duration,
    #[serde(with = "duration")]
    raw_retention: Duration,
    tiers: Vec<Tier>,
}
#[derive(Deserialize)]
struct Record03 {
    tenant: Tenant03,
    auth_epoch: u64,
    policy_version: u64,
    quota_version: u64,
    binding_version: u64,
    bindings: BTreeMap<String, BTreeMap<u64, Hash>>,
    dictionary: u64,
    deletion_generation: u64,
    delete_after: Option<i64>,
    effective_at: i64,
    tier_since: BTreeMap<String, i64>,
    restoring: Option<Hash>,
    purge_started_at: Option<i64>,
    temporary_reads: BTreeMap<String, i64>,
}

pub(super) fn read(bytes: &[u8]) -> Result<Root> {
    let root: Root<Record03> = wire::decode(bytes)?;
    let r = root.record;
    let t = r.tenant;
    Ok(Root {
        version: root.version,
        cluster: root.cluster,
        replicated: root.replicated,
        at: root.at,
        shards: root.shards,
        record: Record {
            tenant: Tenant {
                id: t.id,
                name: t.name,
                state: t.state,
                placement_id: t.placement_id,
                storage_binding: t.storage_binding,
                storage_binding_version: t.storage_binding_version,
                retention_hold: t.retention_hold,
                quotas: Default::default(),
                ha: None,
                policy: Policy {
                    backfill_window: t.backfill_window,
                    raw_retention: t.raw_retention,
                    tiers: t.tiers,
                    raw_storage: Default::default(),
                },
            },
            auth_epoch: r.auth_epoch,
            policy_version: r.policy_version,
            quota_version: r.quota_version,
            binding_version: r.binding_version,
            bindings: r.bindings,
            dictionary: r.dictionary,
            deletion_generation: r.deletion_generation,
            delete_after: r.delete_after,
            effective_at: r.effective_at,
            tier_since: r.tier_since,
            restoring: r.restoring,
            purge_started_at: r.purge_started_at,
            temporary_reads: r.temporary_reads,
        },
    })
}

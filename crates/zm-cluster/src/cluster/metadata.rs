//! Metric descriptions are replicated data. Order updates per metric,
//! independent of arrival order on different gateways. A partial batch
//! cannot replace descriptions of metrics that it did not include.
use super::{
    Client,
    config::NodeId,
    manifest::Catalog,
    wire::{self, Call, Id, Meta, Order, Reply},
};
use crate::{
    model::Metadata,
    tenant::{
        TenantId,
        auth::{Action, Grant},
    },
};
use anyhow::{Result, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::time::Instant;

pub type Values = BTreeMap<String, (Order, Metadata)>;
pub(super) fn merge(values: &mut Values, delta: Values) -> Result<bool> {
    let mut changed = false;
    for (key, (order, value)) in delta {
        if let Some((old, prior)) = values.get(&key) {
            ensure!(
                order != *old || *prior == value,
                "metadata update identity conflict"
            );
            if order <= *old {
                continue;
            }
        }
        values.insert(key, (order, value));
        changed = true;
    }
    Ok(changed)
}
pub(super) fn plain(values: &Values) -> Meta {
    values
        .iter()
        .map(|(k, (_, v))| (k.clone(), v.clone()))
        .collect()
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Snapshot,
    Verify,
    Repair,
}
impl Client {
    async fn put_descriptions(&self, d: &Catalog, call: Call, until: Instant) -> Result<()> {
        let mode = self.cfg().write_mode;
        let covered = |success: &BTreeSet<NodeId>| {
            std::iter::once(&d.route.ring)
                .chain(d.route.pending.as_ref().map(|t| &t.next))
                .all(|ring| {
                    ring.ranges
                        .iter()
                        .all(|r| r.votes(|id| success.contains(&id)) >= mode.acks())
                })
        };
        let mut pending = d.route.nodes();
        let mut success = BTreeSet::new();
        let now = Instant::now();
        // Offer every active node the update. Reserve time for the samples
        // and, if coverage was lost, one retry of uncertain deliveries only.
        // Reuse the order and contents even if a reply was lost after fsync.
        let first = now + until.saturating_duration_since(now) / 3;
        let call = &call;
        for (retry, deadline) in [(false, first), (true, until)] {
            if pending.is_empty() || Instant::now() >= deadline {
                break;
            }
            let mut replies: FuturesUnordered<_> = std::mem::take(&mut pending)
                .into_iter()
                .map(|node| async move { (node, self.net.call(node, call, deadline).await) })
                .collect();
            while let Some((node, result)) = replies.next().await {
                match result {
                    Ok(Reply::Done) => {
                        success.insert(node);
                        if retry && covered(&success) {
                            return Ok(());
                        }
                    }
                    Err(error) => {
                        tracing::debug!(node, %error, "metadata delivery unconfirmed");
                        pending.insert(node);
                    }
                    Ok(_) => {}
                }
            }
            if covered(&success) {
                return Ok(());
            }
        }
        anyhow::bail!(
            "incomplete metadata coverage ({} confirmations)",
            success.len()
        )
    }
    pub(super) async fn metadata(
        &self,
        grant: Grant,
        values: Option<&Meta>,
        received: i64,
        id: Id,
        until: Instant,
    ) -> Result<Arc<Catalog>> {
        let d = self.current()?;
        ensure!(
            grant.fresh(super::wall_ms())
                && d.available(grant.tenant)
                    .is_some_and(|r| grant.permits(r, Action::Write)),
            "write authority expired"
        );
        if let Some(values) = values
            && !values.is_empty()
        {
            wire::check_metadata(values)?;
            let order = Order {
                received,
                id,
                ordinal: 0,
            };
            self.put_descriptions(
                &d,
                Call::PutMetadata {
                    grant,
                    order,
                    values: values.clone(),
                },
                until,
            )
            .await?;
        }
        Ok(d)
    }
    pub(super) async fn read_metadata(&self, grant: Grant, until: Instant) -> Result<Meta> {
        let d = self.current()?;
        let mode = self.cfg().write_mode;
        let mut values = Values::new();
        let mut success = BTreeSet::new();
        let mut replies: FuturesUnordered<_> = d
            .route
            .ring
            .active
            .iter()
            .copied()
            .map(|node| async move {
                (
                    node,
                    self.net
                        .call(node, &Call::ReadMetadata { grant }, until)
                        .await,
                )
            })
            .collect();
        while let Some((node, result)) = replies.next().await {
            let Ok(Reply::Schema(v)) = result else {
                continue;
            };
            merge(&mut values, *v)?;
            success.insert(node);
            // Each family has its own total order. Once every possible
            // write set intersects the observed native readers, a silent
            // peer cannot be the only holder of any acknowledged update.
            if success.len() >= mode.reads()
                && d.route.ring.ranges.iter().all(|r| {
                    r.owners.iter().filter(|id| success.contains(id)).count() >= r.reads(mode)
                })
            {
                return Ok(plain(&values));
            }
        }
        anyhow::bail!("incomplete metadata coverage")
    }
    /// Administrative barriers require every target, including joining
    /// owners that are not yet members of the read ring.
    pub(super) async fn schema(
        &self,
        t: TenantId,
        purpose: Purpose,
        until: Instant,
    ) -> Result<Values> {
        self.schema_except(t, purpose, until, &BTreeSet::new())
            .await
    }
    pub(super) async fn schema_except(
        &self,
        t: TenantId,
        purpose: Purpose,
        until: Instant,
        isolated: &BTreeSet<NodeId>,
    ) -> Result<Values> {
        let mut joined = Values::new();
        let mut observed = BTreeMap::new();
        for n in self.current()?.route.nodes().difference(isolated).copied() {
            let Reply::Schema(v) = self.net.call(n, &Call::Schema { tenant: t }, until).await?
            else {
                anyhow::bail!("metadata read failed")
            };
            merge(&mut joined, *v.clone())?;
            observed.insert(n, *v);
        }
        if purpose == Purpose::Repair {
            for (n, v) in observed {
                if v != joined {
                    ensure!(
                        matches!(
                            self.net
                                .call(
                                    n,
                                    &Call::MergeSchema {
                                        tenant: t,
                                        values: joined.clone()
                                    },
                                    until
                                )
                                .await?,
                            Reply::Done
                        ),
                        "metadata repair failed"
                    );
                    ensure!(
                        matches!(self.net.call(n, &Call::Schema {tenant:t}, until).await?,
                        Reply::Schema(actual) if joined.iter().all(|(name, value)| actual.get(name)
                            .is_some_and(|after| after == value || after.0 > value.0))),
                        "metadata recheck failed"
                    );
                }
            }
        } else if purpose == Purpose::Verify {
            ensure!(
                observed.values().all(|v| *v == joined),
                "replica metadata diverged"
            );
        }
        Ok(joined)
    }
}

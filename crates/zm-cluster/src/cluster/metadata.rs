//! Metric descriptions are replicated data ordered per metric across gateways.
use super::wire::{self, Call, Id, Meta, Order, Reply};
use super::{Client, config::NodeId, manifest::Catalog, ring::Ring};
use crate::model::Metadata;
use crate::tenant::TenantId;
use crate::tenant::auth::{Action, Grant};
use anyhow::{Result, bail, ensure};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::time::Instant;

pub type Values = BTreeMap<String, (Order, Metadata)>;
pub(super) fn merge(values: &mut Values, delta: Values) -> Result<bool> {
    let mut changed = false;
    for (k, (ord, val)) in delta {
        if let Some((old, prior)) = values.get(&k) {
            ensure!(ord != *old || *prior == val, "metadata update conflict");
            if ord <= *old {
                continue;
            }
        }
        values.insert(k, (ord, val));
        changed = true;
    }
    Ok(changed)
}
pub(super) fn plain(v: &Values) -> Meta {
    v.iter().map(|(k, x)| (k.clone(), x.1.clone())).collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Purpose {
    Snapshot,
    Verify,
    Repair,
}

impl Client {
    fn fanout<'a>(
        &'a self,
        nodes: impl IntoIterator<Item = NodeId>,
        call: &'a Call,
        dl: Instant,
    ) -> FuturesUnordered<impl Future<Output = (NodeId, Result<Reply>)> + 'a> {
        nodes
            .into_iter()
            .map(move |n| async move { (n, self.net.call(n, call, dl).await) })
            .collect()
    }
    async fn get_schema(
        &self,
        n: NodeId,
        tenant: TenantId,
        dl: Instant,
        err: &str,
    ) -> Result<Values> {
        let Reply::Schema(v) = self.net.call(n, &Call::Schema { tenant }, dl).await? else {
            bail!("{err}")
        };
        Ok(*v)
    }
    async fn put_descriptions(&self, d: &Catalog, call: Call, until: Instant) -> Result<()> {
        let acks = self.cfg().write_mode.acks();
        let ok_ring = |r: &Ring, ok: &BTreeSet<NodeId>| {
            r.ranges
                .iter()
                .all(|x| x.votes(|id| ok.contains(&id)) >= acks)
        };
        let covered = |ok: &_| {
            ok_ring(&d.route.ring, ok)
                && d.route
                    .pending
                    .as_ref()
                    .is_none_or(|t| ok_ring(&t.next, ok))
        };
        let (mut pending, mut ok) = (d.route.nodes(), BTreeSet::new());
        let first = Instant::now() + until.saturating_duration_since(Instant::now()) / 3;
        for (retry, dl) in [(false, first), (true, until)] {
            if pending.is_empty() || Instant::now() >= dl {
                break;
            }
            let mut replies = self.fanout(std::mem::take(&mut pending), &call, dl);
            while let Some((n, res)) = replies.next().await {
                match res {
                    Ok(Reply::Done) => {
                        ok.insert(n);
                        if retry && covered(&ok) {
                            return Ok(());
                        }
                    }
                    Err(e) => {
                        tracing::debug!(node = n, %e, "metadata unconfirmed");
                        pending.insert(n);
                    }
                    Ok(_) => {}
                }
            }
            if covered(&ok) {
                return Ok(());
            }
        }
        bail!("incomplete metadata coverage ({} confirmations)", ok.len())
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
        let ok = grant.fresh(super::wall_ms())
            && d.available(grant.tenant)
                .is_some_and(|r| grant.permits(r, Action::Write));
        ensure!(ok, "write authority expired");
        if let Some(vals) = values.filter(|v| !v.is_empty()) {
            wire::check_metadata(vals)?;
            let order = Order {
                received,
                id,
                ordinal: 0,
            };
            let call = Call::PutMetadata {
                grant,
                order,
                values: vals.clone(),
            };
            self.put_descriptions(&d, call, until).await?;
        }
        Ok(d)
    }
    pub(super) async fn read_metadata(&self, grant: Grant, until: Instant) -> Result<Meta> {
        let (d, mode) = (self.current()?, self.cfg().write_mode);
        let (mut values, mut ok, ring) = (Values::new(), BTreeSet::new(), &d.route.ring);
        let call = Call::ReadMetadata { grant };
        let mut replies = self.fanout(ring.active.iter().copied(), &call, until);
        while let Some((n, res)) = replies.next().await {
            let Ok(Reply::Schema(v)) = res else { continue };
            merge(&mut values, *v)?;
            ok.insert(n);
            let done = ok.len() >= mode.reads()
                && ring
                    .ranges
                    .iter()
                    .all(|r| r.owners.iter().filter(|id| ok.contains(id)).count() >= r.reads(mode));
            if done {
                return Ok(plain(&values));
            }
        }
        bail!("incomplete metadata coverage")
    }
    pub(super) async fn schema(&self, t: TenantId, p: Purpose, until: Instant) -> Result<Values> {
        self.schema_except(t, p, until, &BTreeSet::new()).await
    }
    pub(super) async fn schema_except(
        &self,
        t: TenantId,
        purpose: Purpose,
        until: Instant,
        isolated: &BTreeSet<NodeId>,
    ) -> Result<Values> {
        let (mut joined, mut obs) = (Values::new(), BTreeMap::new());
        for n in self.current()?.route.nodes().difference(isolated).copied() {
            let v = self.get_schema(n, t, until, "metadata read failed").await?;
            merge(&mut joined, v.clone())?;
            obs.insert(n, v);
        }
        if purpose == Purpose::Repair {
            for (n, _) in obs.into_iter().filter(|(_, v)| *v != joined) {
                let call = Call::MergeSchema {
                    tenant: t,
                    values: joined.clone(),
                };
                let put = self.net.call(n, &call, until).await?;
                ensure!(matches!(put, Reply::Done), "metadata repair failed");
                let act = self
                    .get_schema(n, t, until, "metadata recheck failed")
                    .await?;
                let ok = joined
                    .iter()
                    .all(|(k, v)| act.get(k).is_some_and(|a| a == v || a.0 > v.0));
                ensure!(ok, "metadata recheck failed");
            }
        } else if purpose == Purpose::Verify {
            ensure!(
                obs.values().all(|v| *v == joined),
                "replica metadata diverged"
            );
        }
        Ok(joined)
    }
}

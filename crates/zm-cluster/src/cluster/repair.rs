//! Anti-entropy runs in a separate client. Every read and write is a
//! bounded request to one volume. No storage node knows a peer's data path.
mod blocks;
use super::{
    Client, Network,
    config::{NodeId, Shard},
    manifest::Catalog,
    snapshot,
    wire::{Call, Id, Reply},
};
use crate::{
    storage::object::transfer::{self, Piece},
    tenant::TenantId,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep};

type Parts = BTreeMap<TenantId, Piece>;
#[derive(Debug, Default, Serialize)]
pub(super) struct Report {
    pub checked: u64,
    pub verified: u64,
    pub empty_inventory: u64,
    pub repaired: u64,
    pub damaged: u64,
    pub missing: u64,
    pub divergent: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub resumed: u64,
    pub reused: u64,
    pub download_reused: u64,
    pub upload_reused: u64,
}
struct Repair<'a> {
    c: &'a Client,
    end: Instant,
    rate: u64,
    next: Instant,
    report: Report,
    tenant: Option<TenantId>,
    promote: bool,
    cleanup: bool,
    isolated: &'a BTreeSet<NodeId>,
}
impl Repair<'_> {
    async fn pace(&mut self, len: usize) -> Result<()> {
        self.next =
            self.next.max(Instant::now()) + Duration::from_secs_f64(len as f64 / self.rate as f64);
        ensure!(self.next < self.end, "repair bandwidth deadline");
        tokio::time::sleep_until(self.next).await;
        Ok(())
    }
    async fn round(
        &mut self,
        d: &Catalog,
        slot: Shard,
        id: Id,
        owners: &[NodeId],
        verify: bool,
    ) -> Result<Option<super::wire::Digest>> {
        let revision = d.route.revision();
        let c = self.c;
        let end = self.end;
        let reads = join_all(owners.iter().map(|&node| async move {
            let call = Call::Inspect {
                shard: slot,
                revision,
                id,
            };
            loop {
                ensure!(Instant::now() < end, "inspection deadline");
                match c
                    .net
                    .call(node, &call, c.deadline().min(end))
                    .await
                    .with_context(|| format!("inspect node {node}"))?
                {
                    Reply::Pending => sleep(Duration::from_millis(10)).await,
                    Reply::Inventory(v) => return Ok::<_, anyhow::Error>((node, Some(v))),
                    Reply::Corrupt => return Ok((node, None)),
                    Reply::Error(_) => {
                        bail!("node {node} could not verify slot {slot}; repair deferred")
                    }
                    _ => bail!("invalid repair inventory"),
                }
            }
        }))
        .await;
        let mut sources = reads.into_iter().collect::<Result<BTreeMap<_, _>>>()?;
        let original = d.route.ring.range(slot);
        ensure!(
            original
                .owners
                .iter()
                .filter(|n| sources.get(*n).is_some_and(Option::is_some))
                .count()
                >= original.reads(c.cfg().write_mode),
            "insufficient intact historical copies for slot {slot}"
        );
        // Never fill a fourth copy just to equalize checksums. A backup
        // becomes a full destination only when a missing new owner needs
        // its W3 vote during verified online promotion.
        let (promote, isolated) = (self.promote, self.isolated);
        let hint_only = |n| {
            d.route.hint(slot, n)
                && !(promote
                    && d.route.pending.as_ref().is_some_and(|t| {
                        t.next.range(slot).spares.iter().any(|s| {
                            s.node == n && s.replaces.iter().any(|owner| isolated.contains(owner))
                        })
                    }))
        };
        sources.retain(|&n, p| !hint_only(n) || !p.as_ref().is_some_and(|m| m.is_empty()));
        self.report.damaged += sources.values().filter(|v| v.is_none()).count() as u64;
        let Some(base) = sources.values().flatten().next() else {
            bail!("no repair source")
        };
        if let Some(tenant) = self.tenant {
            ensure!(
                sources.values().all(Option::is_some),
                "damaged slots require whole-slot repair"
            );
            if sources
                .values()
                .flatten()
                .all(|v| v.get(&tenant) == base.get(&tenant))
            {
                return Ok(Some(super::wire::sha256(&super::wire::encode(
                    &base.get(&tenant),
                )?)));
            }
        } else if sources.values().all(|v| v.as_ref() == Some(base)) {
            return Ok(Some(super::wire::sha256(&super::wire::encode(base)?)));
        }
        ensure!(
            !verify || sources.keys().any(|n| d.route.hint(slot, *n)),
            "replica contents differ"
        );
        let tenants = sources
            .values()
            .flatten()
            .flat_map(|m| m.keys().copied())
            .filter(|t| self.tenant.is_none_or(|only| only == *t))
            .collect::<BTreeSet<_>>();
        let dir = tempfile::TempDir::new()?;
        let mut desired = Parts::new();
        let mut names = BTreeMap::<TenantId, PathBuf>::new();
        for tenant in tenants {
            let copies: Vec<_> = sources
                .iter()
                .filter_map(|(&n, src)| Some((n, src.as_ref()?.get(&tenant)?)))
                .collect();
            self.report.missing += (sources.len() - copies.len()) as u64;
            // Identical copies can be reused locally. Fetch a copy only
            // if at least one destination has no such tenant.
            let (node, first) = copies[0];
            if copies.iter().all(|(_, piece)| *piece == first) {
                if copies.len() != sources.len() {
                    let path = dir.path().join(snapshot::name(&first.digest));
                    self.fetch(node, id, tenant, first, &path, None).await?;
                    names.insert(tenant, path);
                }
                desired.insert(tenant, first.clone());
                continue;
            }
            self.report.divergent += 1;
            let mut inputs = vec![];
            let mut seen = BTreeSet::new();
            for (node, part) in copies {
                let path = dir.path().join(snapshot::name(&part.digest));
                if seen.insert(part.digest) {
                    self.fetch(
                        node,
                        id,
                        tenant,
                        part,
                        &path,
                        inputs.first().map(PathBuf::as_path),
                    )
                    .await?;
                }
                inputs.push(path);
            }
            let tiers = d
                .records
                .get(&tenant)
                .context("unknown repair tenant")?
                .tenant
                .policy
                .tiers
                .clone();
            let path = dir.path().join(format!("merged-{tenant}"));
            let output = path.clone();
            let part =
                tokio::task::spawn_blocking(move || transfer::merge(&inputs, &output, &tiers))
                    .await??;
            names.insert(tenant, path);
            desired.insert(tenant, part);
        }
        let mut pending = Vec::new();
        let proof = super::wire::sha256(&super::wire::encode(&desired)?);
        let mut modified = false;
        for (node, source) in sources {
            if hint_only(node) && source.is_some() {
                continue;
            }
            let mut target = if self.tenant.is_some() {
                source.clone().unwrap_or_default()
            } else {
                Parts::new()
            };
            target.extend(desired.clone());
            if source.as_ref() == Some(&target) {
                continue;
            }
            ensure!(!verify, "replica contents differ");
            modified = true;
            for (&t, p) in &desired {
                let old = source.as_ref().and_then(|s| s.get(&t));
                if old == Some(p) {
                    self.report.reused += p.size;
                    continue;
                }
                let file = names.get(&t).context("missing repair source")?;
                let original = old.map(|s| dir.path().join(snapshot::name(&s.digest)));
                self.upload(node, id, t, p, file, original.as_deref())
                    .await?;
            }
            let call = Call::Replace {
                id,
                shard: slot,
                revision,
                parts: target,
            };
            // First contact launches the independent image builder. Finish
            // staging the other destinations before waiting on any one disk.
            // Poll and publish one by one, keeping a single bandwidth budget.
            if self.replace_step(node, &call).await? {
                self.report.repaired += 1;
            } else {
                pending.push((node, call));
            }
        }
        for (node, call) in pending {
            while !self.replace_step(node, &call).await? {
                sleep(Duration::from_millis(15)).await;
            }
            self.report.repaired += 1;
        }
        // During a live cutover compare the installed immutable prefix,
        // never the moving tail. Later writes satisfy both owner sets.
        Ok((self.promote || !modified).then_some(proof))
    }
    async fn replace_step(&self, node: NodeId, call: &Call) -> Result<bool> {
        ensure!(Instant::now() < self.end, "rebuild deadline on node {node}");
        match self
            .c
            .net
            .call(node, call, self.c.deadline().min(self.end))
            .await
            .with_context(|| format!("rebuild on node {node}"))?
        {
            Reply::Pending => Ok(false),
            Reply::Done => Ok(true),
            _ => bail!("replacement refused by node {node}"),
        }
    }
    async fn cut(
        &mut self,
        d: &Catalog,
        slot: Shard,
        verify: bool,
    ) -> Result<Option<super::wire::Digest>> {
        let mut owners = d.route.owners(slot);
        owners.retain(|n| !self.isolated.contains(n));
        let id = Id::new();
        // A slow upload to one owner must not expire the pinned WAL
        // suffix on its siblings. These renewals live only for this cut.
        let c = self.c;
        let end = self.end;
        let retain = async {
            let call = Call::RetainRepair { id };
            loop {
                sleep(Duration::from_secs(10)).await;
                let until = end.min(Instant::now() + Duration::from_secs(5));
                let _ = join_all(owners.iter().map(|&n| c.net.call(n, &call, until))).await;
            }
        };
        let cut = super::wall_ms();
        let r = tokio::select! {
            r=self.round(d,slot,id,&owners,verify)=>r,
            _=retain=>unreachable!(),
            _=tokio::time::sleep_until(end)=>Err(anyhow::anyhow!("repair deadline")),
        };
        let until = Instant::now() + Duration::from_secs(2);
        let close = Call::Release {
            handoff: self.cleanup,
            recheck: matches!(r, Ok(None)),
            id,
            verified_at: (!self.promote && self.tenant.is_none() && matches!(r, Ok(Some(_))))
                .then_some(cut),
        };
        let released = join_all(owners.iter().map(|&n| self.c.net.call(n, &close, until))).await;
        if r.is_ok() {
            ensure!(
                released.iter().all(|v| matches!(v, Ok(Reply::Done))),
                "slot {slot} release incomplete"
            );
        }
        r.with_context(|| format!("reconcile slot {slot}"))
    }
}

#[derive(Debug, clap::Args, Default)]
pub struct Scope {
    /// Single virtual slot. Otherwise the interval is [from-slot, to-slot).
    #[arg(long,conflicts_with_all=["from_slot","to_slot"])]
    pub shard: Option<Shard>,
    #[arg(long)]
    pub from_slot: Option<Shard>,
    #[arg(long)]
    pub to_slot: Option<Shard>,
    #[arg(long,value_parser=parse_tenant)]
    pub tenant: Option<TenantId>,
    #[arg(long, default_value_t = 1)]
    pub jobs: u32,
    /// Total transfer rate for this process, capped by the signed policy.
    #[arg(long)]
    pub rate_mib: Option<u64>,
    #[arg(long)]
    pub progress: Option<PathBuf>,
    #[arg(long)]
    pub verify_only: bool,
    #[arg(skip)]
    pub promote: bool,
    #[arg(skip)]
    pub isolated: BTreeSet<NodeId>,
}
fn parse_tenant(value: &str) -> Result<TenantId, String> {
    value.parse().map_err(str::to_owned)
}

#[derive(Serialize, Deserialize, Eq, PartialEq)]
struct Cursor {
    scope: String,
    next: Shard,
}
struct Progress<'a> {
    path: Option<&'a PathBuf>,
    cursor: Cursor,
    done: BTreeSet<Shard>,
}
impl Progress<'_> {
    fn complete(&mut self, slot: Shard) -> Result<()> {
        if let Some(path) = self.path {
            self.done.insert(slot);
            if slot == self.cursor.next {
                while self.done.remove(&self.cursor.next) {
                    self.cursor.next += 1;
                }
                snapshot::atomic(path, &serde_json::to_vec(&self.cursor)?)?;
            }
        }
        Ok(())
    }
}
impl Report {
    fn add(&mut self, r: Self) {
        self.checked += r.checked;
        self.verified += r.verified;
        self.empty_inventory += r.empty_inventory;
        self.repaired += r.repaired;
        self.damaged += r.damaged;
        self.missing += r.missing;
        self.divergent += r.divergent;
        self.downloaded += r.downloaded;
        self.uploaded += r.uploaded;
        self.resumed += r.resumed;
        self.reused += r.reused;
        self.download_reused += r.download_reused;
        self.upload_reused += r.upload_reused;
    }
}

// Admin/repair Status runs on the WAL owner. Its response is a fresh cut,
// never a cached gateway observation. If every eligible replica attests
// that it has no image or live tenant, there is no history to transfer.
// A WAL containing only catalog and metadata changes is harmless. This
// shortcut grants no retention watermark or handoff cleanup.
async fn empty_inventory_slots(
    c: &Client,
    d: &Catalog,
    scope: &Scope,
    range: std::ops::Range<Shard>,
    end: Instant,
) -> BTreeSet<Shard> {
    if scope.tenant.is_some() || range.len() <= 1 {
        return BTreeSet::new();
    }
    let nodes = d.route.nodes();
    let loads = c
        .inspect_nodes(
            nodes.difference(&scope.isolated).copied(),
            c.deadline().min(end),
        )
        .await;
    range
        .filter(|&slot| {
            d.route
                .owners(slot)
                .into_iter()
                .filter(|n| !scope.isolated.contains(n))
                .all(|id| {
                    loads.get(&id).is_some_and(|h| {
                        h.revision == d.route.revision()
                            && d.volumes.get(&id) == Some(&h.volume)
                            && h.slots.get(&slot).is_some_and(|s| s.empty_inventory)
                    })
                })
        })
        .collect()
}

pub(super) async fn once(c: &Client, s: &Scope, end: Instant) -> Result<(Report, String)> {
    let d = c.current()?;
    let start = s.shard.or(s.from_slot).unwrap_or(0);
    let stop = s
        .shard
        .map(|i| i.saturating_add(1))
        .or(s.to_slot)
        .unwrap_or(c.cfg().shard_count);
    ensure!(
        start < stop && stop <= c.cfg().shard_count,
        "invalid slot range"
    );
    if let Some(t) = s.tenant {
        ensure!(d.records.contains_key(&t), "unknown tenant");
    }
    if s.promote {
        let target = &d
            .route
            .pending
            .as_ref()
            .context("promotion needs a dual route")?
            .next;
        let mode = c.cfg().write_mode;
        for slot in start..stop {
            let old = d.route.ring.range(slot);
            let next = target.range(slot);
            let count = |r: &super::ring::Range| {
                r.owners.iter().filter(|n| !s.isolated.contains(n)).count()
            };
            ensure!(
                count(old) >= old.reads(mode)
                    && count(next) >= next.reads(mode)
                    && next.votes(|n| !s.isolated.contains(&n)) >= mode.acks(),
                "isolated members prevent safe historical or target coverage of slot {slot}"
            );
        }
    }
    let cap = c.cfg().resources.repair_mib_per_sec;
    let rate = s.rate_mib.unwrap_or(cap);
    ensure!(
        rate > 0 && rate <= cap && (1..=64).contains(&s.jobs),
        "invalid repair limits"
    );
    let jobs = s.jobs.min(stop - start);
    let name = snapshot::name(&super::wire::sha256(&super::wire::encode(&(
        c.cfg().digest,
        start,
        stop,
        s.tenant,
        s.verify_only,
    ))?));
    let mut cursor = Cursor {
        scope: name,
        next: start,
    };
    let _lock = if let Some(path) = &s.progress {
        let mut lock = path.as_os_str().to_owned();
        lock.push(".lock");
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(lock)?;
        f.try_lock().context("progress file already in use")?;
        if path.try_exists()? {
            let saved: Cursor = serde_json::from_slice(&std::fs::read(path)?)?;
            ensure!(
                saved.scope == cursor.scope && (start..=stop).contains(&saved.next),
                "repair progress belongs to a different scope"
            );
            if saved.next != stop {
                cursor = saved;
            }
        }
        Some(f)
    } else {
        None
    };
    let first = cursor.next;
    let progress = &parking_lot::Mutex::new(Progress {
        path: s.progress.as_ref(),
        cursor,
        done: BTreeSet::new(),
    });
    let mut descriptions = BTreeMap::new();
    for (&id, r) in &d.records {
        if s.tenant.is_none_or(|t| id == t) && r.purge_started_at.is_none() {
            use super::metadata::Purpose;
            let purpose = if s.verify_only {
                Purpose::Verify
            } else {
                Purpose::Repair
            };
            let rows = c
                .schema_except(id, purpose, c.deadline().min(end), &s.isolated)
                .await?;
            descriptions.insert(id, super::wire::sha256(&super::wire::encode(&rows)?));
        }
    }
    let d = &*d;
    let empty_inventory = &empty_inventory_slots(c, d, s, first..stop, end).await;
    let empty = super::wire::sha256(&super::wire::encode(&Parts::new())?);
    let results = join_all((0..jobs).map(|index| async move {
        let mut r = Repair {
            c,
            end,
            rate: (rate << 20) / jobs as u64,
            next: Instant::now(),
            report: Report::default(),
            tenant: s.tenant,
            promote: s.promote,
            cleanup: !s.verify_only && !s.promote,
            isolated: &s.isolated,
        };
        let mut digests = BTreeMap::new();
        for slot in (first + index..stop).step_by(jobs as usize) {
            ensure!(
                Instant::now() < end && c.cfg().current(),
                "repair deadline or configuration lease expired"
            );
            r.report.checked += 1;
            // Reopen a fresh cut after publication. A successful transfer
            // alone is never a retention watermark or cutover proof.
            let hash = if empty_inventory.contains(&slot) {
                r.report.empty_inventory += 1;
                empty
            } else {
                match r.cut(d, slot, s.verify_only).await? {
                    Some(hash) => hash,
                    None => r
                        .cut(d, slot, true)
                        .await?
                        .context("repair recheck failed")?,
                }
            };
            digests.insert(slot, hash);
            r.report.verified += 1;
            progress.lock().complete(slot)?;
        }
        Ok::<_, anyhow::Error>((r.report, digests))
    }))
    .await;
    let mut totals = Report::default();
    let mut slots = BTreeMap::new();
    for result in results {
        let (report, digests) = result?;
        totals.add(report);
        slots.extend(digests);
    }
    let bytes = super::wire::encode(&(c.cfg().digest, &d.volumes, descriptions, slots))?;
    Ok((totals, snapshot::name(&super::wire::sha256(&bytes))))
}

pub(super) async fn run(net: Arc<Network>, single: bool, s: &Scope) -> Result<()> {
    let c = Client::new(net);
    loop {
        let result = once(&c, s, Instant::now() + Duration::from_secs(86400)).await;
        if single {
            let (report, proof) = result?;
            let mut json = serde_json::to_value(report)?;
            json["inventory_digest"] = proof.into();
            println!("{json}");
            return Ok(());
        }
        match result {
            Ok((report, _)) => tracing::info!(?report, "anti-entropy pass completed"),
            Err(e) => tracing::warn!(error=%e,"repair deferred"),
        }
        sleep(Duration::from_secs(c.cfg().resources.repair_interval_secs)).await;
        ensure!(
            c.cfg().current(),
            "reload the repair tool with a current deployment"
        );
    }
}

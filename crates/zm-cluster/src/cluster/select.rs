//! Lazy snapshot acquisition with compact `OpenVector`/`ScanVector`/`CloseVector` (Cliff #1),
//! coverage trimming, and window pushdown evaluator/voter splitting.
use super::config::{Deployment, NodeId, Shard};
use super::wire::{self, Call, Id, Open, Reply, Scan, ScanResult, Ticket, WINDOW_VERSION};
use super::{Client, Gateway, manifest::Catalog};
use crate::storage::{SelectionLimit, object::ColdFailure};
use crate::tenant::auth::{Action, Grant};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{Stream, StreamExt, future::join_all, stream::FuturesUnordered};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::{Instant, timeout_at};

struct Coverage {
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
    fn new(r: &Reader, first: bool) -> Self {
        let (cfg, act, ring) = (r.cfg(), r.grant().action, &r.cl().net.catalog.route.ring);
        let n = cfg.shard_count as usize;
        let required = (0..cfg.shard_count)
            .map(|s| {
                if act == Action::Export {
                    3
                } else {
                    ring.range(s).reads(cfg.write_mode)
                }
            })
            .collect();
        let observed = r.state.credit_progress.load(Relaxed);
        Self {
            counts: vec![0; n],
            required,
            missing: n,
            started: Instant::now(),
            until: r.until,
            can_trim: first && act == Action::Read,
            trim_at: None,
            trim_limit: r.until,
            progress: r.state.credit_progress.clone(),
            observed,
        }
    }
    fn seed(&mut self, empty: &[u8]) {
        for (slot, &copies) in empty.iter().enumerate() {
            (0..copies).for_each(|_| self.add(slot as u32));
        }
    }
    fn add(&mut self, slot: u32) {
        let c = &mut self.counts[slot as usize];
        *c += 1;
        if *c != self.required[slot as usize] {
            return;
        }
        self.missing -= 1;
        if self.can_trim && self.missing == 0 {
            let now = Instant::now();
            let half = self.until.saturating_duration_since(now) / 2;
            let wait = now
                .duration_since(self.started)
                .clamp(Duration::from_millis(100), Duration::from_millis(1500))
                .min(half);
            self.trim_at = Some(now + wait);
            self.trim_limit = now + Duration::from_millis(1500).min(half);
        }
    }
    async fn next<S: Stream + Unpin>(&mut self, pending: &mut S, eval: bool) -> Option<S::Item> {
        let Some(mut dl) = self.trim_at else {
            return pending.next().await;
        };
        if eval {
            dl = self.trim_limit.min(dl + Duration::from_millis(250));
        }
        loop {
            if let Ok(item) = timeout_at(dl, pending.next()).await {
                return item;
            }
            let (p, now) = (self.progress.load(Relaxed), Instant::now());
            if p == self.observed || now >= self.trim_limit {
                return None;
            }
            (self.observed, dl) = (p, self.trim_limit.min(now + Duration::from_millis(150)));
            self.trim_at = Some(dl);
        }
    }
    fn check(&self) -> Result<()> {
        if self.missing == 0 {
            return Ok(());
        }
        if let Some((s, got)) = self
            .counts
            .iter()
            .enumerate()
            .find(|(s, k)| **k < self.required[*s])
        {
            bail!(
                "incomplete read coverage for slot {s}, got {got} of {}",
                self.required[s]
            );
        }
        bail!("incomplete read coverage")
    }
    fn total(&self) -> usize {
        self.counts.iter().sum()
    }
    fn degraded(&self) -> bool {
        !crate::kernel::distributed::covered(&self.counts, 3)
    }
}

fn pack_bits(shards: Shard, slots: &[Shard]) -> Vec<u8> {
    let mut bits = vec![0u8; wire::slot_bitset_len(shards)];
    for &s in slots {
        wire::bitset_set(&mut bits, s);
    }
    bits
}

#[derive(Clone)]
enum NodeHold {
    Vector(Id, Vec<Shard>),
    Tickets(Vec<Ticket>),
}
impl NodeHold {
    fn len(&self) -> usize {
        match self {
            Self::Vector(_, s) => s.len(),
            Self::Tickets(t) => t.len(),
        }
    }
    fn shards(&self) -> Vec<Shard> {
        match self {
            Self::Vector(_, s) => s.clone(),
            Self::Tickets(t) => t.iter().map(|v| v.shard).collect(),
        }
    }
    fn filter(&self, p: impl Fn(Shard) -> bool) -> Self {
        match self {
            Self::Vector(id, s) => Self::Vector(*id, s.iter().copied().filter(|&x| p(x)).collect()),
            Self::Tickets(t) => Self::Tickets(t.iter().filter(|v| p(v.shard)).cloned().collect()),
        }
    }
    fn chunks(&self, n: usize) -> Vec<Self> {
        match self {
            Self::Vector(id, s) => s.chunks(n).map(|c| Self::Vector(*id, c.to_vec())).collect(),
            Self::Tickets(t) => t.chunks(n).map(|c| Self::Tickets(c.to_vec())).collect(),
        }
    }
    fn extend(&mut self, other: Self) {
        match (self, other) {
            (Self::Vector(_, s), Self::Vector(_, m)) => s.extend(m),
            (Self::Tickets(t), Self::Tickets(m)) => t.extend(m),
            _ => {}
        }
    }
}
type Owners = BTreeMap<NodeId, NodeHold>;

struct Split(
    BTreeSet<NodeId>,
    Option<BTreeMap<NodeId, BTreeSet<Shard>>>,
    Scan,
    Scan,
);
impl Split {
    fn batches<'a>(&'a self, node: &NodeId, held: &NodeHold) -> Vec<(bool, &'a Scan, NodeHold)> {
        if let Some(map) = &self.1 {
            let has = |s| map.get(node).is_some_and(|m| m.contains(&s));
            return [
                (true, &self.3, held.filter(has)),
                (false, &self.2, held.filter(|s| !has(s))),
            ]
            .into_iter()
            .filter(|(_, _, h)| h.len() > 0)
            .collect();
        }
        let eval = !self.0.contains(node);
        vec![(eval, if eval { &self.3 } else { &self.2 }, held.clone())]
    }
}

struct Vector {
    gateway: Arc<Gateway>,
    epoch: u64,
    policy: u64,
    held: Owners,
    empty: Vec<u8>,
    serving: OnceCell<Option<Owners>>,
    meters: Vec<super::rpc::Meter>,
    reservations: BTreeMap<NodeId, Call>,
}
impl Drop for Vector {
    fn drop(&mut self) {
        let closes = std::mem::take(&mut self.reservations);
        if closes.is_empty() {
            return;
        }
        let net = self.gateway.client.net.clone();
        self.gateway.runtime.spawn(async move {
            let dl = Instant::now() + Duration::from_secs(2);
            let futs = closes.into_iter().map(|(n, c)| {
                let net = &net;
                async move {
                    let _ = net.call(n, &c, dl).await;
                }
            });
            join_all(futs).await;
        });
    }
}

#[derive(Default)]
struct State {
    error: parking_lot::Mutex<Option<String>>,
    quota: AtomicBool,
    samples: tokio::sync::Mutex<u64>,
    credit_progress: Arc<AtomicU64>,
    limit: parking_lot::Mutex<Option<SelectionLimit>>,
}

pub struct Reader {
    pub gateway: Arc<Gateway>,
    vector: OnceCell<Vector>,
    until: Instant,
    now: i64,
    can_restart: bool,
    cancelled: Arc<AtomicBool>,
    state: State,
}

impl Reader {
    pub fn new(
        gateway: Arc<Gateway>,
        until: Instant,
        now: i64,
        can_restart: bool,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            gateway,
            vector: OnceCell::new(),
            until,
            now,
            can_restart,
            cancelled,
            state: State::default(),
        }
    }
    fn cl(&self) -> &Arc<Client> {
        &self.gateway.client
    }
    fn cfg(&self) -> &Deployment {
        self.cl().cfg()
    }
    fn grant(&self) -> Grant {
        self.gateway.context.grant
    }
    fn quota_err(&self) -> anyhow::Error {
        self.state.quota.store(true, Relaxed);
        ColdFailure::Quota.into()
    }
    fn check_cancelled(&self) -> Result<()> {
        let ok = !self.cancelled.load(Relaxed)
            && Instant::now() < self.until
            && self.grant().fresh(super::wall_ms());
        ensure!(ok, "query cancelled or expired");
        Ok(())
    }
    async fn acquire(&self) -> Result<Vector> {
        let (cl, d) = (self.cl(), self.cl().current()?);
        let (dl, mut delay, mut reconnect) = (self.until.min(cl.deadline()), 2u64, None);
        loop {
            self.check_cancelled()?;
            let res = self.open(d.clone()).await;
            if res.is_ok() || Instant::now() >= dl {
                return res;
            }
            cl.current()?;
            let through =
                reconnect.get_or_insert_with(|| Instant::now() + Duration::from_millis(150));
            if Instant::now() >= *through || self.state.quota.load(Relaxed) {
                return res;
            }
            cl.net.metrics.open_retries.fetch_add(1, Relaxed);
            tokio::time::sleep(Duration::from_millis(delay)).await;
            delay = (delay * 2).min(50);
        }
    }
    async fn open(&self, d: Arc<Catalog>) -> Result<Vector> {
        let g = self.grant();
        ensure!(
            d.available(g.tenant)
                .is_some_and(|r| g.permits(r, g.action)),
            "read auth changed"
        );
        let metered = g.action == Action::Read && self.gateway.config.quotas.meter_io();
        let v = if metered {
            self.open_round(&d, false, true).await?
        } else {
            match self.open_round(&d, true, false).await {
                Ok(v) => v,
                Err(e) => {
                    let m = e.to_string();
                    let fb = ["operation not allowed", "unknown variant", "variant index"]
                        .iter()
                        .any(|s| m.contains(s));
                    if fb {
                        self.open_round(&d, false, false).await?
                    } else {
                        return Err(e);
                    }
                }
            }
        };
        #[cfg(feature = "fault-injection")]
        if let Some(root) = std::env::var_os("ZM_TEST_LINKS") {
            let (path, ver) = (
                std::path::PathBuf::from(root).join(&self.cl().net.id),
                d.version,
            );
            if path.is_dir() {
                tokio::task::spawn_blocking(move || super::pause_before(&path, "PINNED", ver))
                    .await??;
            }
        }
        Ok(v)
    }

    async fn open_round(&self, d: &Catalog, compact: bool, metered: bool) -> Result<Vector> {
        let (cl, grant) = (self.cl(), self.grant());
        let (shards, epoch, policy) = (
            self.cfg().shard_count,
            d.route.revision(),
            d.epoch(grant.tenant),
        );
        let blen = wire::slot_bitset_len(shards);
        let mut by_node = BTreeMap::<NodeId, Vec<Shard>>::new();
        for s in 0..shards {
            for &n in d.route.ring.owners(s) {
                by_node.entry(n).or_default().push(s);
            }
        }
        let ms = if self.can_restart { 1500 } else { 4000 };
        let until = self.until.min(Instant::now() + Duration::from_millis(ms));
        let (mut reservations, mut opened) = (BTreeMap::new(), FuturesUnordered::new());
        for (node, slots) in by_node {
            let call = if compact {
                let (id, bits) = (Id::new(), pack_bits(shards, &slots));
                reservations.insert(node, Call::CloseVector { grant, id });
                Call::OpenVector {
                    grant,
                    id,
                    epoch,
                    policy,
                    now: self.now,
                    slots: bits,
                }
            } else {
                let mut ids = Vec::with_capacity(slots.len());
                let parts = slots
                    .into_iter()
                    .map(|shard| {
                        let id = Id::new();
                        ids.push(id);
                        Open {
                            id,
                            grant,
                            shard,
                            epoch,
                            policy,
                        }
                    })
                    .collect();
                reservations.insert(
                    node,
                    Call::CloseRead {
                        grant,
                        tickets: ids,
                    },
                );
                Call::OpenRead {
                    parts,
                    now: self.now,
                }
            };
            opened.push(async move {
                let res = cl.net.call(node, &call, until).await;
                (node, call, res)
            });
        }
        let mut vec = Vector {
            gateway: self.gateway.clone(),
            epoch,
            policy,
            held: BTreeMap::new(),
            empty: vec![0; shards as usize],
            serving: OnceCell::new(),
            meters: vec![],
            reservations,
        };
        let (mut cov, mut fails) = (Coverage::new(self, true), vec![]);
        while let Some((node, call, reply)) = cov.next(&mut opened, false).await {
            self.check_cancelled()?;
            let name = || {
                self.cfg()
                    .node(node)
                    .map(|n| n.id.as_str())
                    .unwrap_or("unknown")
            };
            match (call, reply) {
                (_, Ok(Reply::Quota)) => return Err(self.quota_err()),
                (_, Err(e)) => fails.push(format!("{}: {e}", name())),
                (
                    Call::OpenVector {
                        id,
                        slots: req_bits,
                        ..
                    },
                    Ok(Reply::VectorOpen {
                        id: rid,
                        live,
                        empty,
                        error,
                    }),
                ) => {
                    ensure!(
                        rid == id && live.len() == blen && empty.len() == blen,
                        "unbound vector open"
                    );
                    let mut live_slots = vec![];
                    for s in wire::bitset_iter(&req_bits, shards) {
                        let (l, e) = (wire::bitset_has(&live, s), wire::bitset_has(&empty, s));
                        ensure!(!(l && e), "overlapping slot state");
                        if l {
                            cov.add(s);
                            live_slots.push(s);
                        } else if e {
                            ensure!(grant.action == Action::Read, "unbound empty");
                            cov.add(s);
                            vec.empty[s as usize] += 1;
                        }
                    }
                    if let Some(m) = error {
                        fails.push(format!("{}: {m}", name()));
                    }
                    if live_slots.is_empty() {
                        vec.reservations.remove(&node);
                    } else {
                        vec.held.insert(node, NodeHold::Vector(id, live_slots));
                    }
                }
                (Call::OpenRead { parts, .. }, Ok(Reply::Batch(replies))) => {
                    ensure!(replies.len() == parts.len(), "incomplete snapshot response");
                    let (mut reported, mut resv, mut tkts) = (false, vec![], vec![]);
                    for (item, p) in replies.into_iter().zip(parts) {
                        match item {
                            Reply::Ticket(t) => {
                                let ok = t.grant == p.grant
                                    && t.shard == p.shard
                                    && t.id == p.id
                                    && t.epoch == p.epoch
                                    && t.policy == p.policy;
                                ensure!(ok, "unbound ticket");
                                cov.add(t.shard);
                                resv.push(t.id);
                                tkts.push(t);
                            }
                            Reply::Empty { id, shard } => {
                                ensure!(
                                    grant.action == Action::Read && p.shard == shard && p.id == id,
                                    "unbound empty"
                                );
                                cov.add(shard);
                                vec.empty[shard as usize] += 1;
                            }
                            Reply::Quota => return Err(self.quota_err()),
                            other if !reported => {
                                let m = match other {
                                    Reply::Error(m) => m,
                                    _ => "unexpected reply".into(),
                                };
                                fails.push(format!("{} slot {}: {m}", name(), p.shard));
                                reported = true;
                            }
                            _ => {}
                        }
                    }
                    if !tkts.is_empty() {
                        vec.held.insert(node, NodeHold::Tickets(tkts));
                    }
                    if resv.is_empty() {
                        vec.reservations.remove(&node);
                    } else {
                        vec.reservations.insert(
                            node,
                            Call::CloseRead {
                                grant,
                                tickets: resv,
                            },
                        );
                    }
                }
                _ => fails.push(format!("{}: unexpected open reply", name())),
            }
        }
        drop(opened);
        if let Err(e) = cov.check() {
            bail!("{e} ({})", fails.join(", "));
        }
        if metered {
            cov = Coverage::new(self, true);
            cov.seed(&vec.empty);
            let mut pending = FuturesUnordered::new();
            for (&n, h) in &vec.held {
                let NodeHold::Tickets(t) = h else {
                    unreachable!()
                };
                let p = self.state.credit_progress.clone();
                pending.push(async move { (n, cl.meter(n, t, self.until, p).await) });
            }
            let mut attached = BTreeSet::new();
            while let Some((n, stream)) = cov.next(&mut pending, false).await {
                match stream {
                    Ok(m) => {
                        attached.insert(n);
                        vec.held[&n].shards().into_iter().for_each(|s| cov.add(s));
                        vec.meters.push(m);
                    }
                    Err(e) => tracing::warn!(node = n, error = %e, "credit stream failed"),
                }
            }
            drop(pending);
            cov.check()?;
            vec.held.retain(|n, _| attached.contains(n));
        }
        self.check_cancelled()?;
        cl.net.metrics.fanout.fetch_add(cov.total() as u64, Relaxed);
        Ok(vec)
    }

    fn window_inputs(&self, owners: &Owners, spec: &Scan) -> Option<Split> {
        let Scan::Window {
            version: WINDOW_VERSION,
            plan,
        } = spec
        else {
            return None;
        };
        let rs = &self.gateway.config.raw_storage;
        let cold = rs.remote()
            && crate::query::window_bounds(plan)?.0
                <= self.now.saturating_sub(rs.evict_after.as_millis() as i64);
        if owners.len() < 2 || cold {
            return None;
        }
        let w = |version| Scan::Window {
            version,
            plan: plan.clone(),
        };
        let off = xxhash_rust::xxh3::xxh3_64_with_seed(plan, self.grant().tenant.get()) as usize
            % owners.len();
        let shards = self.cfg().shard_count as usize;
        let full = owners.values().all(|h| h.len() == shards);
        let ordered = || owners.iter().skip(off).chain(owners.iter().take(off));
        if !full && crate::query::plan_partial_fold_eligible(plan) {
            let (mut used, mut map) = (
                vec![false; shards],
                BTreeMap::<NodeId, BTreeSet<Shard>>::new(),
            );
            let (mut any_e, mut any_v) = (false, false);
            for (&id, held) in ordered() {
                for s in held.shards() {
                    if !used[s as usize] {
                        used[s as usize] = true;
                        map.entry(id).or_default().insert(s);
                        any_e = true;
                    } else {
                        any_v = true;
                    }
                }
            }
            if any_e && any_v {
                let (vv, cv) = (
                    wire::WINDOW_PARTIAL_FOLD_INPUTS_VERSION,
                    wire::WINDOW_PARTIAL_FOLD_VERSION,
                );
                return Some(Split(BTreeSet::new(), Some(map), w(vv), w(cv)));
            }
        }
        let (mut cov, mut inputs) = (vec![false; shards], BTreeSet::new());
        for (&id, held) in ordered() {
            let list = held.shards();
            if list.iter().all(|&s| cov[s as usize]) {
                inputs.insert(id);
            } else {
                list.into_iter().for_each(|s| cov[s as usize] = true);
            }
        }
        let (vv, cv) = if full {
            (wire::WINDOW_FOLD_INPUTS_VERSION, wire::WINDOW_FOLD_VERSION)
        } else {
            (wire::WINDOW_INPUTS_VERSION, WINDOW_VERSION)
        };
        (!inputs.is_empty()).then(|| Split(inputs, None, w(vv), w(cv)))
    }

    async fn part(
        &self,
        node: NodeId,
        hold: &NodeHold,
        (epoch, policy): (u64, u64),
        spec: &Scan,
        (bytes, series): (usize, usize),
    ) -> Result<(ScanResult, NodeHold)> {
        let (cl, grant, shards) = (self.cl(), self.grant(), self.cfg().shard_count);
        let (b64, s64, sp) = (bytes as u64, series as u64, spec.clone());
        let (call, exp_bits) = match hold {
            NodeHold::Vector(id, slots) => {
                let bits = pack_bits(shards, slots);
                let c = Call::ScanVector {
                    grant,
                    id: *id,
                    epoch,
                    policy,
                    slots: bits.clone(),
                    spec: sp,
                    bytes: b64,
                    series: s64,
                };
                (c, Some(bits))
            }
            NodeHold::Tickets(t) => (
                Call::Scan {
                    tickets: t.clone(),
                    spec: sp,
                    bytes: b64,
                    series: s64,
                },
                None,
            ),
        };
        let (mut v, fold) = match cl.net.call(node, &call, self.until).await? {
            Reply::VectorRows {
                result,
                fold,
                covered,
            } => {
                ensure!(Some(covered) == exp_bits, "invalid vector scan coverage");
                let mut r = *result;
                if matches!(spec, Scan::Window { .. } | Scan::Archive | Scan::Usage)
                    && let NodeHold::Vector(id, slots) = hold
                {
                    let mk = |&shard| Ticket {
                        grant,
                        shard,
                        epoch,
                        policy,
                        applied: 0,
                        id: wire::vector_ticket_id(*id, shard),
                    };
                    r.coverage = slots.iter().map(mk).collect();
                }
                (r, fold)
            }
            Reply::Rows(r) if matches!(hold, NodeHold::Tickets(t) if r.coverage == *t) => {
                (*r, None)
            }
            Reply::Folded(r, f) if matches!(hold, NodeHold::Tickets(t) if r.coverage == *t) => {
                (*r, Some(f))
            }
            Reply::Quota => return Err(self.quota_err()),
            Reply::Rebudget(kind) => return Err(kind.into()),
            _ => bail!("unexpected scan reply"),
        };
        ensure!(v.charge <= b64 && v.matched <= s64, "invalid scan charge");
        if let Some(vote) = fold {
            let Scan::Window { version: ver, .. } = *spec else {
                bail!("unexpected whole-window vote")
            };
            let ok = ((wire::window_folded(ver) && hold.len() == shards as usize)
                || wire::window_partial_folded(ver))
                && vote.data.is_empty() == wire::window_inputs_only(ver)
                && (vote.data.is_empty() || (4..=bytes).contains(&vote.data.len()));
            ensure!(ok, "invalid folded window response");
            v.fold = Some(vote);
        } else if let Scan::Window { version: ver, .. } = *spec {
            let inp = wire::window_inputs_only(ver);
            let ok = (v.fallback
                || (!wire::window_folded(ver) && !wire::window_partial_folded(ver)))
                && v.rows.iter().all(|r| r.body.is_empty() == inp);
            ensure!(ok, "unexpected window response");
        }
        if matches!(spec, Scan::Archive | Scan::Usage) {
            v.storage = self.cfg().node(node)?.id.clone();
        }
        Ok((v, hold.clone()))
    }

    fn parallel_archive(&self, spec: &Scan) -> bool {
        let cfg = &self.gateway.config;
        if cfg.quotas.query_max_samples.is_some() || cfg.quotas.query_memory_mib.is_some() {
            return false;
        }
        let old = |on: bool, ev: Duration, lo: i64| {
            on && lo <= self.now.saturating_sub(ev.as_millis() as i64)
        };
        match spec {
            Scan::Window {
                version: WINDOW_VERSION,
                plan,
            } => crate::query::window_bounds(plan).is_some_and(|(lo, _)| {
                old(cfg.raw_storage.remote(), cfg.raw_storage.evict_after, lo)
            }),
            Scan::Raw { matchers, lo, .. } => {
                if old(cfg.raw_storage.remote(), cfg.raw_storage.evict_after, *lo) {
                    return true;
                }
                if !cfg
                    .tiers
                    .iter()
                    .any(|t| old(t.storage.remote(), t.storage.evict_after, *lo))
                {
                    return false;
                }
                let Ok(fs) = serde_json::from_slice::<Vec<crate::catalog::Matcher>>(matchers)
                else {
                    return false;
                };
                fs.iter().any(|m| {
                    let tier = m
                        .value
                        .rsplit_once(":zm:")
                        .and_then(|(_, s)| s.split_once(':'))
                        .map(|x| x.0);
                    m.name == crate::model::NAME
                        && m.op == 0
                        && tier.is_some_and(|n| {
                            cfg.tiers.iter().any(|t| t.name == n && t.storage.remote())
                        })
                })
            }
            _ => false,
        }
    }

    async fn parts(
        &self,
        owners: &Owners,
        vec: &Vector,
        spec: &Scan,
        lims: (usize, usize),
        first: bool,
    ) -> Result<(Vec<ScanResult>, Option<Owners>)> {
        let fanout = if self.parallel_archive(spec) {
            let cfg = self.cfg();
            let cold = self
                .gateway
                .config
                .quotas
                .cold_parallelism(&cfg.platform.node_resources);
            (12 / owners.len().max(1))
                .clamp(1, 4)
                .min(cold.max(1))
                .min(cfg.resources.query_concurrency)
        } else {
            1
        };
        let (mut cov, inputs) = (Coverage::new(self, first), self.window_inputs(owners, spec));
        let (mut calls, mut evals, meta) =
            (FuturesUnordered::new(), 0usize, (vec.epoch, vec.policy));
        cov.seed(&vec.empty);
        for (&node, held) in owners {
            let batches = match &inputs {
                Some(s) => s.batches(&node, held),
                None => vec![(false, spec, held.clone())],
            };
            for (comp, bspec, bhold) in batches {
                for sub in bhold.chunks(bhold.len().div_ceil(fanout).max(1)) {
                    evals += usize::from(comp);
                    let idx = calls.len();
                    calls.push(async move {
                        (
                            idx,
                            node,
                            comp,
                            self.part(node, &sub, meta, bspec, lims).await,
                        )
                    });
                }
            }
        }
        let (total, mut ok, mut last) = (calls.len(), Vec::with_capacity(calls.len()), None);
        while let Some((idx, node, comp, reply)) = cov.next(&mut calls, evals > 0).await {
            evals -= usize::from(comp);
            self.check_cancelled()?;
            match reply {
                Ok((mut part, hold)) => {
                    let has_empty = part
                        .proofs
                        .iter()
                        .any(|(s, _)| vec.empty.get(*s as usize).is_none_or(|&n| n != 0));
                    part.fallback |= matches!(spec, Scan::Window { .. }) && has_empty;
                    hold.shards().into_iter().for_each(|s| cov.add(s));
                    ok.push((idx, node, part, hold));
                }
                Err(e) if !first || e.is::<SelectionLimit>() || e.is::<ColdFailure>() => {
                    return Err(e);
                }
                Err(e) => last = Some(e),
            }
        }
        drop(calls);
        if let Err(e) = cov.check() {
            return Err(last.unwrap_or(e));
        }
        ok.sort_unstable_by_key(|v| v.0);
        let mut reduced = (ok.len() < total).then(Owners::new);
        if let Some(ref mut sub) = reduced {
            for (_, node, _, hold) in &ok {
                sub.entry(*node)
                    .and_modify(|e| e.extend(hold.clone()))
                    .or_insert_with(|| hold.clone());
            }
        }
        if first && cov.degraded() {
            self.cl().net.metrics.degraded_reads.fetch_add(1, Relaxed);
        }
        Ok((ok.into_iter().map(|(_, _, p, _)| p).collect(), reduced))
    }

    async fn read(&self, spec: Scan, bytes: usize, series: usize) -> Result<ScanResult> {
        if matches!(spec, Scan::Metadata) {
            let metadata = self.cl().read_metadata(self.grant(), self.until).await?;
            let charge = wire::encode(&metadata)?.len() as u64;
            ensure!(charge <= bytes as u64, SelectionLimit::Memory);
            return Ok(ScanResult {
                charge,
                metadata,
                ..Default::default()
            });
        }
        let v = self.vector.get_or_try_init(|| self.acquire()).await?;
        let mut first = None;
        let serving = v
            .serving
            .get_or_try_init(|| async {
                let (parts, reduced) = self.parts(&v.held, v, &spec, (bytes, series), true).await?;
                first = Some(parts);
                Ok::<_, anyhow::Error>(reduced)
            })
            .await?;
        let ok = match first {
            Some(parts) => parts,
            None => {
                let o = serving.as_ref().unwrap_or(&v.held);
                self.parts(o, v, &spec, (bytes, series), false).await?.0
            }
        };
        self.cl().current()?;
        self.check_cancelled()?;
        let ha = self.gateway.config.cluster_ha.as_ref();
        let merged =
            super::merge::combine(ok, &spec, bytes, series, ha, || self.check_cancelled())?;
        if matches!(spec, Scan::Raw { .. })
            && self.gateway.config.quotas.query_max_samples.is_some()
        {
            let row_pts = |r: &wire::Row| match r.column_points {
                0 => r
                    .body
                    .first_chunk::<4>()
                    .map_or(0, |&v| u32::from_le_bytes(v) as u64),
                n => n as u64,
            };
            let count: u64 = merged.rows.iter().map(row_pts).sum();
            if count > 0 {
                let mut total = self.state.samples.lock().await;
                *total = total.saturating_add(count);
                let g = self.grant();
                let used = crate::tenant::quota::Usage {
                    samples: *total,
                    ..Default::default()
                };
                let op = crate::tenant::quota::Charge::Read {
                    id: g.request,
                    lease: g.request,
                    used,
                };
                if !self.cl().charge(g, op)? {
                    return Err(self.quota_err());
                }
            }
        }
        Ok(merged)
    }

    pub async fn scan(&self, spec: Scan, bytes: usize, series: usize) -> Result<ScanResult> {
        ensure!(!self.cancelled.load(Relaxed), "distributed query cancelled");
        let work = timeout_at(self.until, self.read(spec, bytes, series));
        tokio::pin!(work);
        let res = tokio::select! {
            biased;
            r = &mut work => r.context("query deadline")?,
            _ = async {
                let mut wait = Duration::from_millis(50);
                while !self.cancelled.load(Relaxed) {
                    tokio::time::sleep(wait).await;
                    wait = Duration::from_millis(25);
                }
            } => bail!("distributed query cancelled"),
        };
        match res {
            Err(e)
                if matches!(
                    e.downcast_ref::<SelectionLimit>(),
                    Some(SelectionLimit::Series(_))
                ) =>
            {
                Err(SelectionLimit::Series(series).into())
            }
            r => r,
        }
    }
    pub fn blocking_scan(&self, spec: Scan, bytes: usize) -> Result<ScanResult> {
        if let Some(lim) = *self.state.limit.lock() {
            return Err(lim.into());
        }
        if let Some(err) = self.state.error.lock().as_ref() {
            bail!("{err}")
        }
        let max_s = self.gateway.config.query_max_series;
        let res = self.gateway.runtime.block_on(self.scan(spec, bytes, max_s));
        if let Err(e) = &res {
            if let Some(lim) = e.downcast_ref::<SelectionLimit>() {
                *self.state.limit.lock() = Some(*lim);
            } else {
                self.fail(e.to_string());
            }
        }
        res
    }
    pub fn fail(&self, msg: String) {
        self.state.error.lock().get_or_insert(msg);
    }
    pub fn check(&self) -> Result<()> {
        ensure!(!self.state.quota.load(Relaxed), ColdFailure::Quota);
        if let Some(e) = self.state.error.lock().as_ref() {
            bail!("{e}")
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_coverage(required: Vec<usize>, can_trim: bool) -> Coverage {
        let (slots, now) = (required.len(), Instant::now());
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
        assert!(cov.degraded());
        cov.add(0);
        cov.add(1);
        assert!(!cov.degraded());
        assert_eq!(cov.total(), 9);
    }
}

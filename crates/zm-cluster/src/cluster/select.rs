//! Lazy acquisition keeps pure scalars independent of storage. A query owns
//! exactly one complete vector. It never patches a failed read with a newer
//! slice or reuses a previous request's result.
mod coverage;
mod windows;
use super::{
    Gateway,
    config::NodeId,
    wire::{Call, Id, Open, Reply, Scan, ScanResult, Ticket},
};
use crate::storage::SelectionLimit;
use anyhow::{Context, Result, bail, ensure};
use coverage::Coverage;
use futures_util::{future::join_all, stream::FuturesUnordered};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout_at},
};

pub struct Reader {
    pub gateway: Arc<Gateway>,
    vector: OnceCell<Vector>,
    until: Instant,
    now: i64,
    can_restart: bool,
    cancelled: Arc<AtomicBool>,
    error: parking_lot::Mutex<Option<String>>,
    quota: AtomicBool,
    samples: tokio::sync::Mutex<u64>,
    credit_progress: Arc<AtomicU64>,
    limit: parking_lot::Mutex<Option<SelectionLimit>>,
}

type Owners = BTreeMap<NodeId, Vec<Ticket>>;

struct Vector {
    gateway: Arc<Gateway>,
    held: Owners,
    empty: Vec<u8>,
    serving: OnceCell<Option<Owners>>,
    meters: Vec<super::rpc::meter::Meter>,
    reservations: BTreeMap<NodeId, Vec<Id>>,
}
impl Drop for Vector {
    fn drop(&mut self) {
        let hold = std::mem::take(&mut self.reservations);
        if hold.is_empty() {
            return;
        }
        let net = self.gateway.client.net.clone();
        let grant = self.gateway.context.grant;
        self.gateway.runtime.spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(2);
            join_all(hold.into_iter().map(|(id, tickets)| {
                let net = &net;
                async move {
                    let _ = net
                        .call(id, &Call::CloseRead { grant, tickets }, deadline)
                        .await;
                }
            }))
            .await;
        });
    }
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
            limit: Default::default(),
            error: Default::default(),
            quota: Default::default(),
            samples: Default::default(),
            credit_progress: Default::default(),
        }
    }
    fn check_cancelled(&self) -> Result<()> {
        ensure!(
            !self.cancelled.load(Relaxed)
                && Instant::now() < self.until
                && self.gateway.context.grant.fresh(super::wall_ms()),
            "query cancelled or expired"
        );
        Ok(())
    }
    async fn acquire(&self) -> Result<Vector> {
        let client = &self.gateway.client;
        let d = client.current()?;
        let deadline = self.until.min(client.deadline());
        let mut delay = 2;
        let mut reconnect = None;
        loop {
            self.check_cancelled()?;
            let result = self.open(d.clone()).await;
            if result.is_ok() || Instant::now() >= deadline {
                return result;
            }
            // Retry the entire unopened vector, never an individual selector.
            client.current()?;
            // A stale channel can take longer to report a disconnect than
            // the reconnect allowance itself. Start it at the first failure.
            let through =
                reconnect.get_or_insert_with(|| Instant::now() + Duration::from_millis(150));
            if Instant::now() >= *through || self.quota.load(Relaxed) {
                return result;
            }
            client.net.metrics.open_retries.fetch_add(1, Relaxed);
            tokio::time::sleep(Duration::from_millis(delay)).await;
            delay = (delay * 2).min(50);
        }
    }
    async fn open(&self, d: Arc<super::manifest::Catalog>) -> Result<Vector> {
        let client = &self.gateway.client;
        let grant = self.gateway.context.grant;
        ensure!(
            d.available(grant.tenant)
                .is_some_and(|r| grant.permits(r, grant.action)),
            "read authorization changed"
        );
        let mut vector = Vector {
            gateway: self.gateway.clone(),
            held: BTreeMap::new(),
            empty: vec![0; client.cfg().shard_count as usize],
            serving: OnceCell::new(),
            meters: vec![],
            reservations: BTreeMap::new(),
        };
        let mut groups = BTreeMap::<NodeId, Vec<Open>>::new();
        let mut coverage = Coverage::new(self, true);
        for slot in 0..client.cfg().shard_count {
            for &node in d.route.ring.owners(slot) {
                let id = Id::new();
                vector.reservations.entry(node).or_default().push(id);
                groups.entry(node).or_default().push(Open {
                    id,
                    grant,
                    shard: slot,
                    epoch: d.route.revision(),
                    policy: d.epoch(grant.tenant),
                });
            }
        }
        let until = self.until.min(
            Instant::now() + Duration::from_millis(if self.can_restart { 1500 } else { 4000 }),
        );
        let mut opened: FuturesUnordered<_> = groups
            .into_iter()
            .map(|(node, parts)| async move {
                let call = Call::OpenRead {
                    parts: parts.clone(),
                    now: self.now,
                };
                (node, parts, client.net.call(node, &call, until).await)
            })
            .collect();
        let mut failures = Vec::new();
        while let Some((node, parts, reply)) = coverage.next(&mut opened).await {
            self.check_cancelled()?;
            let replies = match reply {
                Ok(Reply::Batch(replies)) => replies,
                Ok(Reply::Quota) => {
                    self.quota.store(true, Relaxed);
                    return Err(crate::storage::object::ColdFailure::Quota.into());
                }
                Ok(_) => {
                    failures.push(format!(
                        "{}: unexpected read-open reply",
                        client.cfg().node(node)?.id
                    ));
                    continue;
                }
                Err(e) => {
                    failures.push(format!("{}: {e}", client.cfg().node(node)?.id));
                    continue;
                }
            };
            ensure!(replies.len() == parts.len(), "incomplete snapshot response");
            let mut reported = false;
            let mut reserved = Vec::new();
            for (item, part) in replies.into_iter().zip(parts) {
                if let Reply::Ticket(t) = item {
                    ensure!(
                        t.grant == part.grant
                            && t.shard == part.shard
                            && t.id == part.id
                            && t.epoch == part.epoch
                            && t.policy == part.policy,
                        "unbound snapshot response"
                    );
                    coverage.add(t.shard);
                    reserved.push(t.id);
                    vector.held.entry(node).or_default().push(t);
                } else if let Reply::Empty { id, shard } = item {
                    ensure!(
                        grant.action == crate::tenant::auth::Action::Read
                            && part.shard == shard
                            && part.id == id,
                        "unbound empty snapshot"
                    );
                    coverage.add(shard);
                    vector.empty[shard as usize] += 1;
                } else if matches!(item, Reply::Quota) {
                    self.quota.store(true, Relaxed);
                    return Err(crate::storage::object::ColdFailure::Quota.into());
                } else if !reported {
                    let reason = if let Reply::Error(msg) = item {
                        msg
                    } else {
                        "unexpected reply".into()
                    };
                    failures.push(format!(
                        "{} slot {}: {reason}",
                        client.cfg().node(node)?.id,
                        part.shard
                    ));
                    reported = true;
                }
            }
            if reserved.is_empty() {
                vector.reservations.remove(&node);
            } else {
                vector.reservations.insert(node, reserved);
            }
        }
        drop(opened);
        if let Err(e) = coverage.check() {
            bail!("{e} ({})", failures.join(", "));
        }
        if grant.action == crate::tenant::auth::Action::Read
            && self.gateway.config.quotas.meter_io()
        {
            coverage = Coverage::new(self, true);
            coverage.seed(&vector.empty);
            let mut pending: FuturesUnordered<_> = vector
                .held
                .iter()
                .map(|(&node, tickets)| async move {
                    (
                        node,
                        client
                            .meter(node, tickets, self.until, self.credit_progress.clone())
                            .await,
                    )
                })
                .collect();
            let mut attached = std::collections::BTreeSet::new();
            while let Some((node, stream)) = coverage.next(&mut pending).await {
                match stream {
                    Ok(meter) => {
                        attached.insert(node);
                        for t in &vector.held[&node] {
                            coverage.add(t.shard);
                        }
                        vector.meters.push(meter);
                    }
                    Err(e) => tracing::warn!(node,error=%e,"failed to attach query credit stream"),
                }
            }
            drop(pending);
            coverage.check()?;
            vector.held.retain(|node, _| attached.contains(node));
        }
        self.check_cancelled()?;
        client
            .net
            .metrics
            .fanout
            .fetch_add(coverage.total() as u64, Relaxed);
        #[cfg(feature = "fault-injection")]
        if let Some(root) = std::env::var_os("ZM_TEST_LINKS") {
            let path = std::path::PathBuf::from(root).join(&client.net.id);
            if path.is_dir() {
                tokio::task::spawn_blocking(move || {
                    super::pause_before(&path, "PINNED", d.version)
                })
                .await??;
            }
        }
        Ok(vector)
    }
    async fn part(
        &self,
        id: NodeId,
        tickets: &[Ticket],
        spec: &Scan,
        bytes: usize,
        series: usize,
    ) -> Result<ScanResult> {
        let call = Call::Scan {
            tickets: tickets.to_vec(),
            spec: spec.clone(),
            bytes: bytes as u64,
            series: series as u64,
        };
        let client = &self.gateway.client;
        let response = client.net.call(id, &call, self.until).await?;
        let (response, fold) = match response {
            Reply::Folded(result, vote) => (Reply::Rows(result), Some(vote)),
            other => (other, None),
        };
        match response {
            Reply::Rows(mut v) => {
                ensure!(
                    v.coverage == tickets && v.charge <= bytes as u64 && v.matched <= series as u64,
                    "invalid scan coverage or charge"
                );
                if let Some(vote) = fold {
                    let Scan::Window { version, .. } = spec else {
                        bail!("unexpected whole-window vote")
                    };
                    let full_ok = super::wire::window_folded(*version)
                        && tickets.len() == client.cfg().shard_count as usize;
                    let partial_ok = super::wire::window_partial_folded(*version);
                    ensure!(
                        (full_ok || partial_ok)
                            && vote.data.is_empty() == super::wire::window_inputs_only(*version)
                            && (vote.data.is_empty() || (4..=bytes).contains(&vote.data.len())),
                        "invalid folded window response"
                    );
                    v.fold = Some(vote);
                } else if let Scan::Window { version, .. } = spec {
                    let inputs = super::wire::window_inputs_only(*version);
                    ensure!(
                        (v.fallback
                            || (!super::wire::window_folded(*version)
                                && !super::wire::window_partial_folded(*version)))
                            && v.rows.iter().all(|r| r.body.is_empty() == inputs),
                        "unexpected window response format"
                    );
                }
                if matches!(spec, Scan::Archive | Scan::Usage) {
                    v.storage = client.cfg().node(id)?.id.clone();
                }
                Ok(*v)
            }
            Reply::Quota => {
                self.quota.store(true, Relaxed);
                Err(crate::storage::object::ColdFailure::Quota.into())
            }
            Reply::Rebudget(kind) => Err(kind.into()),
            _ => bail!("unexpected scan reply"),
        }
    }

    fn parallel_archive(&self, spec: &Scan) -> bool {
        let cfg = &self.gateway.config;
        // A skewed sub-scan can borrow unused credit and retry. Keep the
        // original scan granularity for metered sample and decode budgets.
        if cfg.quotas.query_max_samples.is_some() || cfg.quotas.query_memory_mib.is_some() {
            return false;
        }
        let remote = |lo: i64| {
            cfg.raw_storage.remote()
                && lo
                    <= self
                        .now
                        .saturating_sub(cfg.raw_storage.evict_after.as_millis() as i64)
        };
        if let Scan::Window { version, plan } = spec {
            // A pushed window is always evaluated on raw input. Each slot
            // belongs to one call per owner. Merge still checks all proofs,
            // sums the per-slot charges and enforces the full query budget.
            return *version == super::wire::WINDOW_VERSION
                && cfg.raw_storage.remote()
                && crate::query::window_bounds(plan).is_some_and(|(lo, _)| remote(lo));
        }
        let Scan::Raw { matchers, lo, .. } = spec else {
            return false;
        };
        if remote(*lo) {
            return true;
        }
        if !cfg.tiers.iter().any(|t| {
            t.storage.remote()
                && *lo
                    <= self
                        .now
                        .saturating_sub(t.storage.evict_after.as_millis() as i64)
        }) {
            return false;
        }
        serde_json::from_slice::<Vec<crate::catalog::Matcher>>(matchers).is_ok_and(|filters| {
            filters.iter().any(|m| {
                m.name == crate::model::NAME
                    && m.op == 0
                    && m.value
                        .rsplit_once(":zm:")
                        .and_then(|(_, suffix)| suffix.split_once(':'))
                        .is_some_and(|(tier, _)| {
                            cfg.tiers
                                .iter()
                                .any(|t| t.name == tier && t.storage.remote())
                        })
            })
        })
    }

    async fn parts(
        &self,
        owners: &Owners,
        empty: &[u8],
        spec: &Scan,
        bytes: usize,
        series: usize,
        first: bool,
    ) -> Result<(Vec<ScanResult>, Option<Owners>)> {
        let fanout = if self.parallel_archive(spec) {
            // A blocked object request occupies a scan worker. Do not send
            // additional slot batches that cannot get a download permit.
            let cfg = self.gateway.client.cfg();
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
        let mut coverage = Coverage::new(self, first);
        coverage.seed(empty);
        let inputs = self.window_inputs(owners, spec);
        let mut calls = FuturesUnordered::new();
        let mut evaluating = 0usize;
        for (&node, held) in owners {
            let batches = if let Some(split) = &inputs {
                split.batches(&node, held)
            } else {
                vec![(false, spec, held.clone())]
            };
            for (compute, batch_spec, batch_tickets) in batches {
                for tickets in batch_tickets.chunks(batch_tickets.len().div_ceil(fanout).max(1)) {
                    evaluating += usize::from(compute);
                    let index = calls.len();
                    let owned_tickets = tickets.to_vec();
                    calls.push(async move {
                        (
                            index,
                            node,
                            compute,
                            self.part(node, &owned_tickets, batch_spec, bytes, series)
                                .await,
                        )
                    });
                }
            }
        }
        let total = calls.len();
        let mut ok = Vec::with_capacity(total);
        let mut last = None;
        while let Some((index, node, compute, reply)) =
            coverage.next_scan(&mut calls, evaluating > 0).await
        {
            evaluating -= usize::from(compute);
            self.check_cancelled()?;
            match reply {
                Ok(mut part) => {
                    // A replica proved this slot empty while another
                    // evaluated a window row. Preserve the disagreement
                    // and re-evaluate from raw samples on the same cut.
                    if matches!(spec, Scan::Window { .. })
                        && part
                            .proofs
                            .iter()
                            .any(|(slot, _)| empty.get(*slot as usize).is_none_or(|n| *n != 0))
                    {
                        part.fallback = true;
                    }
                    for t in &part.coverage {
                        coverage.add(t.shard);
                    }
                    ok.push((index, node, part));
                }
                Err(e)
                    if !first
                        || e.is::<SelectionLimit>()
                        || e.is::<crate::storage::object::ColdFailure>() =>
                {
                    return Err(e);
                }
                Err(e) => last = Some(e),
            }
        }
        drop(calls);
        if let Err(e) = coverage.check() {
            return Err(last.unwrap_or(e));
        }
        ok.sort_unstable_by_key(|v| v.0);
        let mut reduced = (ok.len() < total).then(Owners::new);
        if let Some(ref mut subset) = reduced {
            for (_, node, part) in &ok {
                subset
                    .entry(*node)
                    .or_default()
                    .extend_from_slice(&part.coverage);
            }
        }
        if first && coverage.degraded() {
            self.gateway
                .client
                .net
                .metrics
                .degraded_reads
                .fetch_add(1, Relaxed);
        }
        Ok((ok.into_iter().map(|(_, _, p)| p).collect(), reduced))
    }

    async fn read(&self, spec: Scan, bytes: usize, series: usize) -> Result<ScanResult> {
        if matches!(spec, Scan::Metadata) {
            let metadata = self
                .gateway
                .client
                .read_metadata(self.gateway.context.grant, self.until)
                .await?;
            let charge = super::wire::encode(&metadata)?.len() as u64;
            ensure!(charge <= bytes as u64, SelectionLimit::Memory);
            return Ok(ScanResult {
                charge,
                metadata,
                ..Default::default()
            });
        }
        let v = self.vector.get_or_try_init(|| self.acquire()).await?;
        // Pin the exact responders before the first selector exposes data.
        // Concurrent selectors wait for that decision. After it, losing any
        // selected ticket fails the expression instead of changing its vote.
        let mut first = None;
        let serving = v
            .serving
            .get_or_try_init(|| async {
                let (parts, reduced) = self
                    .parts(&v.held, &v.empty, &spec, bytes, series, true)
                    .await?;
                first = Some(parts);
                Ok::<_, anyhow::Error>(reduced)
            })
            .await?;
        let ok = match first {
            Some(parts) => parts,
            None => {
                self.parts(
                    serving.as_ref().unwrap_or(&v.held),
                    &v.empty,
                    &spec,
                    bytes,
                    series,
                    false,
                )
                .await?
                .0
            }
        };
        self.gateway.client.current()?;
        self.check_cancelled()?;
        let merged = super::merge::combine(
            ok,
            &spec,
            bytes,
            series,
            self.gateway.config.cluster_ha.as_ref(),
            || self.check_cancelled(),
        )?;
        if matches!(spec, Scan::Raw { .. })
            && self.gateway.config.quotas.query_max_samples.is_some()
        {
            let count = merged
                .rows
                .iter()
                .map(|r| {
                    if r.column_points != 0 {
                        r.column_points as u64
                    } else {
                        r.body
                            .first_chunk::<4>()
                            .map(|&v| u32::from_le_bytes(v) as u64)
                            .unwrap_or(0)
                    }
                })
                .sum::<u64>();
            if count > 0 {
                // A selector may be evaluated concurrently with another. Sequence
                // cumulative updates so an older total cannot overtake a new one.
                let mut total = self.samples.lock().await;
                *total = total.saturating_add(count);
                let grant = self.gateway.context.grant;
                let operation = crate::tenant::quota::Charge::Read {
                    id: grant.request,
                    lease: grant.request,
                    used: crate::tenant::quota::Usage {
                        samples: *total,
                        ..Default::default()
                    },
                };
                if !self.gateway.client.charge(grant, operation)? {
                    self.quota.store(true, Relaxed);
                    return Err(crate::storage::object::ColdFailure::Quota.into());
                }
            }
        }
        Ok(merged)
    }
    pub async fn scan(&self, spec: Scan, bytes: usize, series: usize) -> Result<ScanResult> {
        let probe = async {
            while !self.cancelled.load(Relaxed) {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        };
        let result = tokio::select! {
            r=timeout_at(self.until,self.read(spec,bytes,series))=>r.context("query deadline")?,
            _=probe=>bail!("distributed query cancelled"),
        };
        match result {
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
        if let Some(limit) = *self.limit.lock() {
            return Err(limit.into());
        }
        if let Some(err) = self.error.lock().as_ref() {
            bail!("{err}")
        }
        let result = self.gateway.runtime.block_on(self.scan(
            spec,
            bytes,
            self.gateway.config.query_max_series,
        ));
        if let Err(e) = &result {
            if let Some(limit) = e.downcast_ref::<SelectionLimit>() {
                *self.limit.lock() = Some(*limit);
            } else {
                self.fail(e.to_string());
            }
        }
        result
    }
    pub fn fail(&self, msg: String) {
        self.error.lock().get_or_insert(msg);
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            !self.quota.load(Relaxed),
            crate::storage::object::ColdFailure::Quota
        );
        if let Some(e) = self.error.lock().as_ref() {
            bail!("{e}")
        }
        Ok(())
    }
}

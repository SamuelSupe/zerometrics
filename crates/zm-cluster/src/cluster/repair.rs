//! Anti-entropy runs in a separate client; every read and write is a bounded RPC to one volume.
use super::{
    Client, Network,
    config::{NodeId, Shard},
    manifest::Catalog,
    snapshot::{self, PIECE},
    wire::{Call, Digest, Id, RepairBlock, Reply, sha256},
};
use crate::{
    storage::object::transfer::{self, Piece},
    tenant::TenantId,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep};
use zm_core::io_uring::{
    MultiReadSpan, ReadSpan, read_batch, read_batch_multi, write_all_and_sync,
};

const BATCH_BLOCKS: usize = 4;
type Parts = BTreeMap<TenantId, Piece>;

pub(super) async fn poll_call(
    c: &Client,
    n: NodeId,
    call: &Call,
    end: Instant,
    ms: u64,
) -> Result<Reply> {
    loop {
        ensure!(Instant::now() < end, "rpc deadline on {n}");
        match c.net.call(n, call, c.deadline().min(end)).await? {
            Reply::Pending => sleep(Duration::from_millis(ms)).await,
            reply => return Ok(reply),
        }
    }
}

#[derive(Default)]
struct Reference {
    file: Option<File>,
    length: u64,
    window_offset: u64,
    window_blocks: usize,
    bytes: Vec<u8>,
}
impl Reference {
    fn open(path: Option<&Path>) -> Result<Self> {
        let Some(p) = path else {
            return Ok(Self::default());
        };
        let file = File::open(p)?;
        Ok(Self {
            length: file.metadata()?.len(),
            file: Some(file),
            ..Default::default()
        })
    }
    fn has_block(&self, off: u64, size: usize) -> bool {
        self.file.is_some() && size == PIECE && self.length.saturating_sub(off) >= PIECE as u64
    }
    fn read(&mut self, off: u64, size: usize) -> Result<Option<&[u8]>> {
        if !self.has_block(off, size) {
            return Ok(None);
        }
        let p = PIECE as u64;
        if self.window_blocks > 0
            && let Some(rel) = off.checked_sub(self.window_offset)
            && rel.is_multiple_of(p)
            && (rel / p) < self.window_blocks as u64
        {
            let i = (rel / p) as usize * PIECE;
            return Ok(Some(&self.bytes[i..i + PIECE]));
        }
        let count = (((self.length - off) / p) as usize).min(BATCH_BLOCKS);
        self.window_blocks = 0;
        self.bytes.resize(count * PIECE, 0);
        let file = self.file.as_ref().context("missing ref")?;
        let chunks = self.bytes.as_chunks_mut::<PIECE>().0.iter_mut().enumerate();
        let mut spans: Vec<_> = chunks
            .map(|(i, buf)| ReadSpan {
                offset: off + (i * PIECE) as u64,
                buf,
            })
            .collect();
        read_batch(file, &mut spans)?;
        (self.window_offset, self.window_blocks) = (off, count);
        Ok(Some(&self.bytes[..PIECE]))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PreparedBlock {
    CopyLocal(Digest),
    Data(Vec<u8>),
}

struct UploadReader {
    file: File,
    size: u64,
    reference: Reference,
    queued: VecDeque<(u64, usize, PreparedBlock)>,
}
impl UploadReader {
    fn open(path: &Path, size: u64, prev: Option<&Path>) -> Result<Self> {
        let (file, reference) = (File::open(path)?, Reference::open(prev)?);
        Ok(Self {
            file,
            size,
            reference,
            queued: VecDeque::with_capacity(BATCH_BLOCKS),
        })
    }
    fn next_block(&mut self, off: u64, size: usize) -> Result<PreparedBlock> {
        if size == 0 {
            return Ok(PreparedBlock::Data(Vec::new()));
        }
        if !self
            .queued
            .front()
            .is_some_and(|&(qo, ql, _)| qo == off && ql == size)
        {
            self.fill_batch(off, size)?;
        }
        Ok(self.queued.pop_front().context("missing block")?.2)
    }
    fn fill_batch(&mut self, off: u64, size: usize) -> Result<()> {
        self.queued.clear();
        let (mut blocks, mut offs) = (Vec::with_capacity(BATCH_BLOCKS), Vec::new());
        let (mut mask, mut cur) = (0u8, off);
        while blocks.len() < BATCH_BLOCKS && cur < self.size {
            let blk = if blocks.is_empty() {
                size
            } else {
                (self.size - cur).min(PIECE as u64) as usize
            };
            if blk == 0 {
                break;
            }
            if self.reference.has_block(cur, blk) {
                mask |= 1 << blocks.len();
                offs.push(cur);
            }
            blocks.push((cur, vec![0u8; blk]));
            cur += blk as u64;
        }
        if blocks.is_empty() {
            return Ok(());
        }
        self.reference.bytes.resize(offs.len() * PIECE, 0);
        self.reference.window_blocks = 0;
        {
            let f = &self.file;
            let mut spans: Vec<_> = blocks
                .iter_mut()
                .map(|(o, b)| MultiReadSpan {
                    file: f,
                    offset: *o,
                    buf: b,
                })
                .collect();
            if !offs.is_empty() {
                let rf = self.reference.file.as_ref().context("missing ref")?;
                let chunks = self.reference.bytes.as_chunks_mut::<PIECE>().0.iter_mut();
                let it = offs.iter().zip(chunks);
                spans.extend(it.map(|(&offset, buf)| MultiReadSpan {
                    file: rf,
                    offset,
                    buf,
                }));
            }
            read_batch_multi(&mut spans)?;
        }
        let mut refs = self.reference.bytes.as_chunks::<PIECE>().0.iter();
        for (i, (o, b)) in blocks.into_iter().enumerate() {
            let len = b.len();
            let same = (mask & (1 << i)) != 0
                && crate::kernel::distributed::same_block(&b, refs.next().context("missing ref")?);
            let prep = if same {
                PreparedBlock::CopyLocal(sha256(&b))
            } else {
                PreparedBlock::Data(b)
            };
            self.queued.push_back((o, len, prep));
        }
        Ok(())
    }
}

fn write_fetch_block(file: &File, bytes: &[u8]) -> Result<()> {
    write_all_and_sync(file, bytes, false)?;
    Ok(())
}

macro_rules! report_struct {
    ($($f:ident),*) => {
        #[derive(Debug, Default, Serialize)]
        pub(super) struct Report { $(pub $f: u64),* }
        impl Report { fn add(&mut self, r: Self) { $(self.$f += r.$f;)* } }
    };
}
report_struct!(
    checked,
    verified,
    empty_inventory,
    repaired,
    damaged,
    missing,
    divergent,
    downloaded,
    uploaded,
    resumed,
    reused,
    download_reused,
    upload_reused
);

pub(super) struct PieceTransfer<'a> {
    pub c: &'a Client,
    pub end: Instant,
    rate: f64,
    next: Instant,
    exact: bool,
    pub report: Report,
}
impl<'a> PieceTransfer<'a> {
    pub(super) fn new(c: &'a Client, end: Instant, rate: f64, exact: bool) -> Self {
        Self {
            c,
            end,
            rate,
            next: Instant::now(),
            exact,
            report: Report::default(),
        }
    }
    async fn pace(&mut self, len: usize) -> Result<()> {
        let dt = Duration::from_secs_f64(len as f64 / self.rate);
        self.next = self.next.max(Instant::now()) + dt;
        ensure!(self.next < self.end, "bandwidth deadline");
        tokio::time::sleep_until(self.next).await;
        Ok(())
    }
    pub(super) async fn fetch(
        &mut self,
        node: NodeId,
        part: &Piece,
        path: &Path,
        prev: Option<&Path>,
        req: impl Fn(u64, Option<Digest>) -> Call,
    ) -> Result<()> {
        let (file, wait) = (File::create_new(path)?, if self.exact { 15 } else { 20 });
        let (mut reference, mut off) = (Reference::open(prev)?, 0u64);
        while off < part.size {
            let sz = (part.size - off).min(PIECE as u64) as usize;
            let local = reference.read(off, sz)?;
            let call = req(off, local.map(sha256));
            match poll_call(self.c, node, &call, self.end, wait).await? {
                Reply::Data(data) => {
                    let ok = if self.exact {
                        data.len() == sz
                    } else {
                        !data.is_empty() && data.len() <= sz
                    };
                    ensure!(ok, "bad transfer block");
                    write_fetch_block(&file, &data)?;
                    self.report.downloaded += data.len() as u64;
                    self.pace(data.len()).await?;
                    off += data.len() as u64;
                }
                Reply::Unchanged if self.exact => {
                    write_fetch_block(&file, local.context("no ref")?)?;
                    self.report.download_reused += sz as u64;
                    off += sz as u64;
                }
                Reply::Error(e) if !self.exact => bail!("{e}"),
                _ => bail!("missing block"),
            }
        }
        if self.exact {
            file.sync_all()?;
        }
        part.verify(path)
    }
    pub(super) async fn merge_copies<'b>(
        &mut self,
        d: &Catalog,
        tenant: TenantId,
        copies: impl IntoIterator<Item = (NodeId, &'b Piece)>,
        dir: &Path,
        out: PathBuf,
        req: impl Fn(u64, Option<Digest>) -> Call,
    ) -> Result<Piece> {
        let (mut inputs, mut seen) = (vec![], BTreeSet::new());
        for (node, part) in copies {
            let path = dir.join(snapshot::name(&part.digest));
            if seen.insert(part.digest) {
                let prev = self
                    .exact
                    .then(|| inputs.first().map(PathBuf::as_path))
                    .flatten();
                self.fetch(node, part, &path, prev, &req).await?;
            }
            inputs.push(path);
        }
        let tiers = d
            .records
            .get(&tenant)
            .context("unknown tenant")?
            .tenant
            .policy
            .tiers
            .clone();
        tokio::task::spawn_blocking(move || transfer::merge(&inputs, &out, &tiers)).await?
    }
    async fn upload(
        &mut self,
        node: NodeId,
        id: Id,
        tenant: TenantId,
        part: &Piece,
        path: &Path,
        prev: Option<&Path>,
    ) -> Result<()> {
        let mut reader = UploadReader::open(path, part.size, prev)?;
        let (mut offset, mut first) = (0u64, true);
        while first || offset < part.size {
            let sz = if first {
                0
            } else {
                (part.size - offset).min(PIECE as u64) as usize
            };
            let (block, same) = match reader.next_block(offset, sz)? {
                PreparedBlock::CopyLocal(d) => (RepairBlock::CopyLocal(d), true),
                PreparedBlock::Data(data) => {
                    self.pace(sz).await?;
                    self.report.uploaded += sz as u64;
                    (RepairBlock::Data(data), false)
                }
            };
            let call = Call::Upload {
                id,
                tenant,
                part: part.clone(),
                offset,
                block,
            };
            let Reply::Offset(pos) = poll_call(self.c, node, &call, self.end, 15).await? else {
                bail!("bad ack")
            };
            let ok = pos <= part.size && (first || pos == offset + sz as u64);
            ensure!(ok, "bad offset");
            if first {
                self.report.resumed += pos;
            } else if same {
                self.report.upload_reused += sz as u64;
            }
            (first, offset) = (false, pos);
        }
        Ok(())
    }
}

struct Repair<'a> {
    xfer: PieceTransfer<'a>,
    tenant: Option<TenantId>,
    promote: bool,
    cleanup: bool,
    isolated: &'a BTreeSet<NodeId>,
}

impl Repair<'_> {
    async fn round(
        &mut self,
        d: &Catalog,
        slot: Shard,
        id: Id,
        owners: &[NodeId],
        verify: bool,
    ) -> Result<Option<Digest>> {
        let (rev, c, end) = (d.route.revision(), self.xfer.c, self.xfer.end);
        let call = Call::Inspect {
            shard: slot,
            revision: rev,
            id,
        };
        let futs = owners.iter().map(|&n| {
            let call = call.clone();
            async move {
                match poll_call(c, n, &call, end, 10).await? {
                    Reply::Inventory(v) => Ok::<_, anyhow::Error>((n, Some(v))),
                    Reply::Corrupt => Ok((n, None)),
                    Reply::Error(_) => bail!("node {n} verify failed; repair deferred"),
                    _ => bail!("bad inventory"),
                }
            }
        });
        let mut sources = join_all(futs)
            .await
            .into_iter()
            .collect::<Result<BTreeMap<_, _>>>()?;
        let orig = d.route.ring.range(slot);
        let intact = orig
            .owners
            .iter()
            .filter(|n| sources.get(*n).is_some_and(Option::is_some))
            .count();
        ensure!(
            intact >= orig.reads(c.cfg().write_mode),
            "insufficient copies"
        );
        let sp = self
            .promote
            .then(|| d.route.pending.as_ref().map(|t| &t.next.range(slot).spares))
            .flatten();
        let iso = self.isolated;
        let hint_only = |n| {
            let prom = sp.is_some_and(|v| {
                v.iter()
                    .any(|s| s.node == n && s.replaces.iter().any(|o| iso.contains(o)))
            });
            d.route.hint(slot, n) && !prom
        };
        sources.retain(|&n, p| !hint_only(n) || !p.as_ref().is_some_and(BTreeMap::is_empty));
        let x = &mut self.xfer;
        x.report.damaged += sources.values().filter(|v| v.is_none()).count() as u64;
        let base = sources.values().flatten().next().context("no source")?;
        if let Some(t) = self.tenant {
            let all_ok = sources.values().all(Option::is_some);
            ensure!(all_ok, "whole-slot repair needed");
            if sources
                .values()
                .flatten()
                .all(|v| v.get(&t) == base.get(&t))
            {
                return Ok(Some(super::hash_encoded(&base.get(&t))?));
            }
        } else if sources.values().all(|v| v.as_ref() == Some(base)) {
            return Ok(Some(super::hash_encoded(base)?));
        }
        let has_hint = sources.keys().any(|n| d.route.hint(slot, *n));
        ensure!(!verify || has_hint, "replicas differ");
        let all_t = sources.values().flatten().flat_map(|m| m.keys().copied());
        let tenants: BTreeSet<_> = all_t
            .filter(|t| self.tenant.is_none_or(|o| o == *t))
            .collect();
        let tmp = tempfile::TempDir::new()?;
        let (dir, mut desired, mut names) = (tmp.path(), Parts::new(), BTreeMap::new());
        for tenant in tenants {
            let copies: Vec<_> = sources
                .iter()
                .filter_map(|(&n, s)| Some((n, s.as_ref()?.get(&tenant)?)))
                .collect();
            x.report.missing += (sources.len() - copies.len()) as u64;
            let (node, first) = copies[0];
            let req = |offset, known| Call::Fetch {
                id,
                tenant,
                offset,
                known,
            };
            let part = if copies.iter().all(|(_, p)| *p == first) {
                if copies.len() != sources.len() {
                    let path = dir.join(snapshot::name(&first.digest));
                    x.fetch(node, first, &path, None, req).await?;
                    names.insert(tenant, path);
                }
                first.clone()
            } else {
                x.report.divergent += 1;
                let out = dir.join(format!("merged-{tenant}"));
                let p = x
                    .merge_copies(d, tenant, copies, dir, out.clone(), req)
                    .await?;
                names.insert(tenant, out);
                p
            };
            desired.insert(tenant, part);
        }
        let (mut pending, proof, mut modified) =
            (Vec::new(), super::hash_encoded(&desired)?, false);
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
            ensure!(!verify, "replicas differ");
            modified = true;
            for (&t, p) in &desired {
                let old = source.as_ref().and_then(|s| s.get(&t));
                if old == Some(p) {
                    x.report.reused += p.size;
                    continue;
                }
                let file = names.get(&t).context("no repair source")?;
                let orig = old.map(|s| dir.join(snapshot::name(&s.digest)));
                x.upload(node, id, t, p, file, orig.as_deref()).await?;
            }
            let call = Call::Replace {
                id,
                shard: slot,
                revision: rev,
                parts: target,
            };
            ensure!(Instant::now() < end, "rebuild deadline");
            match c.net.call(node, &call, c.deadline().min(end)).await? {
                Reply::Done => x.report.repaired += 1,
                Reply::Pending => pending.push((node, call)),
                _ => bail!("replace refused"),
            }
        }
        for (node, call) in pending {
            let r = poll_call(c, node, &call, end, 15).await?;
            ensure!(matches!(r, Reply::Done), "replace refused");
            x.report.repaired += 1;
        }
        Ok((self.promote || !modified).then_some(proof))
    }

    async fn cut(&mut self, d: &Catalog, slot: Shard, verify: bool) -> Result<Option<Digest>> {
        let mut owners = d.route.owners(slot);
        owners.retain(|n| !self.isolated.contains(n));
        let (id, c, end, cut) = (Id::new(), self.xfer.c, self.xfer.end, super::wall_ms());
        let retain = async {
            let call = Call::RetainRepair { id };
            loop {
                sleep(Duration::from_secs(10)).await;
                let until = end.min(Instant::now() + Duration::from_secs(5));
                let _ = join_all(owners.iter().map(|&n| c.net.call(n, &call, until))).await;
            }
        };
        let r = tokio::select! {
            r = self.round(d, slot, id, &owners, verify) => r,
            _ = retain => unreachable!(),
            _ = tokio::time::sleep_until(end) => Err(anyhow::anyhow!("repair deadline")),
        };
        let until = Instant::now() + Duration::from_secs(2);
        let ok_ver = !self.promote && self.tenant.is_none() && matches!(r, Ok(Some(_)));
        let close = Call::Release {
            handoff: self.cleanup,
            recheck: matches!(r, Ok(None)),
            id,
            verified_at: ok_ver.then_some(cut),
        };
        let released = join_all(owners.iter().map(|&n| c.net.call(n, &close, until))).await;
        if r.is_ok() {
            let done = released.iter().all(|v| matches!(v, Ok(Reply::Done)));
            ensure!(done, "release incomplete");
        }
        r.with_context(|| format!("reconcile slot {slot}"))
    }
}

#[derive(Debug, clap::Args, Default)]
pub struct Scope {
    #[arg(long, conflicts_with_all = ["from_slot", "to_slot"])]
    pub shard: Option<Shard>,
    #[arg(long)]
    pub from_slot: Option<Shard>,
    #[arg(long)]
    pub to_slot: Option<Shard>,
    #[arg(long, value_parser = parse_tenant)]
    pub tenant: Option<TenantId>,
    #[arg(long, default_value_t = 1)]
    pub jobs: u32,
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

async fn empty_slots(
    c: &Client,
    d: &Catalog,
    s: &Scope,
    range: std::ops::Range<Shard>,
    end: Instant,
) -> BTreeSet<Shard> {
    if s.tenant.is_some() || range.len() <= 1 {
        return BTreeSet::new();
    }
    let nodes = d.route.nodes();
    let loads = c
        .inspect_nodes(
            nodes.difference(&s.isolated).copied(),
            c.deadline().min(end),
        )
        .await;
    let rev = d.route.revision();
    let is_empty = |slot| {
        d.route
            .owners(slot)
            .into_iter()
            .filter(|n| !s.isolated.contains(n))
            .all(|id| {
                loads.get(&id).is_some_and(|h| {
                    h.revision == rev
                        && d.volumes.get(&id) == Some(&h.volume)
                        && h.slots.get(&slot).is_some_and(|st| st.empty_inventory)
                })
            })
    };
    range.filter(|&slot| is_empty(slot)).collect()
}

pub(super) async fn once(c: &Client, s: &Scope, end: Instant) -> Result<(Report, String)> {
    let (d, cfg) = (c.current()?, c.cfg());
    let start = s.shard.or(s.from_slot).unwrap_or(0);
    let stop = s
        .shard
        .map(|i| i.saturating_add(1))
        .or(s.to_slot)
        .unwrap_or(cfg.shard_count);
    ensure!(start < stop && stop <= cfg.shard_count, "bad range");
    ensure!(
        s.tenant.is_none_or(|t| d.records.contains_key(&t)),
        "unknown tenant"
    );
    if s.promote {
        let target = &d.route.pending.as_ref().context("needs dual route")?.next;
        let mode = cfg.write_mode;
        for slot in start..stop {
            let (old, next) = (d.route.ring.range(slot), target.range(slot));
            let cnt = |r: &super::ring::Range| {
                r.owners.iter().filter(|n| !s.isolated.contains(n)).count()
            };
            let votes = next.votes(|n| !s.isolated.contains(&n));
            let ok = cnt(old) >= old.reads(mode)
                && cnt(next) >= next.reads(mode)
                && votes >= mode.acks();
            ensure!(
                ok,
                "isolated members prevent safe historical coverage of slot {slot}"
            );
        }
    }
    let cap = cfg.resources.repair_mib_per_sec;
    let rate = s.rate_mib.unwrap_or(cap);
    let lim_ok = rate > 0 && rate <= cap && (1..=64).contains(&s.jobs);
    ensure!(lim_ok, "invalid limits");
    let jobs = s.jobs.min(stop - start);
    let scope_key = (cfg.digest, start, stop, s.tenant, s.verify_only);
    let mut cursor = Cursor {
        scope: snapshot::name(&super::hash_encoded(&scope_key)?),
        next: start,
    };
    let _lock = if let Some(path) = &s.progress {
        let mut lock = path.as_os_str().to_owned();
        lock.push(".lock");
        let f = super::lock_file(Path::new(&lock), "progress in use")?;
        if path.try_exists()? {
            let saved: Cursor = serde_json::from_slice(&std::fs::read(path)?)?;
            let ok = saved.scope == cursor.scope && (start..=stop).contains(&saved.next);
            ensure!(ok, "scope mismatch");
            if saved.next != stop {
                cursor = saved;
            }
        }
        Some(f)
    } else {
        None
    };
    let (first, progress) = (
        cursor.next,
        &parking_lot::Mutex::new((cursor, BTreeSet::new())),
    );
    let mut descs = BTreeMap::new();
    let purpose = if s.verify_only {
        super::metadata::Purpose::Verify
    } else {
        super::metadata::Purpose::Repair
    };
    for (&id, r) in &d.records {
        if s.tenant.is_none_or(|t| id == t) && r.purge_started_at.is_none() {
            let rows = c
                .schema_except(id, purpose, c.deadline().min(end), &s.isolated)
                .await?;
            descs.insert(id, super::hash_encoded(&rows)?);
        }
    }
    let (d, empty) = (&*d, super::hash_encoded(&Parts::new())?);
    let empty_inv = &empty_slots(c, d, s, first..stop, end).await;
    let worker_rate = ((rate << 20) / jobs as u64) as f64;
    let futs = (0..jobs).map(|i| async move {
        let mut r = Repair {
            xfer: PieceTransfer::new(c, end, worker_rate, true),
            tenant: s.tenant,
            promote: s.promote,
            cleanup: !s.verify_only && !s.promote,
            isolated: &s.isolated,
        };
        let mut digests = BTreeMap::new();
        for slot in (first + i..stop).step_by(jobs as usize) {
            ensure!(Instant::now() < end && cfg.current(), "expired");
            r.xfer.report.checked += 1;
            let hash = if empty_inv.contains(&slot) {
                r.xfer.report.empty_inventory += 1;
                empty
            } else if let Some(h) = r.cut(d, slot, s.verify_only).await? {
                h
            } else {
                r.cut(d, slot, true).await?.context("recheck failed")?
            };
            digests.insert(slot, hash);
            r.xfer.report.verified += 1;
            if let Some(path) = &s.progress {
                let (cur, done) = &mut *progress.lock();
                done.insert(slot);
                if slot == cur.next {
                    while done.remove(&cur.next) {
                        cur.next += 1;
                    }
                    snapshot::atomic(path, &serde_json::to_vec(cur)?)?;
                }
            }
        }
        Ok::<_, anyhow::Error>((r.xfer.report, digests))
    });
    let (mut totals, mut slots) = (Report::default(), BTreeMap::new());
    for res in join_all(futs).await {
        let (rep, dig) = res?;
        totals.add(rep);
        slots.extend(dig);
    }
    let proof_key = (cfg.digest, &d.volumes, descs, slots);
    Ok((totals, snapshot::name(&super::hash_encoded(&proof_key)?)))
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
            Err(e) => tracing::warn!(error = %e, "repair deferred"),
        }
        sleep(Duration::from_secs(c.cfg().resources.repair_interval_secs)).await;
        ensure!(c.cfg().current(), "reload repair tool");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::io_test;
    use zm_core::io_uring::{self, IoEngine};

    fn pattern_block(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| ((i.wrapping_mul(37) ^ (i >> 7) ^ (seed as usize)) & 0xff) as u8)
            .collect()
    }

    #[test]
    fn repair_blocks_read_write_parity_across_uring_and_posix() -> Result<()> {
        let _lock = io_test::lock();
        let dir = tempfile::tempdir()?;
        let blocks: Vec<Vec<u8>> = vec![
            pattern_block(0x11, PIECE),
            pattern_block(0x22, PIECE),
            pattern_block(0x33, PIECE),
            pattern_block(0x44, PIECE),
            pattern_block(0x55, PIECE),
            pattern_block(0x66, 1337),
        ];
        let mut src_bytes = Vec::with_capacity(5 * PIECE + 1337);
        for b in &blocks {
            src_bytes.extend_from_slice(b);
        }
        let mut ref_bytes = Vec::with_capacity(5 * PIECE + 256);
        ref_bytes.extend_from_slice(&blocks[0]);
        ref_bytes.extend_from_slice(&pattern_block(0x99, PIECE));
        ref_bytes.extend_from_slice(&blocks[2]);
        ref_bytes.extend_from_slice(&pattern_block(0xAA, PIECE));
        ref_bytes.extend_from_slice(&blocks[4]);
        ref_bytes.extend_from_slice(&pattern_block(0xBB, 256));
        let (src_path, ref_path) = (
            dir.path().join("source.zmt"),
            dir.path().join("reference.zmt"),
        );
        std::fs::write(&src_path, &src_bytes)?;
        std::fs::write(&ref_path, &ref_bytes)?;
        let mut engine_outcomes = Vec::new();
        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;
            let out_path = dir.path().join(format!("fetched-{engine}.zmt"));
            let out_file = File::create_new(&out_path)?;
            let mut reference = Reference::open(Some(&ref_path))?;
            let before_ref = io_uring::metrics();
            let (mut offset, mut ref_hits) = (0u64, Vec::new());
            while offset < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - offset).min(PIECE as u64) as usize;
                let local = reference.read(offset, size)?;
                let src_slice = &src_bytes[offset as usize..offset as usize + size];
                if let Some(prior) = local {
                    let matched = prior == src_slice;
                    ref_hits.push(Some(matched));
                    write_fetch_block(&out_file, if matched { prior } else { src_slice })?;
                } else {
                    ref_hits.push(None);
                    write_fetch_block(&out_file, src_slice)?;
                }
                offset += size as u64;
            }
            out_file.sync_all()?;
            let after_ref = io_uring::metrics();
            assert_eq!(
                ref_hits,
                vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(false),
                    Some(true),
                    None
                ]
            );
            assert_eq!(std::fs::read(&out_path)?, src_bytes);
            if engine == IoEngine::Uring {
                let read_ops = after_ref.read_ops - before_ref.read_ops;
                let write_ops = after_ref.write_ops - before_ref.write_ops;
                let submissions = after_ref.submissions - before_ref.submissions;
                let enters = after_ref.enters - before_ref.enters;
                assert!(read_ops >= 5 && write_ops >= 6);
                assert!(submissions >= enters && submissions - enters >= 3);
            }
            let mut uploader =
                UploadReader::open(&src_path, src_bytes.len() as u64, Some(&ref_path))?;
            assert_eq!(uploader.next_block(0, 0)?, PreparedBlock::Data(Vec::new()));
            let before_up = io_uring::metrics();
            let (mut prepared, mut up_off) = (Vec::new(), 0u64);
            while up_off < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - up_off).min(PIECE as u64) as usize;
                prepared.push(uploader.next_block(up_off, size)?);
                up_off += size as u64;
            }
            let after_up = io_uring::metrics();
            if engine == IoEngine::Uring {
                let read_ops = after_up.read_ops - before_up.read_ops;
                let submissions = after_up.submissions - before_up.submissions;
                let enters = after_up.enters - before_up.enters;
                assert!(read_ops >= 11 && submissions >= enters && submissions - enters >= 9);
            }
            assert_eq!(prepared.len(), 6);
            assert_eq!(prepared[0], PreparedBlock::CopyLocal(sha256(&blocks[0])));
            assert_eq!(prepared[1], PreparedBlock::Data(blocks[1].clone()));
            assert_eq!(prepared[2], PreparedBlock::CopyLocal(sha256(&blocks[2])));
            assert_eq!(prepared[3], PreparedBlock::Data(blocks[3].clone()));
            assert_eq!(prepared[4], PreparedBlock::CopyLocal(sha256(&blocks[4])));
            assert_eq!(prepared[5], PreparedBlock::Data(blocks[5].clone()));
            let mut resumed = UploadReader::open(&src_path, src_bytes.len() as u64, None)?;
            let (mut resumed_bytes, mut r_off) = (Vec::new(), (2 * PIECE) as u64);
            while r_off < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - r_off).min(PIECE as u64) as usize;
                let PreparedBlock::Data(chunk) = resumed.next_block(r_off, size)? else {
                    bail!("unexpected CopyLocal without reference file");
                };
                resumed_bytes.extend_from_slice(&chunk);
                r_off += size as u64;
            }
            assert_eq!(resumed_bytes, src_bytes[2 * PIECE..]);
            engine_outcomes.push((prepared, resumed_bytes));
        }
        if engine_outcomes.len() == 2 {
            assert_eq!(engine_outcomes[0], engine_outcomes[1]);
        }
        Ok(())
    }
}

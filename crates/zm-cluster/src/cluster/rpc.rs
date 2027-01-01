//! Authenticated mTLS gRPC transport, single-pass CRC32 framing, credit streams, and SRV discovery.
use super::config::{Deployment, FRAME, MAX_RPC, Node, NodeId, VERSION, valid_id};
use super::wire::{self, Call, Digest, Id, Reply, Ticket, sha256};
use super::{client::Client, hash_id};
use crate::storage::object::ColdFailure;
use crate::tenant::quota::{Charge, Usage};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use hickory_resolver::Resolver;
use hickory_resolver::proto::rr::{Name, RData};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::{fs, pin::Pin, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{
    Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
};
use tonic::{Request, Response, Status, Streaming};

mod protocol {
    tonic::include_proto!("zerometrics.cluster.v1");
}
use protocol::mesh_server::{Mesh, MeshServer};
use protocol::{Frame, mesh_client::MeshClient};

const BLOCK: usize = 512 * 1024;
const PIPELINE: usize = 8;

pub type Charges = mpsc::Sender<(Id, Usage, oneshot::Sender<bool>)>;
pub fn before_io(tx: &Charges, id: Id, mut cost: Usage) -> Result<()> {
    cost.samples = 0;
    let (ans, rx) = oneshot::channel();
    tx.blocking_send((id, cost, ans))
        .map_err(|_| ColdFailure::Unavailable)?;
    ensure!(
        rx.blocking_recv().map_err(|_| ColdFailure::Unavailable)?,
        ColdFailure::Quota
    );
    Ok(())
}
pub struct Meter(tokio::task::JoinHandle<()>);
impl Drop for Meter {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Storage(NodeId),
    Insert,
    Select,
    Admin,
    Backup,
    Repair,
}
pub fn role(cfg: &Deployment, id: &str) -> Result<Role> {
    ensure!(valid_id(id), "invalid node identity");
    if let Ok(n) = cfg.named(id) {
        return Ok(Role::Storage(n.number()));
    }
    ensure!(
        cfg.transport.clients.iter().any(|s| s == id),
        "identity not in client list"
    );
    match id.split('-').next() {
        Some("insert") => Ok(Role::Insert),
        Some("select") => Ok(Role::Select),
        Some("admin") => Ok(Role::Admin),
        Some("backup") => Ok(Role::Backup),
        Some("repair") => Ok(Role::Repair),
        _ => bail!("unknown cluster client role"),
    }
}

pub(super) fn validate_srv(s: &str) -> Result<()> {
    ensure!(
        Name::from_ascii(s)?.is_fqdn() && s.starts_with('_') && s.contains("._tcp."),
        "invalid SRV record"
    );
    Ok(())
}

fn follow_srv(net: &Arc<Network>) {
    for n in net.cfg.storage.iter().filter(|n| n.dns_srv.is_some()) {
        let (weak, node, name) = (Arc::downgrade(net), n.clone(), n.dns_srv.clone().unwrap());
        tokio::spawn(async move {
            let mut last = node.rpc.clone();
            let Ok(res) = Resolver::builder_tokio().and_then(|b| b.build()) else {
                return;
            };
            while weak.strong_count() > 0 {
                if let Ok(ans) = res.srv_lookup(name.clone()).await {
                    let srv = |r: &hickory_resolver::proto::rr::Record| match &r.data {
                        RData::SRV(s) if !s.target.is_root() && s.port != 0 => {
                            let h = s.target.to_ascii();
                            Some((
                                s.priority,
                                format!("{}:{}", h.trim_end_matches('.'), s.port),
                            ))
                        }
                        _ => None,
                    };
                    if let Some((_, addr)) = ans.answers().iter().filter_map(srv).min()
                        && addr != last
                        && let Some(net) = weak.upgrade()
                    {
                        match net.rediscover(&node, &addr) {
                            Ok(()) => last = addr,
                            Err(e) => {
                                tracing::warn!(error = %e, node = %node.id, "ignored unusable SRV")
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
    }
}

pub(super) fn preflight(cfg: &Deployment, id: &str) -> Result<()> {
    let k = credentials(cfg, id)?;
    Server::builder().tls_config(ServerTlsConfig::new().identity(k.me).client_ca_root(k.ca))?;
    Ok(())
}
struct Keys {
    ca: Certificate,
    me: Identity,
    peers: BTreeMap<Digest, String>,
}
fn credentials(cfg: &Deployment, id: &str) -> Result<Keys> {
    role(cfg, id)?;
    let dir = &cfg.transport.identity_dir;
    let ca = Certificate::from_pem(fs::read(dir.join("ca.crt")).context("read cluster CA")?);
    let me = Identity::from_pem(
        fs::read(dir.join(format!("{id}.crt")))?,
        fs::read(dir.join(format!("{id}.key")))?,
    );
    let mut peers = BTreeMap::new();
    if cfg.named(id).is_ok() || cfg.transport.management.contains_key(id) {
        for name in &cfg.transport.clients {
            role(cfg, name)?;
            let data = fs::read(dir.join(format!("{name}.crt")))?;
            let der = rustls_pemfile::certs(&mut data.as_slice())
                .next()
                .context("missing peer cert")??;
            ensure!(
                peers.insert(sha256(der.as_ref()), name.clone()).is_none(),
                "duplicate peer cert"
            );
        }
    }
    Ok(Keys { ca, me, peers })
}

macro_rules! metrics_def {
    (common: [$(($cf:ident, $cn:literal)),* $(,)?], wal: [$(($wf:ident, $wn:literal)),* $(,)?], extra: [$($ef:ident),* $(,)?]) => {
        #[derive(Default)]
        pub struct Metrics {
            $(pub $cf: AtomicU64,)* $(pub $wf: AtomicU64,)* $(pub $ef: AtomicU64,)*
            pub journal_fdatasync: crate::storage::SyncBuckets,
        }
        impl Metrics {
            pub(super) fn common_prom(&self) -> Vec<(&'static str, u64)> { vec![$(($cn, self.$cf.load(Relaxed)),)*] }
            pub(super) fn wal_prom(&self) -> Vec<(&'static str, u64)> { vec![$(($wn, self.$wf.load(Relaxed)),)*] }
        }
    };
}
metrics_def!(
    common: [
        (bytes, "rpc_bytes_total"), (raw_bytes, "raw_response_bytes_total"),
        (window_bytes, "window_response_bytes_total"), (window_folds, "window_folds_total"),
        (window_input_rows, "window_input_only_rows_total"), (cold_window_scans, "cold_window_scans_total"),
        (async_accepted, "async_accepted_samples_total"), (async_applied, "async_applied_samples_total"),
        (async_failed, "async_failed_samples_total"), (async_pending, "async_pending_samples"),
        (async_requests, "async_accepted_requests_total"), (async_pending_requests, "async_pending_requests"),
        (async_failed_requests, "async_failed_requests_total"), (label_hits, "label_reference_hits_total"),
        (label_misses, "label_reference_misses_total"), (label_bytes_saved, "label_reference_bytes_saved_total"),
        (handoff_sent, "handoff_sent_total"), (handoff_received, "handoff_received_total"),
        (handoff_committed, "handoff_committed_total"), (handoff_retired, "handoff_retired_total"),
        (failures, "rpc_failures_total"), (calls, "rpc_calls_total"),
        (snapshot_bytes, "rebalance_bytes_total"), (repair_inventory_bytes, "repair_inventory_bytes_total"),
        (repair_staged_bytes, "repair_staged_bytes_total"), (incomplete, "incomplete_queries_total"),
        (open_retries, "snapshot_open_retries_total"), (degraded_reads, "degraded_read_vectors_total"),
        (retired_scans, "retired_scans_total"), (fanout, "query_fanout_total"),
        (fallbacks, "pushdown_fallbacks_total"), (pushdowns, "pushdown_queries_total"),
        (rollups_blocked, "retention_blocked_total"), (commits, "commit_seconds_count"),
    ],
    wal: [
        (journal_buffered, "buffered_entries_total"), (journal_flushed, "flushed_entries_total"),
        (journal_pending, "pending_entries"), (journal_pending_bytes, "pending_bytes"),
        (journal_pending_since, "pending_since_ms"), (journal_bytes, "bytes_total"),
        (journal_entries, "entries_total"), (journal_retiring_slots, "retiring_slots"),
    ],
    extra: [journal_append_ns, journal_fdatasync_ns, checkpoint_wait_ns, checkpoint_waits, window_wait_ns, window_waits, commit_ns]
);

#[derive(Clone, Copy, PartialEq)]
enum Lane {
    Data,
    Ingest,
    Transfer,
}
impl Lane {
    fn of(call: &Call) -> Self {
        match call {
            Call::WriteBatch(_) => Self::Ingest,
            Call::Upload { .. } | Call::Fetch { .. } | Call::BackupData { .. } => Self::Transfer,
            _ => Self::Data,
        }
    }
}

fn is_free(call: &Call) -> bool {
    matches!(
        call,
        Call::Status | Call::CloseRead { .. } | Call::CloseVector { .. }
    )
}
fn remaining_ttl(until: Instant, msg: &str) -> Result<Duration> {
    let ttl = until
        .saturating_duration_since(Instant::now())
        .min(Duration::from_secs(120));
    ensure!(!ttl.is_zero(), "{msg}");
    Ok(ttl)
}
fn crc_of(data: &[u8]) -> crc32fast::Hasher {
    let mut h = crc32fast::Hasher::new();
    h.update(data);
    h
}

#[derive(Clone)]
struct Header {
    cluster: String,
    layout: Bytes,
    sender: String,
    target: String,
    id: Bytes,
    millis: u64,
}
impl Header {
    fn reverse(self) -> Self {
        Self {
            sender: self.target,
            target: self.sender,
            ..self
        }
    }
    fn valid(&self, f: &Frame) -> bool {
        f.version == VERSION
            && self.cluster == f.cluster
            && self.sender == f.sender
            && self.target == f.target
            && self.layout == f.layout
            && self.id == f.request_id
            && self.id.len() == 16
            && self.millis == f.remaining_ms
            && (1..=120_000).contains(&self.millis)
    }
}

fn frames(
    h: Header,
    bytes: Vec<u8>,
    m: Arc<Metrics>,
    scan: Option<bool>,
    full_sha: bool,
    pre: bool,
) -> impl Iterator<Item = Frame> + Send + 'static {
    let src = Bytes::from(bytes);
    let dig = full_sha.then(|| Bytes::copy_from_slice(&sha256(&src)));
    let count = src.len().div_ceil(BLOCK).max(1);
    let (mut run_crc, mut try_lz4) = (crc32fast::Hasher::new(), !pre);
    (0..count).map(move |i| {
        let last = i + 1 == count;
        let part = src.slice(i * BLOCK..((i + 1) * BLOCK).min(src.len()));
        let (raw_size, pc) = (part.len() as u32, crc_of(&part));
        let checksum = pc.clone().finalize();
        if !full_sha {
            run_crc.combine(&pc);
        }
        let lz4 = (try_lz4 && part.len() >= 1024).then(|| lz4_flex::block::compress(&part));
        let (compressed, data) = match lz4 {
            Some(v) if v.len() + 32 < part.len() => (true, Bytes::from(v)),
            _ => {
                try_lz4 &= part.len() < 1024;
                (false, part)
            }
        };
        m.bytes.fetch_add(data.len() as u64, Relaxed);
        if let Some(w) = scan {
            let ctr = if w { &m.window_bytes } else { &m.raw_bytes };
            ctr.fetch_add(data.len() as u64, Relaxed);
        }
        let sha256 = if !last {
            Bytes::new()
        } else if let Some(d) = &dig {
            d.clone()
        } else {
            Bytes::copy_from_slice(&run_crc.clone().finalize().to_le_bytes())
        };
        Frame {
            version: VERSION,
            cluster: h.cluster.clone(),
            layout: h.layout.clone(),
            sender: h.sender.clone(),
            target: h.target.clone(),
            request_id: h.id.clone(),
            remaining_ms: h.millis,
            sent_ms: if i == 0 { super::wall_ms() } else { 0 },
            message_size: src.len() as u32,
            sequence: i as u32,
            raw_size,
            data,
            checksum,
            last,
            sha256,
            compressed,
        }
    })
}

struct Decoder {
    h: Header,
    data: Vec<u8>,
    crc: crc32fast::Hasher,
    full_sha: bool,
    next: u32,
    complete: bool,
    max: usize,
}
impl Decoder {
    fn new(h: Header, max: usize, full_sha: bool) -> Self {
        Self {
            h,
            data: vec![],
            crc: crc32fast::Hasher::new(),
            full_sha,
            next: 0,
            complete: false,
            max,
        }
    }
    fn push(&mut self, f: Frame) -> Result<()> {
        ensure!(
            !self.complete && self.h.valid(&f) && self.next == f.sequence,
            "wrong RPC frame"
        );
        let (sz, decl) = (f.raw_size as usize, f.message_size as usize);
        let ok = sz <= BLOCK
            && (f.last || sz == BLOCK)
            && f.data.len() <= BLOCK
            && self.data.len().saturating_add(sz) <= self.max;
        ensure!(ok, "RPC size limit");
        ensure!(
            decl <= self.max && (self.next == 0 || decl == self.max),
            "RPC size changed"
        );
        if self.next == 0 {
            self.max = decl;
            self.data.reserve(self.max.min(BLOCK * 4));
        }
        let start = self.data.len();
        ensure!(
            start + sz <= self.max && f.last == (start + sz == self.max),
            "RPC length mismatch"
        );
        if f.compressed {
            self.data.resize(start + sz, 0);
            let n = lz4_flex::block::decompress_into(&f.data, &mut self.data[start..])?;
            ensure!(n == sz, "wrong block len");
        } else {
            ensure!(sz == f.data.len(), "short RPC frame");
            self.data.extend_from_slice(&f.data);
        }
        let cc = crc_of(&self.data[start..]);
        ensure!(cc.clone().finalize() == f.checksum, "RPC checksum mismatch");
        self.crc.combine(&cc);
        self.next += 1;
        if f.last {
            if self.full_sha || f.sha256.len() == 32 {
                let ok = f.sha256.len() == 32 && f.sha256[..] == sha256(&self.data)[..];
                ensure!(ok, "RPC digest mismatch");
            } else {
                ensure!(
                    f.sha256[..] == self.crc.clone().finalize().to_le_bytes()[..],
                    "RPC CRC mismatch"
                );
            }
            self.complete = true;
        }
        Ok(())
    }
    fn finish(self) -> Result<Vec<u8>> {
        ensure!(self.complete, "missing terminal frame");
        Ok(self.data)
    }
}

async fn recv<T: serde::de::DeserializeOwned>(
    stream: &mut Streaming<Frame>,
    h: Header,
    first: Option<Frame>,
    max: usize,
    sha: bool,
    one: bool,
) -> Result<T> {
    let mut d = Decoder::new(h, max, sha);
    if let Some(f) = first {
        d.push(f)?;
    }
    while !one || !d.complete {
        match stream.message().await? {
            Some(f) => d.push(f)?,
            None if one => bail!("credit stream closed"),
            None => break,
        }
    }
    wire::decode(&d.finish()?)
}
fn packet(net: &Network, h: Header, body: Vec<u8>) -> Result<Frame> {
    ensure!(body.len() <= BLOCK, "credit message too large");
    frames(h, body, net.metrics.clone(), None, false, true)
        .next()
        .context("missing credit message")
}

pub(super) struct Clock {
    start: std::time::Instant,
    base: AtomicI64,
    tolerance: u64,
}
impl Clock {
    fn new(tolerance: u64) -> Self {
        Self {
            start: std::time::Instant::now(),
            base: 0.into(),
            tolerance,
        }
    }
    fn elapsed(&self) -> i64 {
        self.start.elapsed().as_millis() as i64
    }
    fn sample(&self, peer: i64) -> bool {
        let now = super::wall_ms();
        if peer == 0 || now.abs_diff(peer) > self.tolerance {
            return false;
        }
        let off = now.saturating_sub(self.elapsed());
        if self.base.load(Relaxed).abs_diff(off) > self.tolerance / 2 {
            self.base.store(off, Relaxed);
        }
        true
    }
    pub(super) fn valid(&self) -> bool {
        let b = self.base.load(Relaxed);
        b != 0 && super::wall_ms().abs_diff(b.saturating_add(self.elapsed())) <= self.tolerance
    }
}

#[derive(Clone, Copy)]
pub(super) struct Authority {
    until: Instant,
    not_after_ms: i64,
}
impl Authority {
    pub(super) fn start() -> Self {
        let ttl = super::client::AUTHORITY_TTL;
        Self {
            until: Instant::now() + ttl,
            not_after_ms: super::wall_ms().saturating_add(ttl.as_millis() as i64),
        }
    }
    fn expiry(self, wall: i64, now: Instant) -> Option<i64> {
        let left = self.until.checked_duration_since(now)?.as_millis() as i64;
        let end = self.not_after_ms.min(wall.saturating_add(left));
        (end > wall).then_some(end)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("cluster RPC deadline")]
pub(super) struct Deadline;

pub struct Network {
    pub(super) publication: OnceLock<Arc<super::publication::Local>>,
    pub(super) clock: Arc<Clock>,
    authority: parking_lot::RwLock<Option<Authority>>,
    gateway: bool,
    pub cfg: Arc<Deployment>,
    pub(super) local_volume: OnceLock<Id>,
    pub catalog: Arc<super::manifest::Catalog>,
    pub id: String,
    keys: Keys,
    layout: Bytes,
    peers: parking_lot::RwLock<BTreeMap<NodeId, [Channel; 3]>>,
    pub metrics: Arc<Metrics>,
    inbound: [Arc<Semaphore>; 3],
    outgoing_rows: Arc<Semaphore>,
}

impl Network {
    pub(super) fn witnessed(&self) -> bool {
        self.current_expiry().is_some()
    }
    fn current_expiry(&self) -> Option<i64> {
        self.authority
            .read()
            .and_then(|a| a.expiry(super::wall_ms(), Instant::now()))
    }
    pub(super) fn witness(&self, obs: Authority) {
        let (mut cur, wall, now) = (self.authority.write(), super::wall_ms(), Instant::now());
        if obs.expiry(wall, now) > cur.and_then(|a| a.expiry(wall, now)) {
            *cur = Some(obs);
        }
    }
    fn header(&self, target: String, ttl: Duration) -> Header {
        Header {
            cluster: self.cfg.cluster_id.clone(),
            layout: self.layout.clone(),
            sender: self.id.clone(),
            target,
            id: Bytes::copy_from_slice(&Id::new().bytes()),
            millis: ttl.as_millis().max(1) as u64,
        }
    }
    fn channel(&self, to: NodeId, lane: Lane) -> Result<Channel> {
        let peers = self.peers.read();
        Ok(peers.get(&to).context("unknown RPC destination")?[lane as usize].clone())
    }
    fn channels(keys: &Keys, member: &str, addr: &str) -> Result<[Channel; 3]> {
        let tls = ClientTlsConfig::new()
            .domain_name(member)
            .ca_certificate(keys.ca.clone())
            .identity(keys.me.clone());
        let ep = Endpoint::from_shared(format!("https://{addr}"))?
            .tls_config(tls)?
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true)
            .initial_connection_window_size(8 << 20)
            .initial_stream_window_size(2 << 20);
        Ok(std::array::from_fn(|_| ep.connect_lazy()))
    }
    fn rediscover(&self, member: &Node, addr: &str) -> Result<()> {
        let ok =
            self.cfg.named(&self.id).is_err() && self.peers.read().contains_key(&member.number());
        ensure!(ok, "unknown discovery id");
        let ch = Self::channels(&self.keys, &member.id, addr)?;
        self.peers.write().insert(member.number(), ch);
        Ok(())
    }
    pub fn new(cfg: Arc<Deployment>, id: String) -> Result<Arc<Self>> {
        Self::with_metrics(cfg, id, Default::default())
    }
    pub(super) fn with_metrics(
        cfg: Arc<Deployment>,
        id: String,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>> {
        let (keys, sender, mut peers) =
            (credentials(&cfg, &id)?, role(&cfg, &id)?, BTreeMap::new());
        for m in cfg
            .endpoints()
            .filter(|m| !matches!(sender, Role::Storage(_)) && m.id != id)
        {
            peers.insert(m.number(), Self::channels(&keys, &m.id, &m.rpc)?);
        }
        if matches!(sender, Role::Select | Role::Admin | Role::Backup) {
            for (name, addr) in cfg.transport.management.iter().filter(|(n, _)| *n != &id) {
                peers.insert(hash_id(name), Self::channels(&keys, name, addr)?);
            }
        }
        let lim = cfg.resources.max_ingest_mib << 20;
        let out_lim = MAX_RPC.max(cfg.resources.working_set_mib << 20);
        let net = Arc::new(Self {
            publication: Default::default(),
            authority: Default::default(),
            gateway: matches!(sender, Role::Insert | Role::Select),
            clock: Arc::new(Clock::new(cfg.resources.max_clock_skew_ms)),
            local_volume: Default::default(),
            catalog: Arc::new(super::manifest::Catalog::local(&cfg)?),
            inbound: [lim, lim, 8 << 20].map(|n| Arc::new(Semaphore::new(n))),
            outgoing_rows: Arc::new(Semaphore::new(out_lim)),
            layout: Bytes::copy_from_slice(&cfg.digest),
            cfg,
            id,
            keys,
            peers: parking_lot::RwLock::new(peers),
            metrics,
        });
        if !matches!(sender, Role::Storage(_)) {
            follow_srv(&net);
        }
        Ok(net)
    }
    pub async fn call(&self, to: NodeId, call: &Call, until: Instant) -> Result<Reply> {
        ensure!(
            self.cfg.current() || matches!(call, Call::Publish(_)),
            "configuration expired"
        );
        self.metrics.calls.fetch_add(1, Relaxed);
        let res = timeout_at(until, self.call_inner(to, call, until))
            .await
            .unwrap_or_else(|_| Err(Deadline.into()));
        if res.is_err() {
            self.metrics.failures.fetch_add(1, Relaxed);
        }
        res
    }
    async fn call_inner(&self, to: NodeId, call: &Call, until: Instant) -> Result<Reply> {
        #[cfg(feature = "fault-injection")]
        if let Some(dir) = std::env::var_os("ZM_TEST_LINKS") {
            let name = format!("{}--{}", self.id, self.cfg.destination(to)?);
            let base = std::path::Path::new(&dir);
            ensure!(!base.join(&name).exists(), "test link unavailable");
            let is_win = matches!(
                call,
                Call::Scan {
                    spec: wire::Scan::Window { .. },
                    ..
                } | Call::ScanVector {
                    spec: wire::Scan::Window { .. },
                    ..
                }
            );
            if is_win && base.join(format!("{name}-delay-window")).exists() {
                tokio::time::sleep(Duration::from_millis(180)).await;
            }
            if matches!(call, Call::Scan { .. } | Call::ScanVector { .. })
                && (base.join(format!("{name}-pause-scan")).exists()
                    || fs::remove_file(base.join(format!("{name}-pause-first-scan"))).is_ok())
            {
                fs::write(base.join(format!("{name}-scanning")), b"")?;
                tokio::time::sleep_until(until).await;
            }
        }
        let (lane, ttl) = (Lane::of(call), remaining_ttl(until, "cluster RPC expired")?);
        let h = self.header(self.cfg.destination(to)?.to_owned(), ttl);
        let mut client = MeshClient::new(self.channel(to, lane)?)
            .max_decoding_message_size(FRAME)
            .max_encoding_message_size(FRAME);
        let auth = if self.gateway {
            let exp = self.current_expiry();
            ensure!(
                exp.is_some() || is_free(call),
                "gateway lost storage majority"
            );
            exp
        } else {
            None
        };
        let body = wire::encode(&(self.catalog.volumes.get(&to).copied(), auth, call))?;
        ensure!(body.len() <= MAX_RPC, "request size limit");
        let sha = lane == Lane::Transfer;
        let pre = sha || matches!(call, Call::WriteBatch(_));
        let fs = frames(h.clone(), body, self.metrics.clone(), None, sha, pre);
        let mut req = Request::new(tokio_stream::iter(fs));
        req.set_timeout(ttl);
        let resp = match lane {
            Lane::Data => client.exchange(req).await?,
            Lane::Ingest => client.ingest(req).await?,
            Lane::Transfer => client.transfer(req).await?,
        };
        let mut resp = resp.into_inner();
        let reply = recv(&mut resp, h.reverse(), None, MAX_RPC, sha, false).await?;
        #[cfg(feature = "fault-injection")]
        if matches!(call, Call::PutMetadata { .. })
            && let Some(dir) = std::env::var_os("ZM_TEST_LINKS")
        {
            let tag = format!(
                "{}--{}-drop-metadata-ack",
                self.id,
                self.cfg.destination(to)?
            );
            if fs::remove_file(std::path::Path::new(&dir).join(tag)).is_ok() {
                bail!("test lost metadata acknowledgement");
            }
        }
        Ok(reply)
    }
    pub async fn serve(
        self: Arc<Self>,
        handler: Arc<dyn Handler>,
        shutdown: impl std::future::Future<Output = ()>,
    ) -> Result<()> {
        let tls = ServerTlsConfig::new()
            .identity(self.keys.me.clone())
            .client_ca_root(self.keys.ca.clone());
        let addr = tokio::net::lookup_host(self.cfg.endpoint(&self.id)?)
            .await?
            .next()
            .context("invalid listen addr")?;
        let svc = MeshServer::new(EndpointService {
            network: self,
            handler,
        })
        .max_decoding_message_size(FRAME)
        .max_encoding_message_size(FRAME);
        Server::builder()
            .tls_config(tls)?
            .initial_connection_window_size(8 << 20)
            .initial_stream_window_size(2 << 20)
            .add_service(svc)
            .serve_with_shutdown(addr, shutdown)
            .await?;
        Ok(())
    }
}

impl Client {
    pub async fn meter(
        self: &Arc<Self>,
        node: NodeId,
        tickets: &[Ticket],
        until: Instant,
        progress: Arc<AtomicU64>,
    ) -> Result<Meter> {
        let (net, grant) = (
            &self.net,
            tickets.first().context("empty metered vector")?.grant,
        );
        let ids: Arc<BTreeSet<Id>> = Arc::new(tickets.iter().map(|t| t.id).collect());
        let ttl = remaining_ttl(until, "credit stream expired")?;
        let vol = *net
            .catalog
            .volumes
            .get(&node)
            .context("unregistered volume")?;
        let h = net.header(net.cfg.node(node)?.id.clone(), ttl);
        let intro = frames(
            h.clone(),
            wire::encode(&(vol, tickets))?,
            net.metrics.clone(),
            None,
            false,
            false,
        );
        let (send, recv_ch) = mpsc::channel(1);
        let mut req = Request::new(tokio_stream::iter(intro).chain(ReceiverStream::new(recv_ch)));
        req.set_timeout(ttl);
        let mut ch = MeshClient::new(net.channel(node, Lane::Data)?);
        let mut input = timeout_at(until, ch.meter(req)).await??.into_inner();
        let rev = h.clone().reverse();
        let ack: Id =
            timeout_at(until, recv(&mut input, rev.clone(), None, 64, false, true)).await??;
        ensure!(ack == vol, "wrong budget stream");
        let client = self.clone();
        let run = async move {
            let incoming =
                futures_util::stream::try_unfold((input, 1u64), move |(mut inp, seq)| {
                    let (rev, ids) = (rev.clone(), ids.clone());
                    async move {
                        let (n, id, used): (u64, Id, Usage) =
                            recv(&mut inp, rev, None, 256, false, true).await?;
                        ensure!(
                            seq == n && ids.contains(&id) && used.samples == 0,
                            "unexpected credit request"
                        );
                        let op = Charge::Read {
                            id: grant.request,
                            lease: id.bytes(),
                            used,
                        };
                        Ok::<_, anyhow::Error>(Some(((seq, op), (inp, seq + 1))))
                    }
                });
            let replies = incoming
                .map(|item| {
                    let (c, p) = (client.clone(), progress.clone());
                    async move {
                        let (seq, op) = item?;
                        p.fetch_add(1, Relaxed);
                        Ok::<_, anyhow::Error>((seq, c.charge(grant, op)?))
                    }
                })
                .buffered(PIPELINE);
            tokio::pin!(replies);
            while let Some(ans) = replies.next().await {
                let (seq, allow) = ans?;
                let pkt = packet(&client.net, h.clone(), wire::encode(&(seq, allow))?)?;
                send.send(pkt).await?;
                progress.fetch_add(1, Relaxed);
            }
            Ok::<_, anyhow::Error>(())
        };
        Ok(Meter(tokio::spawn(async move {
            let _ = timeout_at(until, run).await;
        })))
    }
}

#[tonic::async_trait]
pub trait Handler: Send + Sync + 'static {
    fn meter(&self, _issuer: u64, _tickets: &[Ticket], _tx: Charges) -> Result<()> {
        bail!("not a storage endpoint")
    }
    async fn dispatch(
        &self,
        peer: &str,
        from: Role,
        call: Call,
        until: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Reply>;
}

struct EndpointService {
    network: Arc<Network>,
    handler: Arc<dyn Handler>,
}
type Output = Pin<Box<dyn Stream<Item = std::result::Result<Frame, Status>> + Send>>;
type ServiceResult = std::result::Result<Response<Output>, Status>;
type Accepted = (
    String,
    Role,
    Streaming<Frame>,
    Frame,
    Header,
    Arc<super::publication::Local>,
);

fn rpc_status<T>(
    r: std::result::Result<Result<T>, tokio::time::error::Elapsed>,
    to: &str,
    alt: bool,
) -> std::result::Result<T, Status> {
    let inner = r.map_err(|_| Status::deadline_exceeded(to))?;
    inner.map_err(|e| Status::unavailable(if alt { format!("{e:#}") } else { e.to_string() }))
}

impl EndpointService {
    async fn accept(
        &self,
        req: Request<Streaming<Frame>>,
        select_only: bool,
    ) -> std::result::Result<Accepted, Status> {
        let (n, unauth, deny, pre) = (
            &self.network,
            Status::unauthenticated,
            Status::permission_denied,
            Status::failed_precondition,
        );
        let certs = req.peer_certs().ok_or_else(|| unauth("cert required"))?;
        let der = certs
            .first()
            .ok_or_else(|| unauth("empty identity"))?
            .clone();
        let peer = n
            .keys
            .peers
            .get(&sha256(der.as_ref()))
            .ok_or_else(|| deny("unknown identity"))?
            .clone();
        let from = role(&n.cfg, &peer).map_err(|_| deny("unknown role"))?;
        if select_only && from != Role::Select {
            return Err(deny("select required"));
        }
        let mut input = req.into_inner();
        let msg = tokio::time::timeout(Duration::from_secs(3), input.message()).await;
        let first = msg
            .map_err(|_| Status::deadline_exceeded("idle RPC"))??
            .ok_or_else(|| Status::invalid_argument("no frames"))?;
        let state = n
            .publication
            .get()
            .ok_or_else(|| Status::unavailable("not initialized"))?
            .clone();
        if !state.known(&first.layout) {
            return Err(pre("unauthorized generation"));
        }
        let h = Header {
            cluster: n.cfg.cluster_id.clone(),
            layout: first.layout.clone(),
            sender: peer.clone(),
            target: n.id.clone(),
            id: first.request_id.clone(),
            millis: first.remaining_ms,
        };
        if !h.valid(&first) {
            return Err(pre("incompatible header"));
        }
        if !n.clock.sample(first.sent_ms) {
            return Err(pre("clock skew"));
        }
        Ok((peer, from, input, first, h, state))
    }

    async fn request(&self, lane: Lane, req: Request<Streaming<Frame>>) -> ServiceResult {
        let (peer, from, mut input, first, h, state) = self.accept(req, false).await?;
        let (net, until, sha) = (
            &self.network,
            Instant::now() + Duration::from_millis(h.millis),
            lane == Lane::Transfer,
        );
        let work = timeout_at(until, async {
            let (max, size) = (if sha { FRAME } else { 16 << 20 }, first.message_size as usize);
            ensure!(size > 0 && size <= max, "request size limit");
            let permit = net.inbound[lane as usize].clone().try_acquire_many_owned(first.message_size.max(256)).context("RPC byte budget")?;
            let (vol, auth, call): (Option<Id>, Option<i64>, Call) =
                recv(&mut input, h.clone(), Some(first), size, sha, false).await?;
            ensure!(vol.as_ref() == net.local_volume.get() && lane == Lane::of(&call), "invalid volume or lane");
            let scan = match &call {
                Call::Scan { spec, .. } | Call::ScanVector { spec, .. } => match spec {
                    wire::Scan::Window { .. } => Some(true),
                    wire::Scan::Raw { .. } => Some(false),
                    _ => None,
                },
                _ => None,
            };
            let reply = match call {
                Call::Publish(op) => {
                    ensure!(from == Role::Admin, "admin cert required");
                    state.handle(op).await?
                }
                Call::BackupBarrier(op) => {
                    state.authorize(&h.layout, from, None)?;
                    ensure!(matches!(from, Role::Backup | Role::Admin), "backup identity required");
                    state.backup_barrier(op, &net.metrics).await?
                }
                call => {
                    let _active = net.admit(from == Role::Admin).await?;
                    state.authorize(&h.layout, from, Some(&call))?;
                    if vol.is_some() && matches!(from, Role::Insert | Role::Select) {
                        let (sampled, not_after) = (Instant::now(), auth.unwrap_or_default());
                        let ceil = super::client::AUTHORITY_TTL.as_millis() as u64;
                        let left = not_after.saturating_sub(super::wall_ms());
                        ensure!(left <= (ceil + net.cfg.resources.max_clock_skew_ms) as i64, "invalid authority");
                        if left > 0 {
                            let until = sampled + Duration::from_millis((left as u64).min(ceil));
                            net.witness(Authority { until, not_after_ms: not_after });
                        } else {
                            ensure!(is_free(&call), "expired gateway authority");
                        }
                    }
                    self.handler.dispatch(&peer, from, call, until, permit).await?
                }
            };
            let pre = sha || matches!(
                &reply,
                Reply::Rows(r) | Reply::VectorRows { result: r, .. } if r.rows.iter().any(|row| row.column_points > 0)
            );
            let out = wire::encode(&reply)?;
            ensure!(out.len() <= MAX_RPC, "response size limit");
            let allowance = matches!(reply, Reply::Rows(_) | Reply::Folded(..) | Reply::VectorRows { .. })
                .then(|| net.outgoing_rows.clone().try_acquire_many_owned(out.len() as u32).context("scan byte budget"))
                .transpose()?;
            Ok::<_, anyhow::Error>((out, scan, pre, allowance))
        })
        .await;
        let (response, scan, pre, allowance) = rpc_status(work, "RPC deadline", true)?;
        let out =
            frames(h.reverse(), response, net.metrics.clone(), scan, sha, pre).map(move |f| {
                let _h = &allowance;
                Ok(f)
            });
        Ok(Response::new(Box::pin(tokio_stream::iter(out))))
    }

    async fn credit_stream(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        let (peer, from, mut input, first, h, state) = self.accept(req, true).await?;
        let net = self.network.clone();
        let setup = tokio::time::timeout(Duration::from_secs(3), async {
            let _adm = net.admit(false).await?;
            state.authorize(&h.layout, from, None)?;
            let (vol, tickets): (Id, Vec<Ticket>) =
                recv(&mut input, h.clone(), Some(first), FRAME, false, true).await?;
            let ok = net.local_volume.get() == Some(&vol)
                && tickets.len() <= net.cfg.shard_count as usize;
            ensure!(ok, "invalid meter target");
            let (tx, charges) = mpsc::channel(8);
            self.handler.meter(hash_id(&peer), &tickets, tx)?;
            Ok::<_, anyhow::Error>((
                charges,
                packet(&net, h.clone().reverse(), wire::encode(&vol)?)?,
            ))
        })
        .await;
        let (mut charges, ready) = rpc_status(setup, "credit timeout", false)?;
        let (out, rx) = mpsc::channel(1);
        let (send, until) = (
            out.clone(),
            Instant::now() + Duration::from_millis(h.millis),
        );
        let run = async move {
            send.send(Ok(ready)).await?;
            let (queued, mut pending) = mpsc::channel(PIPELINE);
            let write = async {
                for seq in 1u64.. {
                    let Some((id, used, ans)) = charges.recv().await else {
                        break;
                    };
                    queued.send((seq, ans)).await?;
                    send.send(Ok(packet(
                        &net,
                        h.clone().reverse(),
                        wire::encode(&(seq, id, used))?,
                    )?))
                    .await?;
                }
                drop(queued);
                Ok::<_, anyhow::Error>(())
            };
            let read = async {
                while let Some((seq, ans)) = pending.recv().await {
                    let (n, allow): (u64, bool) =
                        recv(&mut input, h.clone(), None, 64, false, true).await?;
                    ensure!(seq == n, "wrong ack");
                    let _ = ans.send(allow);
                }
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(write, read)?;
            Ok::<_, anyhow::Error>(())
        };
        tokio::spawn(async move {
            tokio::select! { _ = out.closed() => {}, _ = timeout_at(until, run) => {} }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tonic::async_trait]
impl Mesh for EndpointService {
    type MeterStream = Output;
    type ExchangeStream = Output;
    type IngestStream = Output;
    type TransferStream = Output;
    async fn meter(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        self.credit_stream(req).await
    }
    async fn exchange(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        self.request(Lane::Data, req).await
    }
    async fn ingest(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        self.request(Lane::Ingest, req).await
    }
    async fn transfer(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        self.request(Lane::Transfer, req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    impl Network {
        pub(crate) fn for_test(cfg: Arc<Deployment>, id: String) -> Result<Arc<Self>> {
            let lim = cfg.resources.max_ingest_mib << 20;
            let keys = Keys {
                ca: Certificate::from_pem([]),
                me: Identity::from_pem([], []),
                peers: BTreeMap::new(),
            };
            Ok(Arc::new(Self {
                publication: Default::default(),
                authority: Default::default(),
                gateway: true,
                clock: Arc::new(Clock::new(cfg.resources.max_clock_skew_ms)),
                local_volume: Default::default(),
                catalog: Arc::new(super::super::manifest::Catalog::local(&cfg)?),
                inbound: [lim, lim, 8 << 20].map(|n| Arc::new(Semaphore::new(n))),
                outgoing_rows: Arc::new(Semaphore::new(MAX_RPC)),
                layout: Bytes::copy_from_slice(&cfg.digest),
                cfg,
                id,
                keys,
                peers: parking_lot::RwLock::new(BTreeMap::new()),
                metrics: Default::default(),
            }))
        }
    }
    #[test]
    fn majority_witness_expires_on_suspend_or_clock_rollback() {
        let start = Instant::now();
        let vote = Authority {
            until: start + Duration::from_secs(4),
            not_after_ms: 14_000,
        };
        let first = start + Duration::from_secs(1);
        assert_eq!(vote.expiry(11_000, first), Some(14_000));
        assert_eq!(vote.expiry(13_500, first), Some(14_000));
        assert_eq!(vote.expiry(14_000, first), None);
        assert_eq!(vote.expiry(9_000, first), Some(12_000));
        assert_eq!(vote.expiry(9_000, vote.until), None);
    }
    fn decoder() -> Decoder {
        Decoder::new(
            Header {
                cluster: "alpha".into(),
                sender: "a".into(),
                target: "b".into(),
                layout: Bytes::from_static(b"L"),
                id: Bytes::from_static(b"123456789abcdefg"),
                millis: 400,
            },
            MAX_RPC,
            true,
        )
    }
    #[test]
    fn stream_requires_complete_ordered_matching_frames() {
        let bytes = vec![37; BLOCK + 1];
        let fs: Vec<_> = frames(
            decoder().h,
            bytes.clone(),
            Arc::default(),
            None,
            true,
            false,
        )
        .collect();
        let mut d = decoder();
        assert!(d.push(fs[1].clone()).is_err());
        d.push(fs[0].clone()).unwrap();
        assert!(d.finish().is_err());
        for kind in 0..5 {
            let mut d = decoder();
            d.push(fs[0].clone()).unwrap();
            let mut last = fs[1].clone();
            match kind {
                0 => last.checksum ^= 1,
                1 => last.cluster = "other".into(),
                2 => last.sha256 = Bytes::new(),
                3 => last.message_size -= 1,
                _ => last.request_id = Bytes::new(),
            }
            assert!(d.push(last).is_err());
        }
        let mut d = decoder();
        for f in fs {
            d.push(f).unwrap()
        }
        assert_eq!(d.finish().unwrap(), bytes);
    }
    #[test]
    fn decoder_rejects_malformed_oom_lz4_crc_and_trailing_frames() {
        let h = decoder().h;
        let mk = |ms, rs, data: Bytes, crc, last, sha: Bytes, comp| Frame {
            version: VERSION,
            cluster: h.cluster.clone(),
            layout: h.layout.clone(),
            sender: h.sender.clone(),
            target: h.target.clone(),
            request_id: h.id.clone(),
            remaining_ms: h.millis,
            sent_ms: 1,
            message_size: ms,
            sequence: 0,
            raw_size: rs,
            data,
            checksum: crc,
            last,
            sha256: sha,
            compressed: comp,
        };
        assert!(
            decoder()
                .push(mk(
                    MAX_RPC as u32,
                    16,
                    Bytes::from_static(&[0; 16]),
                    crc32fast::hash(&[0; 16]),
                    false,
                    Bytes::new(),
                    false
                ))
                .is_err()
        );
        let mut d = decoder();
        let blk = vec![0xAB; BLOCK];
        d.push(mk(
            MAX_RPC as u32,
            BLOCK as u32,
            Bytes::from(blk.clone()),
            crc32fast::hash(&blk),
            false,
            Bytes::new(),
            false,
        ))
        .unwrap();
        assert!(d.finish().is_err());
        assert!(
            decoder()
                .push(mk(
                    2048,
                    2048,
                    Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 1]),
                    0,
                    true,
                    Bytes::from(vec![0; 32]),
                    true
                ))
                .is_err()
        );
        let payload: Vec<u8> = (0..(BLOCK + 123))
            .map(|i| ((i * 31) ^ (i >> 3)) as u8)
            .collect();
        let cf: Vec<_> = frames(
            h.clone(),
            payload.clone(),
            Arc::default(),
            Some(true),
            false,
            false,
        )
        .collect();
        assert_eq!(cf.len(), 2);
        let mut d = Decoder::new(h.clone(), MAX_RPC, false);
        for f in &cf {
            d.push(f.clone()).unwrap();
        }
        assert!(d.push(cf[1].clone()).is_err());
        assert_eq!(d.finish().unwrap(), payload);
        let mut d = Decoder::new(h.clone(), MAX_RPC, false);
        d.push(cf[0].clone()).unwrap();
        let mut bad = cf[1].clone();
        let mut dig = bad.sha256.to_vec();
        dig[0] ^= 0xFF;
        bad.sha256 = Bytes::from(dig);
        assert!(d.push(bad).is_err());
        let mut z = cf[0].clone();
        z.remaining_ms = 0;
        assert!(!h.valid(&z));
        z.remaining_ms = 120_001;
        assert!(!h.valid(&z));
    }
    #[test]
    fn clock_rejects_zero_and_skewed_peers_and_anchors_healthy_peer() {
        let clock = Clock::new(2_000);
        assert!(!clock.valid() && !clock.sample(0) && !clock.valid());
        let now = super::super::wall_ms();
        assert!(!clock.sample(now + 10_000) && !clock.valid());
        assert!(clock.sample(now) && clock.valid());
        assert!(!clock.sample(now - 10_000) && clock.valid());
    }
}

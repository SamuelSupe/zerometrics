use super::wire::sha256;
use super::{
    config::{Deployment, FRAME, MAX_RPC, NodeId, valid_id},
    wire::{self, Call, Digest, Id, Reply},
};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures_util::Stream;
use std::{
    collections::BTreeMap,
    fs,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout_at},
};
use tonic::{
    Request, Response, Status, Streaming,
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
};

mod protocol {
    tonic::include_proto!("zerometrics.cluster.v1");
}
mod frame;
pub(super) mod meter;
use frame::{BLOCK, Decoder, Header, frames, receive};
use protocol::{
    Frame,
    mesh_client::MeshClient,
    mesh_server::{Mesh, MeshServer},
};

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
        "identity is not in the configured client list"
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

pub(super) fn preflight(cfg: &Deployment, id: &str) -> Result<()> {
    let keys = credentials(cfg, id)?;
    Server::builder().tls_config(
        ServerTlsConfig::new()
            .identity(keys.me)
            .client_ca_root(keys.ca),
    )?;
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
        for name in cfg.transport.clients.iter() {
            role(cfg, name)?;
            let path = dir.join(format!("{name}.crt"));
            let data = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
            let der = rustls_pemfile::certs(&mut data.as_slice())
                .next()
                .context("missing TLS peer certificate")??;
            ensure!(
                peers.insert(sha256(der.as_ref()), name.clone()).is_none(),
                "two cluster identities share one certificate"
            );
        }
    }
    Ok(Keys { ca, me, peers })
}
#[derive(Default)]
pub struct Metrics {
    pub bytes: AtomicU64,
    pub raw_bytes: AtomicU64,
    pub window_bytes: AtomicU64,
    pub window_input_rows: AtomicU64,
    pub window_folds: AtomicU64,
    pub label_hits: AtomicU64,
    pub label_misses: AtomicU64,
    pub label_bytes_saved: AtomicU64,
    pub failures: AtomicU64,
    pub calls: AtomicU64,
    pub snapshot_bytes: AtomicU64,
    pub repair_inventory_bytes: AtomicU64,
    pub repair_staged_bytes: AtomicU64,
    pub incomplete: AtomicU64,
    pub open_retries: AtomicU64,
    pub handoff_sent: AtomicU64,
    pub handoff_received: AtomicU64,
    pub handoff_committed: AtomicU64,
    pub handoff_retired: AtomicU64,
    pub degraded_reads: AtomicU64,
    pub retired_scans: AtomicU64,
    pub fanout: AtomicU64,
    pub fallbacks: AtomicU64,
    pub pushdowns: AtomicU64,
    pub journal_bytes: AtomicU64,
    pub journal_buffered: AtomicU64,
    pub journal_flushed: AtomicU64,
    pub journal_pending: AtomicU64,
    pub journal_pending_bytes: AtomicU64,
    pub journal_pending_since: AtomicU64,
    pub async_accepted: AtomicU64,
    pub async_applied: AtomicU64,
    pub async_failed: AtomicU64,
    pub async_pending: AtomicU64,
    pub async_requests: AtomicU64,
    pub async_pending_requests: AtomicU64,
    pub async_failed_requests: AtomicU64,
    pub journal_retiring_slots: AtomicU64,
    pub journal_entries: AtomicU64,
    pub journal_append_ns: AtomicU64,
    pub journal_fdatasync_ns: AtomicU64,
    pub journal_fdatasync: crate::storage::SyncBuckets,
    pub checkpoint_wait_ns: AtomicU64,
    pub checkpoint_waits: AtomicU64,
    pub window_wait_ns: AtomicU64,
    pub window_waits: AtomicU64,
    pub cold_window_scans: AtomicU64,
    pub commit_ns: AtomicU64,
    pub commits: AtomicU64,
    pub rollups_blocked: AtomicU64,
}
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

/// Retention must never be driven by a fresh, uncorroborated wall clock.
/// An authenticated RPC anchors the local wall time to a monotonic timer.
/// A delayed or skewed peer cannot replace an already healthy anchor.
pub(super) struct Clock {
    start: std::time::Instant,
    base: std::sync::atomic::AtomicI64,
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
        let offset = now.saturating_sub(self.elapsed());
        if self.base.load(Relaxed).abs_diff(offset) > self.tolerance / 2 {
            self.base.store(offset, Relaxed);
        }
        true
    }
    pub(super) fn valid(&self) -> bool {
        let base = self.base.load(Relaxed);
        base != 0
            && super::wall_ms().abs_diff(base.saturating_add(self.elapsed())) <= self.tolerance
    }
}

// A suspended VM can stop advancing Instant while a publisher on another
// machine completes the cutover. Neither clock may extend a previous vote.
#[derive(Clone, Copy)]
pub(super) struct Authority {
    until: Instant,
    not_after_ms: i64,
}

impl Authority {
    pub(super) fn start() -> Self {
        let ttl = super::client::AUTHORITY_TTL;
        let not_after_ms = super::wall_ms().saturating_add(ttl.as_millis() as i64);
        Self {
            until: Instant::now() + ttl,
            not_after_ms,
        }
    }

    fn expiry(self, wall: i64, now: Instant) -> Option<i64> {
        let left = self.until.checked_duration_since(now)?.as_millis() as i64;
        let end = self.not_after_ms.min(wall.saturating_add(left));
        (end > wall).then_some(end)
    }
}

pub struct Network {
    pub(super) publication: std::sync::OnceLock<Arc<super::publication::Local>>,
    pub(super) clock: Arc<Clock>,
    authority: parking_lot::RwLock<Option<Authority>>,
    gateway: bool,
    pub cfg: Arc<Deployment>,
    pub(super) local_volume: std::sync::OnceLock<Id>,
    pub catalog: Arc<super::manifest::Catalog>,
    pub id: String,
    keys: Keys,
    layout: Bytes,
    peers: parking_lot::RwLock<BTreeMap<NodeId, [Channel; 3]>>,
    pub metrics: Arc<Metrics>,
    inbound: [Arc<Semaphore>; 3],
    outgoing_rows: Arc<Semaphore>,
}
#[derive(Debug, thiserror::Error)]
#[error("cluster RPC deadline")]
pub(super) struct Deadline;

impl Network {
    pub(super) fn witnessed(&self) -> bool {
        self.current_expiry().is_some()
    }
    fn current_expiry(&self) -> Option<i64> {
        self.authority
            .read()
            .and_then(|a| a.expiry(super::wall_ms(), Instant::now()))
    }
    pub(super) fn witness(&self, observation: Authority) {
        let mut observed = self.authority.write();
        let wall = super::wall_ms();
        let now = Instant::now();
        if observation.expiry(wall, now) > observed.and_then(|a| a.expiry(wall, now)) {
            *observed = Some(observation);
        }
    }
    // A local health probe alone is not proof of the deployed generation.
    // Carry the remaining lifetime of the gateway's majority observation on
    // its existing mTLS connection. A storage never dials its peers.
    fn authority_expiry(&self, call: &Call) -> Result<Option<i64>> {
        if !self.gateway {
            return Ok(None);
        }
        let expiry = self.current_expiry();
        ensure!(
            expiry.is_some() || matches!(call, Call::Status | Call::CloseRead { .. }),
            "gateway no longer has a storage majority"
        );
        Ok(expiry)
    }
    fn channels(keys: &Keys, member: &str, address: &str) -> Result<[Channel; 3]> {
        let tls = ClientTlsConfig::new()
            .domain_name(member)
            .ca_certificate(keys.ca.clone())
            .identity(keys.me.clone());
        let endpoint = Endpoint::from_shared(format!("https://{}", address))?
            .tls_config(tls)?
            .connect_timeout(Duration::from_secs(2))
            .tcp_nodelay(true)
            .initial_connection_window_size(8 << 20)
            .initial_stream_window_size(2 << 20);
        Ok(std::array::from_fn(|_| endpoint.connect_lazy()))
    }
    pub(super) fn rediscover(&self, member: &super::config::Node, address: &str) -> Result<()> {
        ensure!(
            self.cfg.named(&self.id).is_err() && self.peers.read().contains_key(&member.number()),
            "unknown discovery identity"
        );
        let channels = Self::channels(&self.keys, &member.id, address)?;
        self.peers.write().insert(member.number(), channels);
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
        let keys = credentials(&cfg, &id)?;
        let mut peers = BTreeMap::new();
        let sender = role(&cfg, &id)?;
        for member in cfg
            .endpoints()
            .filter(|m| !matches!(sender, Role::Storage(_)) && m.id != id)
        {
            peers.insert(
                member.number(),
                Self::channels(&keys, &member.id, &member.rpc)?,
            );
        }
        if matches!(sender, Role::Select | Role::Admin | Role::Backup) {
            for (name, address) in &cfg.transport.management {
                if name != &id {
                    peers.insert(
                        xxhash_rust::xxh3::xxh3_64(name.as_bytes()),
                        Self::channels(&keys, name, address)?,
                    );
                }
            }
        }
        let limit = cfg.resources.max_ingest_mib << 20;
        // Reserve ingest and transfer capacity independently from client
        // traffic. A cancelled send keeps its bytes charged until dequeue.
        let inbound = [limit, limit, 8 << 20].map(|n| Arc::new(Semaphore::new(n)));
        let outgoing_rows = Arc::new(Semaphore::new(
            MAX_RPC.max(cfg.resources.working_set_mib << 20),
        ));
        let network = Arc::new(Self {
            publication: Default::default(),
            authority: Default::default(),
            gateway: matches!(sender, Role::Insert | Role::Select),
            clock: Arc::new(Clock::new(cfg.resources.max_clock_skew_ms)),
            local_volume: Default::default(),
            catalog: Arc::new(super::manifest::Catalog::local(&cfg)?),
            inbound,
            outgoing_rows,
            layout: Bytes::copy_from_slice(&cfg.digest),
            cfg,
            id,
            keys,
            peers: parking_lot::RwLock::new(peers),
            metrics,
        });
        if !matches!(sender, Role::Storage(_)) {
            super::discovery::follow(&network);
        }
        Ok(network)
    }
    pub async fn call(&self, to: NodeId, call: &Call, until: Instant) -> Result<Reply> {
        ensure!(
            self.cfg.current() || matches!(call, Call::Publish(_)),
            "configuration expired"
        );
        self.metrics.calls.fetch_add(1, Relaxed);
        let result = timeout_at(until, self.call_inner(to, call, until))
            .await
            .unwrap_or_else(|_| Err(Deadline.into()));
        if result.is_err() {
            self.metrics.failures.fetch_add(1, Relaxed);
        }
        result
    }
    async fn call_inner(&self, to: NodeId, call: &Call, until: Instant) -> Result<Reply> {
        #[cfg(feature = "fault-injection")]
        if let Some(dir) = std::env::var_os("ZM_TEST_LINKS") {
            let name = format!("{}--{}", self.id, self.cfg.destination(to)?);
            let base = std::path::Path::new(&dir);
            ensure!(!base.join(&name).exists(), "test link unavailable");
            if matches!(
                call,
                Call::Scan {
                    spec: wire::Scan::Window { .. },
                    ..
                }
            ) && base.join(format!("{name}-delay-window")).exists()
            {
                tokio::time::sleep(Duration::from_millis(180)).await;
            }
            if matches!(call, Call::Scan { .. })
                && (base.join(format!("{name}-pause-scan")).exists()
                    || std::fs::remove_file(base.join(format!("{name}-pause-first-scan"))).is_ok())
            {
                std::fs::write(base.join(format!("{name}-scanning")), b"")?;
                tokio::time::sleep_until(until).await;
            }
        }
        let lane = Lane::of(call);
        let ttl = until
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(120));
        ensure!(!ttl.is_zero(), "cluster RPC expired");
        let header = Header {
            cluster: self.cfg.cluster_id.clone(),
            layout: self.layout.clone(),
            sender: self.id.clone(),
            target: self.cfg.destination(to)?.to_owned(),
            id: Bytes::copy_from_slice(&Id::new().bytes()),
            millis: ttl.as_millis().max(1) as u64,
        };
        let channel = self
            .peers
            .read()
            .get(&to)
            .context("unknown RPC destination")?[lane as usize]
            .clone();
        let mut client = MeshClient::new(channel)
            .max_decoding_message_size(FRAME)
            .max_encoding_message_size(FRAME);
        let volume = self.catalog.volumes.get(&to).copied();
        let body = wire::encode(&(volume, self.authority_expiry(call)?, call))?;
        ensure!(body.len() <= MAX_RPC, "request size limit");
        let full_sha256 = lane == Lane::Transfer;
        let precompressed = lane == Lane::Transfer || matches!(call, Call::WriteBatch(_));
        let mut request = Request::new(tokio_stream::iter(frames(
            header.clone(),
            body,
            self.metrics.clone(),
            None,
            full_sha256,
            precompressed,
        )));
        request.set_timeout(ttl);
        let response = match lane {
            Lane::Data => client.exchange(request).await?,
            Lane::Ingest => client.ingest(request).await?,
            Lane::Transfer => client.transfer(request).await?,
        };
        let bytes = receive(
            response.into_inner(),
            header.reverse(),
            None,
            MAX_RPC,
            full_sha256,
        )
        .await?;
        #[cfg(feature = "fault-injection")]
        if matches!(call, Call::PutMetadata { .. })
            && let Some(dir) = std::env::var_os("ZM_TEST_LINKS")
            && fs::remove_file(std::path::Path::new(&dir).join(format!(
                "{}--{}-drop-metadata-ack",
                self.id,
                self.cfg.destination(to)?
            )))
            .is_ok()
        {
            bail!("test lost metadata acknowledgement");
        }
        wire::decode(&bytes)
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
            .context("invalid listen address")?;
        let server = EndpointService {
            network: self,
            handler,
        };
        Server::builder()
            .tls_config(tls)?
            .initial_connection_window_size(8 << 20)
            .initial_stream_window_size(2 << 20)
            .add_service(
                MeshServer::new(server)
                    .max_decoding_message_size(FRAME)
                    .max_encoding_message_size(FRAME),
            )
            .serve_with_shutdown(addr, shutdown)
            .await?;
        Ok(())
    }
}

#[tonic::async_trait]
pub trait Handler: Send + Sync + 'static {
    fn meter(&self, _issuer: u64, _tickets: &[wire::Ticket], _tx: meter::Charges) -> Result<()> {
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

impl EndpointService {
    fn identity(
        &self,
        request: &Request<Streaming<Frame>>,
    ) -> std::result::Result<(&str, Role), Status> {
        let net = &self.network;
        let chain = request
            .peer_certs()
            .ok_or_else(|| Status::unauthenticated("client certificate required"))?;
        let der = chain
            .first()
            .ok_or_else(|| Status::unauthenticated("empty peer identity"))?;
        let hash: Digest = sha256(der.as_ref());
        let peer = net
            .keys
            .peers
            .get(&hash)
            .ok_or_else(|| Status::permission_denied("unknown cluster identity"))?;
        let from = role(&net.cfg, peer).map_err(|_| Status::permission_denied("unknown role"))?;
        Ok((peer, from))
    }
    async fn request(&self, lane: Lane, request: Request<Streaming<Frame>>) -> ServiceResult {
        let net = &self.network;
        let (peer, from) = self.identity(&request)?;
        let mut input = request.into_inner();
        let started = Instant::now();
        let first = tokio::time::timeout(Duration::from_secs(3), input.message())
            .await
            .map_err(|_| Status::deadline_exceeded("idle RPC"))??
            .ok_or_else(|| Status::invalid_argument("no frames"))?;
        let state = net
            .publication
            .get()
            .ok_or_else(|| Status::unavailable("server not initialized"))?;
        if !state.known(&first.layout) {
            return Err(Status::failed_precondition(
                "unauthorized routing generation",
            ));
        }
        let h = Header {
            cluster: net.cfg.cluster_id.clone(),
            layout: first.layout.clone(),
            sender: peer.to_owned(),
            target: net.id.clone(),
            id: first.request_id.clone(),
            millis: first.remaining_ms,
        };
        if !h.valid(&first) {
            return Err(Status::failed_precondition(
                "incompatible cluster, version or identity",
            ));
        }
        if !net.clock.sample(first.sent_ms) {
            return Err(Status::failed_precondition(
                "RPC clock skew or delayed first frame",
            ));
        }
        let until = started + Duration::from_millis(h.millis);
        let full_sha256 = lane == Lane::Transfer;
        let (response, scan, precompressed, allowance) = timeout_at(until, async {
            let max = if lane == Lane::Transfer {
                FRAME
            } else {
                16 * 1024 * 1024
            };
            let size = first.message_size as usize;
            ensure!(size > 0 && size <= max, "request size limit");
            let permit = net.inbound[lane as usize]
                .clone()
                .try_acquire_many_owned(first.message_size.max(256))
                .context("RPC byte budget exhausted")?;
            let data = receive(input, h.clone(), Some(first), size, full_sha256).await?;
            let (volume, authority, call): (Option<Id>, Option<i64>, Call) = wire::decode(&data)?;
            {
                ensure!(
                    volume.as_ref() == net.local_volume.get(),
                    "unregistered storage volume"
                );
            }
            ensure!(lane == Lane::of(&call), "invalid RPC method");
            drop(data);
            let scan = match &call {
                Call::Scan {
                    spec: wire::Scan::Window { .. },
                    ..
                } => Some(true),
                Call::Scan {
                    spec: wire::Scan::Raw { .. },
                    ..
                } => Some(false),
                _ => None,
            };
            let reply = if let Call::Publish(operation) = call {
                ensure!(
                    from == Role::Admin,
                    "configuration publication requires an admin certificate"
                );
                net.publication
                    .get()
                    .context("not a deployment participant")?
                    .handle(operation)
                    .await?
            } else if let Call::BackupBarrier(op) = call {
                state.authorize(&h.layout, from, None)?;
                ensure!(
                    matches!(from, Role::Backup | Role::Admin),
                    "backup identity required"
                );
                net.publication
                    .get()
                    .context("not a local gateway")?
                    .backup_barrier(op, &net.metrics)
                    .await?
            } else {
                let _active = net.admit(from == Role::Admin).await?;
                state.authorize(&h.layout, from, Some(&call))?;
                if volume.is_some() && matches!(from, Role::Insert | Role::Select) {
                    let sampled = Instant::now();
                    let not_after_ms = authority.unwrap_or_default();
                    let left = not_after_ms.saturating_sub(super::wall_ms());
                    let ceiling = super::client::AUTHORITY_TTL.as_millis() as u64;
                    ensure!(
                        left <= (ceiling + net.cfg.resources.max_clock_skew_ms) as i64,
                        "invalid gateway authority"
                    );
                    if left > 0 {
                        net.witness(Authority {
                            until: sampled + Duration::from_millis((left as u64).min(ceiling)),
                            not_after_ms,
                        });
                    } else {
                        ensure!(
                            matches!(call, Call::Status | Call::CloseRead { .. }),
                            "missing or expired gateway authority"
                        );
                    }
                }
                self.handler
                    .dispatch(peer, from, call, until, permit)
                    .await?
            };
            let precompressed = full_sha256
                || matches!(&reply, Reply::Rows(r) if r.rows.iter().any(|row| row.column_points > 0));
            let out = wire::encode(&reply)?;
            ensure!(out.len() <= MAX_RPC, "response size limit");
            let allowance = if matches!(reply, Reply::Rows(_) | Reply::Folded(..)) {
                Some(
                    net.outgoing_rows
                        .clone()
                        .try_acquire_many_owned(out.len() as u32)
                        .context("scan response byte budget exhausted")?,
                )
            } else {
                None
            };
            Ok::<_, anyhow::Error>((out, scan, precompressed, allowance))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("RPC deadline"))?
        .map_err(|e| Status::unavailable(format!("{e:#}")))?;
        let out = frames(
            h.reverse(),
            response,
            net.metrics.clone(),
            scan,
            full_sha256,
            precompressed,
        )
        .map(move |f| {
            let _held = &allowance;
            Ok(f)
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(out))))
    }
}

#[tonic::async_trait]
impl Mesh for EndpointService {
    type MeterStream = Output;
    async fn meter(&self, req: Request<Streaming<Frame>>) -> ServiceResult {
        self.credit_stream(req).await
    }
    type ExchangeStream = Output;
    type IngestStream = Output;
    type TransferStream = Output;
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
        let frames: Vec<_> = frames(
            decoder().h,
            bytes.clone(),
            Arc::default(),
            None,
            true,
            false,
        )
        .collect();
        let mut d = decoder();
        assert!(d.push(frames[1].clone()).is_err());
        d.push(frames[0].clone()).unwrap();
        assert!(d.finish().is_err());
        for kind in 0..5 {
            let mut d = decoder();
            d.push(frames[0].clone()).unwrap();
            let mut last = frames[1].clone();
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
        for f in frames {
            d.push(f).unwrap()
        }
        assert_eq!(d.finish().unwrap(), bytes);
    }

    #[test]
    fn decoder_rejects_malformed_oom_lz4_crc_and_trailing_frames() {
        let base_h = decoder().h;
        // 1) Forged single frame advertising MAX_RPC (300 MiB) must not OOM before rejecting.
        let mut d = decoder();
        let forged = Frame {
            version: super::super::config::VERSION,
            cluster: base_h.cluster.clone(),
            layout: base_h.layout.clone(),
            sender: base_h.sender.clone(),
            target: base_h.target.clone(),
            request_id: base_h.id.clone(),
            remaining_ms: base_h.millis,
            sent_ms: 1,
            message_size: MAX_RPC as u32,
            sequence: 0,
            raw_size: 16,
            data: Bytes::from_static(&[0u8; 16]),
            checksum: crc32fast::hash(&[0u8; 16]),
            last: false,
            sha256: Bytes::new(),
            compressed: false,
        };
        // Non-last frame with raw_size < BLOCK is rejected immediately.
        assert!(d.push(forged).is_err());

        // Non-last frame with full BLOCK advertising MAX_RPC succeeds for frame 0 (capped reserve)
        // and rejects on finish() without allocating MAX_RPC.
        let mut d = decoder();
        let block = vec![0xAB; BLOCK];
        let huge_first = Frame {
            version: super::super::config::VERSION,
            cluster: base_h.cluster.clone(),
            layout: base_h.layout.clone(),
            sender: base_h.sender.clone(),
            target: base_h.target.clone(),
            request_id: base_h.id.clone(),
            remaining_ms: base_h.millis,
            sent_ms: 1,
            message_size: MAX_RPC as u32,
            sequence: 0,
            raw_size: BLOCK as u32,
            data: Bytes::from(block.clone()),
            checksum: crc32fast::hash(&block),
            last: false,
            sha256: Bytes::new(),
            compressed: false,
        };
        d.push(huge_first).unwrap();
        assert!(d.finish().is_err());

        // 2) Corrupt LZ4 compressed frame is rejected cleanly.
        let mut d = decoder();
        let bad_lz4 = Frame {
            version: super::super::config::VERSION,
            cluster: base_h.cluster.clone(),
            layout: base_h.layout.clone(),
            sender: base_h.sender.clone(),
            target: base_h.target.clone(),
            request_id: base_h.id.clone(),
            remaining_ms: base_h.millis,
            sent_ms: 1,
            message_size: 2048,
            sequence: 0,
            raw_size: 2048,
            data: Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x01]),
            checksum: 0,
            last: true,
            sha256: Bytes::from(vec![0u8; 32]),
            compressed: true,
        };
        assert!(d.push(bad_lz4).is_err());

        // 3) CRC32 terminal mode (require_sha256 = false): valid, corrupt CRC, and extra trailing frame.
        let payload: Vec<u8> = (0..(BLOCK + 123))
            .map(|i| ((i * 31) ^ (i >> 3)) as u8)
            .collect();
        let crc_frames: Vec<_> = frames(
            base_h.clone(),
            payload.clone(),
            Arc::default(),
            Some(true),
            false,
            false,
        )
        .collect();
        assert_eq!(crc_frames.len(), 2);
        let mut d = Decoder::new(base_h.clone(), MAX_RPC, false);
        for f in &crc_frames {
            d.push(f.clone()).unwrap();
        }
        // Extra frame after terminal frame must fail.
        assert!(d.push(crc_frames[1].clone()).is_err());
        assert_eq!(d.finish().unwrap(), payload);

        // Corrupt 4-byte CRC terminal digest must fail.
        let mut d = Decoder::new(base_h.clone(), MAX_RPC, false);
        d.push(crc_frames[0].clone()).unwrap();
        let mut bad_crc = crc_frames[1].clone();
        let mut digest = bad_crc.sha256.to_vec();
        digest[0] ^= 0xFF;
        bad_crc.sha256 = Bytes::from(digest);
        assert!(d.push(bad_crc).is_err());

        // 4) Invalid remaining_ms (0 or > 120_000) rejected by Header::valid.
        let mut zero_ttl = crc_frames[0].clone();
        zero_ttl.remaining_ms = 0;
        assert!(!base_h.valid(&zero_ttl));
        let mut huge_ttl = crc_frames[0].clone();
        huge_ttl.remaining_ms = 120_001;
        assert!(!base_h.valid(&huge_ttl));
    }

    #[test]
    fn clock_rejects_zero_and_skewed_peers_and_anchors_healthy_peer() {
        let clock = Clock::new(2_000);
        assert!(!clock.valid());
        assert!(!clock.sample(0));
        assert!(!clock.valid());
        let now = super::super::wall_ms();
        assert!(!clock.sample(now + 10_000));
        assert!(!clock.valid());
        assert!(clock.sample(now));
        assert!(clock.valid());
        // A later skewed peer must not break an already healthy anchor.
        assert!(!clock.sample(now - 10_000));
        assert!(clock.valid());
    }
}

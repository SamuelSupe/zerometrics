//! Dynamic member discovery and live peer registry for cluster autoscale and diagnostics.
use super::{
    config::{Deployment, NodeId, host_key},
    ring::Loads,
    rpc::Network,
    wire::{Call, Reply},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{
    future::join_all,
    stream::{self, StreamExt},
};
use hickory_resolver::{Resolver, proto::rr::RData};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{Ipv6Addr, SocketAddr},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};

pub const DEFAULT_POLL_INTERVAL_MS: u64 = 5_000;
pub const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
/// Hard upper bound on peers stored in [`PeerRegistry`] to prevent peer-flood OOM.
pub const MAX_PEERS: usize = 4_096;
/// Hard upper bound on bytes read from a single HTTP/TCP seed probe response (64 KiB).
pub const MAX_PROBE_RESPONSE_BYTES: usize = 64 * 1024;
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const DNS_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_DNS_SRV_TARGETS: usize = 256;
const MAX_ENDPOINT_LEN: usize = 512;
const MAX_PEER_ID_LEN: usize = 128;
const MAX_PROBE_CONCURRENCY: usize = 64;

pub(crate) fn now_ms_u64() -> u64 {
    super::wall_ms().max(0) as u64
}

fn default_poll_interval_ms() -> u64 {
    DEFAULT_POLL_INTERVAL_MS
}

fn default_lease_ttl_ms() -> u64 {
    DEFAULT_LEASE_TTL_MS
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryMode {
    #[default]
    Static,
    Seeds,
    DnsSrv,
}

impl DiscoveryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Static => "static",
            Self::Seeds => "seeds",
            Self::DnsSrv => "dns_srv",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiscoveryConfig {
    pub mode: DiscoveryMode,
    pub seeds: Vec<String>,
    pub dns_service: Option<String>,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            mode: DiscoveryMode::Static,
            seeds: Vec::new(),
            dns_service: None,
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
        }
    }
}

impl DiscoveryConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (100..=3_600_000).contains(&self.poll_interval_ms),
            "discovery.poll_interval_ms must be between 100 and 3600000"
        );
        ensure!(
            (500..=86_400_000).contains(&self.lease_ttl_ms)
                && self.lease_ttl_ms >= self.poll_interval_ms,
            "discovery.lease_ttl_ms must be >= poll_interval_ms and within 500..=86400000"
        );
        ensure!(
            self.seeds.len() <= MAX_PEERS,
            "discovery.seeds must not exceed {MAX_PEERS} entries"
        );
        for seed in &self.seeds {
            validate_seed_endpoint(seed)
                .with_context(|| format!("invalid discovery seed endpoint {seed:?}"))?;
        }
        if let Some(raw_svc) = &self.dns_service {
            ensure!(
                !raw_svc.bytes().any(|b| b < 0x20 || b == 0x7f),
                "discovery.dns_service must not contain control characters"
            );
            if !raw_svc.trim().is_empty() {
                validate_dns_service(raw_svc)?;
            }
        }
        match self.mode {
            DiscoveryMode::Static => {}
            DiscoveryMode::Seeds => {
                ensure!(
                    !self.seeds.is_empty(),
                    "discovery.seeds must not be empty when mode is seeds"
                );
            }
            DiscoveryMode::DnsSrv => {
                let svc = self
                    .dns_service
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                ensure!(
                    svc.is_some(),
                    "discovery.dns_service is required when mode is dns_srv"
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerState {
    Joining,
    Active,
    Draining,
    Unreachable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerRole {
    Storage,
    Insert,
    Select,
    Admin,
    Backup,
    Repair,
    Unknown,
}

impl PeerRole {
    pub fn from_id(id: &str) -> Self {
        match id.split('-').next() {
            Some("insert") => Self::Insert,
            Some("select") => Self::Select,
            Some("admin") => Self::Admin,
            Some("backup") => Self::Backup,
            Some("repair") => Self::Repair,
            Some("store" | "storage") => Self::Storage,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: String,
    pub role: PeerRole,
    pub grpc_addr: String,
    pub http_addr: Option<String>,
    pub zone: String,
    pub state: PeerState,
    pub last_seen_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeOutcome {
    HealthyHttp,
    HealthyGrpc,
    Unreachable(String),
}

impl ProbeOutcome {
    pub fn is_healthy(&self) -> bool {
        matches!(self, Self::HealthyHttp | Self::HealthyGrpc)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveryPollReport {
    pub resolved_addrs: Vec<String>,
    pub healthy_peers: Vec<String>,
    pub expired_peers: Vec<String>,
    pub errors: Vec<String>,
}

struct RegistryInner {
    config: DiscoveryConfig,
    peers: BTreeMap<String, PeerInfo>,
    last_poll_ms: Option<u64>,
    last_error: Option<String>,
    dns_resolved_addrs: Vec<String>,
}

pub struct PeerRegistry {
    inner: RwLock<RegistryInner>,
}

impl PeerRegistry {
    pub fn new(config: DiscoveryConfig) -> Self {
        Self {
            inner: RwLock::new(RegistryInner {
                config,
                peers: BTreeMap::new(),
                last_poll_ms: None,
                last_error: None,
                dns_resolved_addrs: Vec::new(),
            }),
        }
    }

    pub fn from_deployment(cfg: &Deployment) -> Self {
        let reg = Self::new(cfg.discovery().clone());
        reg.sync_deployment(cfg, now_ms_u64());
        reg
    }

    pub fn config(&self) -> DiscoveryConfig {
        self.inner.read().config.clone()
    }

    pub fn sync_deployment(&self, cfg: &Deployment, now_ms: u64) {
        let mut guard = self.inner.write();
        guard.config = cfg.discovery().clone();
        let active_ring_nodes: BTreeSet<NodeId> =
            cfg.route().map(|r| r.nodes()).unwrap_or_else(|_| {
                cfg.storage
                    .iter()
                    .filter(|n| !n.standby)
                    .map(|n| n.number())
                    .collect()
            });
        let known_storage: BTreeSet<&str> = cfg.storage.iter().map(|n| n.id.as_str()).collect();
        // Prune removed static peers before upserting so static sync stays within MAX_PEERS.
        if guard.config.mode == DiscoveryMode::Static {
            guard.peers.retain(|id, p| {
                if p.role == PeerRole::Storage {
                    known_storage.contains(id.as_str())
                } else {
                    cfg.transport.management.contains_key(id)
                }
            });
        }
        for node in &cfg.storage {
            let state = if node.standby {
                if active_ring_nodes.contains(&node.number()) {
                    PeerState::Draining
                } else {
                    guard
                        .peers
                        .get(&node.id)
                        .filter(|p| p.state == PeerState::Draining)
                        .map_or(PeerState::Joining, |p| p.state)
                }
            } else {
                PeerState::Active
            };
            if let Some(p) = guard.peers.get_mut(&node.id) {
                p.role = PeerRole::Storage;
                p.grpc_addr = node.rpc.clone();
                p.zone = node.zone.clone();
                if p.state != PeerState::Unreachable || state == PeerState::Draining {
                    p.state = state;
                }
                if p.last_seen_ms == 0 {
                    p.last_seen_ms = now_ms;
                }
            } else if guard.peers.len() < MAX_PEERS {
                guard.peers.insert(
                    node.id.clone(),
                    PeerInfo {
                        id: node.id.clone(),
                        role: PeerRole::Storage,
                        grpc_addr: node.rpc.clone(),
                        http_addr: None,
                        zone: node.zone.clone(),
                        state,
                        last_seen_ms: now_ms,
                    },
                );
            } else {
                tracing::warn!(peer = %node.id, limit = MAX_PEERS, "peer registry full; skipping storage peer");
            }
        }
        for (id, mgmt) in &cfg.transport.management {
            let role = PeerRole::from_id(id);
            let http_addr = match role {
                PeerRole::Insert => Some(cfg.ingest.http_addr.to_string()),
                PeerRole::Select => Some(cfg.query.http_addr.to_string()),
                _ => None,
            };
            if let Some(p) = guard.peers.get_mut(id) {
                p.role = role;
                p.grpc_addr = mgmt.clone();
                p.http_addr = http_addr;
                if p.last_seen_ms == 0 {
                    p.last_seen_ms = now_ms;
                }
            } else if guard.peers.len() < MAX_PEERS {
                guard.peers.insert(
                    id.clone(),
                    PeerInfo {
                        id: id.clone(),
                        role,
                        grpc_addr: mgmt.clone(),
                        http_addr,
                        zone: String::new(),
                        state: PeerState::Active,
                        last_seen_ms: now_ms,
                    },
                );
            } else {
                tracing::warn!(peer = %id, limit = MAX_PEERS, "peer registry full; skipping management peer");
            }
        }
    }

    pub fn try_register(&self, peer: PeerInfo) -> Result<()> {
        validate_peer_id(&peer.id)?;
        let mut guard = self.inner.write();
        if !guard.peers.contains_key(&peer.id) && guard.peers.len() >= MAX_PEERS {
            bail!("peer registry capacity limit ({MAX_PEERS}) exceeded");
        }
        guard.peers.insert(peer.id.clone(), peer);
        Ok(())
    }

    pub fn register(&self, peer: PeerInfo) {
        if let Err(e) = self.try_register(peer) {
            tracing::warn!(error = %e, "dropping peer registration");
        }
    }

    pub fn try_register_seed(
        &self,
        id: impl Into<String>,
        role: PeerRole,
        grpc_addr: impl Into<String>,
        http_addr: Option<String>,
        zone: impl Into<String>,
        now_ms: u64,
    ) -> Result<PeerInfo> {
        let id = id.into();
        validate_peer_id(&id)?;
        let grpc_addr = grpc_addr.into();
        let zone = zone.into();
        let mut guard = self.inner.write();
        if let Some(p) = guard.peers.get_mut(&id) {
            p.role = role;
            p.grpc_addr = grpc_addr;
            if http_addr.is_some() {
                p.http_addr = http_addr;
            }
            if !zone.is_empty() {
                p.zone = zone;
            }
            p.last_seen_ms = now_ms;
            if p.state == PeerState::Unreachable {
                p.state = PeerState::Joining;
            }
            return Ok(p.clone());
        }
        ensure!(
            guard.peers.len() < MAX_PEERS,
            "peer registry capacity limit ({MAX_PEERS}) exceeded"
        );
        let info = PeerInfo {
            id: id.clone(),
            role,
            grpc_addr,
            http_addr,
            zone,
            state: PeerState::Joining,
            last_seen_ms: now_ms,
        };
        guard.peers.insert(id, info.clone());
        Ok(info)
    }

    pub fn register_seed(
        &self,
        id: impl Into<String>,
        role: PeerRole,
        grpc_addr: impl Into<String>,
        http_addr: Option<String>,
        zone: impl Into<String>,
        now_ms: u64,
    ) -> PeerInfo {
        let id = id.into();
        let grpc_addr = grpc_addr.into();
        let zone = zone.into();
        match self.try_register_seed(
            id.clone(),
            role,
            grpc_addr.clone(),
            http_addr.clone(),
            zone.clone(),
            now_ms,
        ) {
            Ok(info) => info,
            Err(e) => {
                tracing::warn!(peer = %id, error = %e, "dropping seed peer registration");
                PeerInfo {
                    id,
                    role,
                    grpc_addr,
                    http_addr,
                    zone,
                    state: PeerState::Unreachable,
                    last_seen_ms: now_ms,
                }
            }
        }
    }

    /// Renews a peer's heartbeat lease. Transitions `Joining`/`Unreachable` -> `Active`,
    /// while preserving `Draining` until explicitly changed or removed.
    pub fn heartbeat(&self, id: &str, now_ms: u64) -> bool {
        let mut guard = self.inner.write();
        let Some(peer) = guard.peers.get_mut(id) else {
            return false;
        };
        peer.last_seen_ms = now_ms;
        if matches!(peer.state, PeerState::Joining | PeerState::Unreachable) {
            peer.state = PeerState::Active;
        }
        true
    }

    pub fn set_state(&self, id: &str, state: PeerState, now_ms: u64) -> bool {
        let mut guard = self.inner.write();
        let Some(peer) = guard.peers.get_mut(id) else {
            return false;
        };
        peer.state = state;
        if state != PeerState::Unreachable {
            peer.last_seen_ms = now_ms;
        }
        true
    }

    pub fn mark_draining(&self, id: &str, now_ms: u64) -> bool {
        self.set_state(id, PeerState::Draining, now_ms)
    }

    pub fn remove(&self, id: &str) -> Option<PeerInfo> {
        self.inner.write().peers.remove(id)
    }

    pub fn get(&self, id: &str) -> Option<PeerInfo> {
        self.inner.read().peers.get(id).cloned()
    }

    pub fn list(&self) -> Vec<PeerInfo> {
        self.inner.read().peers.values().cloned().collect()
    }

    pub fn active_storage(&self) -> Vec<PeerInfo> {
        self.inner
            .read()
            .peers
            .values()
            .filter(|p| p.role == PeerRole::Storage && p.state == PeerState::Active)
            .cloned()
            .collect()
    }

    /// Expires peers whose `last_seen_ms` exceeds `lease_ttl_ms`, transitioning them to `Unreachable`.
    pub fn expire_stale(&self, now_ms: u64) -> Vec<String> {
        let mut guard = self.inner.write();
        let ttl = guard.config.lease_ttl_ms;
        let mut expired = Vec::new();
        for (id, peer) in &mut guard.peers {
            if peer.state != PeerState::Unreachable
                && now_ms.saturating_sub(peer.last_seen_ms) > ttl
            {
                peer.state = PeerState::Unreachable;
                expired.push(id.clone());
            }
        }
        expired
    }

    /// Refreshes storage peer heartbeats from observed gRPC `Call::Status` health loads.
    pub fn update_from_loads(&self, cfg: &Deployment, loads: &Loads, now_ms: u64) {
        let mut guard = self.inner.write();
        let ttl = guard.config.lease_ttl_ms;
        for node in &cfg.storage {
            if loads.contains_key(&node.number()) {
                if let Some(p) = guard.peers.get_mut(&node.id) {
                    p.last_seen_ms = now_ms;
                    p.grpc_addr = node.rpc.clone();
                    p.zone = node.zone.clone();
                    if matches!(p.state, PeerState::Joining | PeerState::Unreachable) {
                        p.state = PeerState::Active;
                    }
                } else if guard.peers.len() < MAX_PEERS {
                    guard.peers.insert(
                        node.id.clone(),
                        PeerInfo {
                            id: node.id.clone(),
                            role: PeerRole::Storage,
                            grpc_addr: node.rpc.clone(),
                            http_addr: None,
                            zone: node.zone.clone(),
                            state: PeerState::Active,
                            last_seen_ms: now_ms,
                        },
                    );
                } else {
                    tracing::warn!(peer = %node.id, limit = MAX_PEERS, "peer registry full; skipping load peer");
                }
            }
        }
        for peer in guard.peers.values_mut() {
            if peer.role == PeerRole::Storage
                && peer.state != PeerState::Unreachable
                && now_ms.saturating_sub(peer.last_seen_ms) > ttl
            {
                peer.state = PeerState::Unreachable;
            }
        }
    }

    /// Resolves `config.dns_service` via `tokio::net::lookup_host` (A/AAAA records) or SRV records
    /// for `_service._tcp.` names, registering newly discovered endpoints in the peer table.
    pub async fn resolve_dns(&self) -> Result<Vec<SocketAddr>> {
        let service = {
            let guard = self.inner.read();
            guard
                .config
                .dns_service
                .clone()
                .filter(|s| !s.trim().is_empty())
                .context("discovery.dns_service is not configured")?
        };
        validate_dns_service(&service)?;
        let addrs = resolve_service_addrs(&service, DNS_LOOKUP_TIMEOUT).await?;
        let now = now_ms_u64();
        let mut guard = self.inner.write();
        guard.last_poll_ms = Some(now);
        guard.last_error = None;
        guard.dns_resolved_addrs = addrs
            .iter()
            .take(MAX_PEERS)
            .map(SocketAddr::to_string)
            .collect();
        for addr in addrs.iter().take(MAX_PEERS) {
            let addr_str = addr.to_string();
            let existing = guard
                .peers
                .values_mut()
                .find(|p| p.grpc_addr == addr_str || p.http_addr.as_deref() == Some(&addr_str));
            if let Some(peer) = existing {
                peer.last_seen_ms = now;
                if peer.state == PeerState::Unreachable {
                    peer.state = PeerState::Joining;
                }
            } else if guard.peers.len() < MAX_PEERS {
                let id = peer_id_for_addr(&addr_str);
                guard.peers.insert(
                    id.clone(),
                    PeerInfo {
                        id,
                        role: PeerRole::Storage,
                        grpc_addr: addr_str,
                        http_addr: None,
                        zone: String::new(),
                        state: PeerState::Joining,
                        last_seen_ms: now,
                    },
                );
            } else {
                tracing::warn!(addr = %addr_str, limit = MAX_PEERS, "peer registry full; dropping DNS peer");
            }
        }
        Ok(addrs)
    }

    /// Probes a single seed or peer endpoint via HTTP `/-/healthy` or gRPC/TCP transport reachability.
    pub async fn probe_seed(endpoint: &str, probe_timeout: Duration) -> ProbeOutcome {
        if let Err(e) = validate_seed_endpoint(endpoint) {
            return ProbeOutcome::Unreachable(format!("invalid endpoint: {e}"));
        }
        let trimmed = endpoint.trim();
        if let Some(rest) = trimmed.strip_prefix("http://") {
            let (addr, path) = split_http_endpoint(rest);
            return match probe_http_healthy_path(&addr, path, probe_timeout).await {
                Ok(true) => ProbeOutcome::HealthyHttp,
                Ok(false) => ProbeOutcome::Unreachable("http /-/healthy non-200".into()),
                Err(e) => ProbeOutcome::Unreachable(e.to_string()),
            };
        }
        if let Some(rest) = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("grpc://"))
        {
            let (addr, _) = split_http_endpoint(rest);
            return match timeout(probe_timeout, TcpStream::connect(&addr)).await {
                Ok(Ok(_)) => ProbeOutcome::HealthyGrpc,
                Ok(Err(e)) => ProbeOutcome::Unreachable(e.to_string()),
                Err(_) => ProbeOutcome::Unreachable("connect timeout".into()),
            };
        }
        // Bare host:port: try HTTP /-/healthy first; if connected over TCP to a TLS/gRPC peer, report HealthyGrpc.
        match probe_http_or_grpc(trimmed, probe_timeout).await {
            Ok(outcome) => outcome,
            Err(e) => ProbeOutcome::Unreachable(e.to_string()),
        }
    }

    /// Probes an HTTP endpoint's `/-/healthy` path and returns `Ok(true)` iff HTTP 200 is returned.
    pub async fn probe_http_healthy(endpoint: &str, probe_timeout: Duration) -> Result<bool> {
        validate_seed_endpoint(endpoint)?;
        let trimmed = endpoint.trim();
        ensure!(
            !trimmed.starts_with("https://") && !trimmed.starts_with("grpc://"),
            "probe_http_healthy requires an http:// or bare host:port endpoint"
        );
        let rest = trimmed.strip_prefix("http://").unwrap_or(trimmed);
        let (addr, path) = split_http_endpoint(rest);
        probe_http_healthy_path(&addr, path, probe_timeout).await
    }

    /// Executes one discovery & health-probe cycle according to `DiscoveryConfig::mode`.
    pub async fn poll_once(&self, net: Option<&Network>) -> DiscoveryPollReport {
        let cfg = self.config();
        let mut report = DiscoveryPollReport::default();

        match cfg.mode {
            DiscoveryMode::DnsSrv => match self.resolve_dns().await {
                Ok(addrs) => {
                    report.resolved_addrs = addrs
                        .iter()
                        .take(MAX_PEERS)
                        .map(SocketAddr::to_string)
                        .collect();
                    let probed: Vec<_> = stream::iter(report.resolved_addrs.iter().cloned())
                        .map(|addr| async move {
                            let outcome = Self::probe_seed(&addr, PROBE_TIMEOUT).await;
                            (addr, outcome)
                        })
                        .buffer_unordered(MAX_PROBE_CONCURRENCY)
                        .collect()
                        .await;
                    let now = now_ms_u64();
                    for (addr, outcome) in probed {
                        if outcome.is_healthy() {
                            if let Some(id) = self.heartbeat_by_addr(&addr, now) {
                                report.healthy_peers.push(id);
                            }
                        } else if let ProbeOutcome::Unreachable(err) = outcome {
                            report.errors.push(format!("{addr}: {err}"));
                        }
                    }
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    self.inner.write().last_error = Some(msg.clone());
                    report.errors.push(msg);
                }
            },
            DiscoveryMode::Seeds => {
                let probed: Vec<_> = stream::iter(cfg.seeds.iter().take(MAX_PEERS).cloned())
                    .map(|seed| async move {
                        let outcome = Self::probe_seed(&seed, PROBE_TIMEOUT).await;
                        (seed, outcome)
                    })
                    .buffer_unordered(MAX_PROBE_CONCURRENCY)
                    .collect()
                    .await;
                let now = now_ms_u64();
                for (seed, outcome) in probed {
                    let clean_addr = normalize_endpoint(&seed);
                    let is_http = seed.trim().starts_with("http://");
                    if outcome.is_healthy() {
                        if let Some(id) = self.upsert_probed_seed(&clean_addr, is_http, now) {
                            report.healthy_peers.push(id);
                        } else {
                            report.errors.push(format!(
                                "{seed}: peer registry capacity limit ({MAX_PEERS}) exceeded"
                            ));
                        }
                    } else if let ProbeOutcome::Unreachable(err) = outcome {
                        report.errors.push(format!("{seed}: {err}"));
                    }
                }
                let mut guard = self.inner.write();
                guard.last_poll_ms = Some(now);
                guard.last_error = report.errors.first().cloned();
            }
            DiscoveryMode::Static => {
                self.inner.write().last_poll_ms = Some(now_ms_u64());
            }
        }

        // If a live mTLS Network is supplied, also verify storage peers via gRPC Call::Status.
        if let Some(network) = net {
            let until = Instant::now() + PROBE_TIMEOUT;
            let storage = network.cfg.storage.clone();
            let futs = storage.iter().map(|node| async move {
                let res = network.call(node.number(), &Call::Status, until).await;
                (node.id.clone(), node.number(), res)
            });
            let results = join_all(futs).await;
            let now = now_ms_u64();
            let mut loads = Loads::new();
            for (id, num, res) in results {
                match res {
                    Ok(Reply::Status(h)) if h.node == num && !h.clock_skewed => {
                        loads.insert(num, *h);
                        if !report.healthy_peers.contains(&id) {
                            report.healthy_peers.push(id);
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::debug!(peer = %id, error = %e, "gRPC peer probe failed");
                    }
                }
            }
            self.update_from_loads(&network.cfg, &loads, now);
        }

        report.expired_peers = self.expire_stale(now_ms_u64());
        report
    }

    fn heartbeat_by_addr(&self, addr: &str, now_ms: u64) -> Option<String> {
        let mut guard = self.inner.write();
        let peer = guard
            .peers
            .values_mut()
            .find(|p| p.grpc_addr == addr || p.http_addr.as_deref() == Some(addr))?;
        peer.last_seen_ms = now_ms;
        if matches!(peer.state, PeerState::Joining | PeerState::Unreachable) {
            peer.state = PeerState::Active;
        }
        Some(peer.id.clone())
    }

    fn upsert_probed_seed(&self, addr: &str, is_http: bool, now_ms: u64) -> Option<String> {
        let mut guard = self.inner.write();
        if let Some(peer) = guard
            .peers
            .values_mut()
            .find(|p| p.grpc_addr == addr || p.http_addr.as_deref() == Some(addr))
        {
            peer.last_seen_ms = now_ms;
            if is_http && peer.http_addr.is_none() {
                peer.http_addr = Some(addr.to_owned());
            }
            if matches!(peer.state, PeerState::Joining | PeerState::Unreachable) {
                peer.state = PeerState::Active;
            }
            return Some(peer.id.clone());
        }
        if guard.peers.len() >= MAX_PEERS {
            tracing::warn!(addr = %addr, limit = MAX_PEERS, "peer registry full; dropping probed seed");
            return None;
        }
        let id = peer_id_for_addr(addr);
        guard.peers.insert(
            id.clone(),
            PeerInfo {
                id: id.clone(),
                role: PeerRole::Storage,
                grpc_addr: addr.to_owned(),
                http_addr: is_http.then(|| addr.to_owned()),
                zone: String::new(),
                state: PeerState::Active,
                last_seen_ms: now_ms,
            },
        );
        Some(id)
    }

    /// Spawns a background polling loop that stops automatically when the `PeerRegistry` is dropped.
    pub fn spawn_poller(
        self: &Arc<Self>,
        net: Option<Weak<Network>>,
    ) -> tokio::task::JoinHandle<()> {
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(reg) = weak.upgrade() {
                let interval_ms = reg.config().poll_interval_ms.max(100);
                let live_net = net.as_ref().and_then(Weak::upgrade);
                let _ = reg.poll_once(live_net.as_deref()).await;
                drop(live_net);
                drop(reg);
                sleep(Duration::from_millis(interval_ms)).await;
            }
        })
    }

    /// Exports a JSON snapshot suitable for `/api/v1/status/cluster` and `ScaleStatus`.
    pub fn snapshot_json(&self) -> Value {
        let guard = self.inner.read();
        let (mut active, mut joining, mut draining, mut unreachable) = (0usize, 0, 0, 0);
        for p in guard.peers.values() {
            match p.state {
                PeerState::Active => active += 1,
                PeerState::Joining => joining += 1,
                PeerState::Draining => draining += 1,
                PeerState::Unreachable => unreachable += 1,
            }
        }
        let peers: Vec<&PeerInfo> = guard.peers.values().collect();
        json!({
            "mode": guard.config.mode,
            "poll_interval_ms": guard.config.poll_interval_ms,
            "lease_ttl_ms": guard.config.lease_ttl_ms,
            "seeds": guard.config.seeds,
            "dns_service": guard.config.dns_service,
            "dns_resolved_addrs": guard.dns_resolved_addrs,
            "last_poll_ms": guard.last_poll_ms,
            "last_error": guard.last_error,
            "counts": {
                "total": guard.peers.len(),
                "active": active,
                "joining": joining,
                "draining": draining,
                "unreachable": unreachable,
            },
            "peers": peers,
        })
    }
}

fn peer_id_for_addr(addr: &str) -> String {
    let mut out = String::from("peer-");
    for b in addr.bytes() {
        let c = b.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() {
            out.push(c as char);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_end_matches('-');
    if trimmed.len() > 63 {
        trimmed[..63].trim_end_matches('-').to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    let stripped = endpoint
        .trim()
        .strip_prefix("http://")
        .or_else(|| endpoint.trim().strip_prefix("https://"))
        .or_else(|| endpoint.trim().strip_prefix("grpc://"))
        .unwrap_or(endpoint.trim());
    stripped.split('/').next().unwrap_or(stripped).to_owned()
}

fn has_control_or_whitespace(s: &str) -> bool {
    s.bytes().any(|b| b <= 0x20 || b == 0x7f)
}

fn validate_peer_id(id: &str) -> Result<()> {
    ensure!(!id.trim().is_empty(), "peer id must not be empty");
    ensure!(
        id.len() <= MAX_PEER_ID_LEN,
        "peer id exceeds max length ({MAX_PEER_ID_LEN})"
    );
    ensure!(
        !id.bytes().any(|b| b < 0x20 || b == 0x7f),
        "peer id must not contain control characters"
    );
    Ok(())
}

fn validate_host_port(addr: &str) -> Result<()> {
    ensure!(
        !addr.is_empty() && addr.len() <= MAX_ENDPOINT_LEN,
        "endpoint address must be non-empty and <= {MAX_ENDPOINT_LEN} bytes"
    );
    ensure!(
        !has_control_or_whitespace(addr),
        "endpoint address must not contain control characters or whitespace"
    );
    ensure!(
        !addr
            .bytes()
            .any(|b| matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\')),
        "endpoint address contains disallowed URL delimiter"
    );
    let (host, port_str) = addr
        .rsplit_once(':')
        .context("endpoint address must be host:port")?;
    let port: u16 = port_str
        .parse()
        .context("endpoint port must be a valid TCP port")?;
    ensure!(port > 0, "endpoint port must be non-zero");
    if host.starts_with('[') || host.ends_with(']') {
        let inner = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .context("malformed bracketed IPv6 host")?;
        inner
            .parse::<Ipv6Addr>()
            .context("invalid IPv6 literal in endpoint")?;
    } else {
        ensure!(
            !host.is_empty() && host.len() <= 253,
            "endpoint hostname must be 1..=253 bytes"
        );
        ensure!(
            host.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-'),
            "endpoint hostname contains invalid characters"
        );
    }
    ensure!(!host_key(addr).is_empty(), "endpoint has empty host");
    Ok(())
}

fn validate_http_path(path: &str) -> Result<()> {
    ensure!(path.starts_with('/'), "http probe path must start with '/'");
    ensure!(
        path.len() <= MAX_ENDPOINT_LEN,
        "http probe path exceeds {MAX_ENDPOINT_LEN} bytes"
    );
    ensure!(
        path.bytes()
            .all(|b| (0x21..=0x7e).contains(&b) && b != b'#' && b != b'\\'),
        "http probe path contains invalid or control characters"
    );
    Ok(())
}

pub(crate) fn validate_seed_endpoint(endpoint: &str) -> Result<()> {
    ensure!(
        !endpoint.bytes().any(|b| b < 0x20 || b == 0x7f),
        "seed endpoint must not contain control characters"
    );
    let trimmed = endpoint.trim();
    ensure!(!trimmed.is_empty(), "seed endpoint must not be empty");
    ensure!(
        trimmed.len() <= MAX_ENDPOINT_LEN,
        "seed endpoint exceeds {MAX_ENDPOINT_LEN} bytes"
    );
    ensure!(
        !has_control_or_whitespace(trimmed),
        "seed endpoint must not contain whitespace or control characters"
    );
    if let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .or_else(|| trimmed.strip_prefix("grpc://"))
    {
        let (addr, path) = split_http_endpoint(rest);
        validate_host_port(&addr)?;
        validate_http_path(path)?;
        return Ok(());
    }
    ensure!(
        !trimmed.contains("://"),
        "unsupported seed endpoint scheme (expected http://, https://, grpc://, or host:port)"
    );
    validate_host_port(trimmed)
}

fn validate_dns_service(service: &str) -> Result<()> {
    ensure!(
        !service.bytes().any(|b| b < 0x20 || b == 0x7f),
        "dns_service must not contain control characters"
    );
    let trimmed = service.trim();
    ensure!(!trimmed.is_empty(), "dns_service must not be empty");
    ensure!(
        trimmed.len() <= 261 && !has_control_or_whitespace(trimmed),
        "dns_service is malformed or too long"
    );
    ensure!(
        !trimmed
            .bytes()
            .any(|b| matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\')),
        "dns_service contains disallowed characters"
    );
    if trimmed.starts_with('_') && trimmed.contains("._tcp.") {
        ensure!(
            trimmed.len() <= 253
                && trimmed
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b)),
            "dns_service SRV name contains invalid characters"
        );
        return Ok(());
    }
    if trimmed.contains(':') {
        return validate_host_port(trimmed);
    }
    ensure!(
        trimmed.len() <= 253
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-'),
        "dns_service hostname contains invalid characters"
    );
    Ok(())
}

fn split_http_endpoint(rest: &str) -> (String, &str) {
    match rest.find('/') {
        Some(idx) => {
            let path = &rest[idx..];
            let p = if path == "/" { "/-/healthy" } else { path };
            (rest[..idx].to_owned(), p)
        }
        None => (rest.to_owned(), "/-/healthy"),
    }
}

async fn resolve_service_addrs(service: &str, dns_timeout: Duration) -> Result<Vec<SocketAddr>> {
    validate_dns_service(service)?;
    let trimmed = service.trim();
    let deadline = Instant::now() + dns_timeout;
    if trimmed.starts_with('_') && trimmed.contains("._tcp.") {
        let resolver = Resolver::builder_tokio()
            .context("init DNS resolver")?
            .build()
            .context("build DNS resolver")?;
        let lookup = timeout_at(deadline, resolver.srv_lookup(trimmed))
            .await
            .context("SRV lookup timed out")?
            .with_context(|| format!("SRV lookup {trimmed}"))?;
        let mut addrs = BTreeSet::new();
        for rec in lookup.answers().iter().take(MAX_DNS_SRV_TARGETS) {
            if addrs.len() >= MAX_PEERS {
                break;
            }
            if let RData::SRV(srv) = &rec.data
                && !srv.target.is_root()
                && srv.port != 0
            {
                let host = srv.target.to_ascii();
                let target = format!("{}:{}", host.trim_end_matches('.'), srv.port);
                let resolved = timeout_at(deadline, tokio::net::lookup_host(&target))
                    .await
                    .context("SRV target DNS lookup timed out")?
                    .with_context(|| format!("resolve SRV target {target}"))?;
                for addr in resolved {
                    if addrs.len() >= MAX_PEERS {
                        break;
                    }
                    addrs.insert(addr);
                }
            }
        }
        ensure!(!addrs.is_empty(), "SRV lookup returned no usable targets");
        return Ok(addrs.into_iter().collect());
    }
    let target = if trimmed.contains(':') {
        trimmed.to_owned()
    } else {
        format!("{trimmed}:9095")
    };
    let mut unique = BTreeSet::new();
    let resolved = timeout_at(deadline, tokio::net::lookup_host(&target))
        .await
        .context("DNS lookup timed out")?
        .with_context(|| format!("DNS lookup {target}"))?;
    for addr in resolved {
        if unique.len() >= MAX_PEERS {
            break;
        }
        unique.insert(addr);
    }
    ensure!(!unique.is_empty(), "DNS lookup returned no addresses");
    Ok(unique.into_iter().collect())
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(headers: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(headers).ok()?;
    for line in text.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("content-length")
        {
            return value.trim().parse::<usize>().ok();
        }
    }
    None
}

fn parse_http_status_code(buf: &[u8]) -> Option<u16> {
    let text = std::str::from_utf8(buf).ok()?;
    let line = text.lines().next()?;
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/1.") && version != "HTTP/2" && version != "HTTP/2.0" {
        return None;
    }
    let code_str = parts.next()?;
    if code_str.len() != 3 || !code_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    code_str.parse::<u16>().ok()
}

async fn read_bounded_probe_response(
    stream: &mut TcpStream,
    deadline: Instant,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(512);
    let mut chunk = [0u8; 4096];
    let mut content_length: Option<(usize, usize)> = None;
    loop {
        let n = timeout_at(deadline, stream.read(&mut chunk))
            .await
            .context("probe read timeout")??;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > max_bytes {
            bail!("probe response exceeded maximum allowed size ({max_bytes} bytes)");
        }
        out.extend_from_slice(&chunk[..n]);
        if content_length.is_none()
            && let Some(hdr_end) = find_header_end(&out)
            && let Some(cl) = parse_content_length(&out[..hdr_end])
        {
            if cl > max_bytes || hdr_end.saturating_add(4).saturating_add(cl) > max_bytes {
                bail!(
                    "probe response Content-Length ({cl}) exceeds maximum allowed size ({max_bytes} bytes)"
                );
            }
            content_length = Some((hdr_end + 4, cl));
        }
        if let Some((body_start, cl)) = content_length
            && out.len() >= body_start.saturating_add(cl)
        {
            break;
        }
    }
    Ok(out)
}

async fn probe_http_healthy_path(addr: &str, path: &str, probe_timeout: Duration) -> Result<bool> {
    validate_host_port(addr)?;
    validate_http_path(path)?;
    let deadline = Instant::now() + probe_timeout;
    let mut stream = timeout_at(deadline, TcpStream::connect(addr))
        .await
        .context("probe connect timeout")?
        .with_context(|| format!("connect {addr}"))?;
    let host = host_key(addr);
    let host_hdr = if host.is_empty() { addr } else { &host };
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nConnection: close\r\nUser-Agent: zm-discovery/1\r\n\r\n"
    );
    timeout_at(deadline, stream.write_all(req.as_bytes()))
        .await
        .context("probe write timeout")??;
    let buf = read_bounded_probe_response(&mut stream, deadline, MAX_PROBE_RESPONSE_BYTES).await?;
    Ok(parse_http_status_code(&buf) == Some(200))
}

async fn probe_http_or_grpc(addr: &str, probe_timeout: Duration) -> Result<ProbeOutcome> {
    validate_host_port(addr)?;
    let deadline = Instant::now() + probe_timeout;
    let mut stream = timeout_at(deadline, TcpStream::connect(addr))
        .await
        .context("probe connect timeout")?
        .with_context(|| format!("connect {addr}"))?;
    let host = host_key(addr);
    let host_hdr = if host.is_empty() { addr } else { &host };
    let req = format!(
        "GET /-/healthy HTTP/1.1\r\nHost: {host_hdr}\r\nConnection: close\r\nUser-Agent: zm-discovery/1\r\n\r\n"
    );
    if timeout_at(deadline, stream.write_all(req.as_bytes()))
        .await
        .is_err()
    {
        return Ok(ProbeOutcome::HealthyGrpc);
    }
    match read_bounded_probe_response(&mut stream, deadline, MAX_PROBE_RESPONSE_BYTES).await {
        Ok(buf) if buf.is_empty() => Ok(ProbeOutcome::HealthyGrpc),
        Ok(buf) => {
            if buf.starts_with(b"HTTP/") {
                let code = parse_http_status_code(&buf);
                if code == Some(200) {
                    Ok(ProbeOutcome::HealthyHttp)
                } else {
                    bail!("http /-/healthy returned status {code:?}");
                }
            } else {
                // Non-HTTP response (e.g. TLS alert / HTTP2 binary frame from a live gRPC listener).
                Ok(ProbeOutcome::HealthyGrpc)
            }
        }
        Err(e) if e.to_string().contains("maximum allowed size") => Err(e),
        Err(_) => Ok(ProbeOutcome::HealthyGrpc),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn discovery_config_defaults_and_serde_backwards_compatibility() {
        let cfg: DiscoveryConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.mode, DiscoveryMode::Static);
        assert!(cfg.seeds.is_empty());
        assert_eq!(cfg.dns_service, None);
        assert_eq!(cfg.poll_interval_ms, 5_000);
        assert_eq!(cfg.lease_ttl_ms, 30_000);
        cfg.validate().unwrap();

        let seeds_cfg: DiscoveryConfig = serde_json::from_str(
            r#"{"mode":"seeds","seeds":["10.0.0.1:9095","10.0.0.2:9095"],"poll_interval_ms":2000,"lease_ttl_ms":10000}"#,
        )
        .unwrap();
        assert_eq!(seeds_cfg.mode, DiscoveryMode::Seeds);
        assert_eq!(seeds_cfg.seeds.len(), 2);
        seeds_cfg.validate().unwrap();

        let dns_cfg: DiscoveryConfig = serde_json::from_str(
            r#"{"mode":"dns_srv","dns_service":"zm-storage-headless.default.svc.cluster.local:9095"}"#,
        )
        .unwrap();
        assert_eq!(dns_cfg.mode, DiscoveryMode::DnsSrv);
        assert_eq!(dns_cfg.poll_interval_ms, 5_000);
        assert_eq!(dns_cfg.lease_ttl_ms, 30_000);
        dns_cfg.validate().unwrap();

        // Invalid configs must fail validation.
        let bad_seeds = DiscoveryConfig {
            mode: DiscoveryMode::Seeds,
            ..Default::default()
        };
        assert!(bad_seeds.validate().is_err());

        let bad_dns = DiscoveryConfig {
            mode: DiscoveryMode::DnsSrv,
            dns_service: None,
            ..Default::default()
        };
        assert!(bad_dns.validate().is_err());

        let bad_ttl = DiscoveryConfig {
            poll_interval_ms: 10_000,
            lease_ttl_ms: 5_000,
            ..Default::default()
        };
        assert!(bad_ttl.validate().is_err());

        // Existing static manifests without a discovery block deserialize with Static defaults.
        let legacy_resources: super::super::config::Resources =
            serde_yaml_ng::from_str("block_cache_mib: 64\nrequest_timeout_ms: 5000\n").unwrap();
        assert_eq!(legacy_resources.discovery.mode, DiscoveryMode::Static);
        assert_eq!(legacy_resources.discovery.poll_interval_ms, 5_000);
        assert_eq!(legacy_resources.discovery.lease_ttl_ms, 30_000);

        let k8s_resources: super::super::config::Resources = serde_yaml_ng::from_str(
            "block_cache_mib: 64\ndiscovery:\n  mode: dns_srv\n  dns_service: zm-storage-headless.default.svc.cluster.local:9095\n  poll_interval_ms: 2500\n  lease_ttl_ms: 20000\n",
        )
        .unwrap();
        assert_eq!(k8s_resources.discovery.mode, DiscoveryMode::DnsSrv);
        assert_eq!(
            k8s_resources.discovery.dns_service.as_deref(),
            Some("zm-storage-headless.default.svc.cluster.local:9095")
        );
        assert_eq!(k8s_resources.discovery.poll_interval_ms, 2_500);
        assert_eq!(k8s_resources.discovery.lease_ttl_ms, 20_000);
    }

    #[test]
    fn peer_registry_seed_heartbeat_expiry_and_graceful_drain() {
        let cfg = DiscoveryConfig {
            mode: DiscoveryMode::Seeds,
            seeds: vec!["127.0.0.2:9100".into()],
            dns_service: None,
            poll_interval_ms: 1_000,
            lease_ttl_ms: 5_000,
        };
        let reg = PeerRegistry::new(cfg);

        // Register seed peer -> starts in Joining state.
        let p0 = reg.register_seed(
            "store-0",
            PeerRole::Storage,
            "127.0.0.2:9100",
            Some("127.0.0.2:9430".into()),
            "zone-a",
            1_000,
        );
        assert_eq!(p0.state, PeerState::Joining);
        assert_eq!(p0.last_seen_ms, 1_000);

        // First heartbeat promotes Joining -> Active.
        assert!(reg.heartbeat("store-0", 2_000));
        assert_eq!(reg.get("store-0").unwrap().state, PeerState::Active);
        assert_eq!(reg.active_storage().len(), 1);

        // Register a second peer and promote it.
        reg.register_seed(
            "store-1",
            PeerRole::Storage,
            "127.0.0.3:9101",
            None,
            "zone-b",
            2_000,
        );
        assert!(reg.heartbeat("store-1", 2_500));

        // Renewal keeps store-0 alive while store-1 expires past lease_ttl_ms (5_000ms).
        assert!(reg.heartbeat("store-0", 6_500));
        let expired = reg.expire_stale(8_000);
        assert_eq!(expired, vec!["store-1".to_string()]);
        assert_eq!(reg.get("store-0").unwrap().state, PeerState::Active);
        assert_eq!(reg.get("store-1").unwrap().state, PeerState::Unreachable);

        // Heartbeat recovers Unreachable -> Active.
        assert!(reg.heartbeat("store-1", 8_500));
        assert_eq!(reg.get("store-1").unwrap().state, PeerState::Active);

        // Graceful drain keeps Draining state across heartbeat renewals.
        assert!(reg.mark_draining("store-1", 9_000));
        assert_eq!(reg.get("store-1").unwrap().state, PeerState::Draining);
        assert!(reg.heartbeat("store-1", 10_000));
        assert_eq!(reg.get("store-1").unwrap().state, PeerState::Draining);
        assert_eq!(reg.get("store-1").unwrap().last_seen_ms, 10_000);
        assert_eq!(reg.active_storage().len(), 1);

        // Snapshot JSON exposes counts and peer table.
        let snap = reg.snapshot_json();
        assert_eq!(snap["mode"], "seeds");
        assert_eq!(snap["counts"]["total"], 2);
        assert_eq!(snap["counts"]["active"], 1);
        assert_eq!(snap["counts"]["draining"], 1);
        assert_eq!(snap["counts"]["unreachable"], 0);
        assert_eq!(snap["peers"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn peer_registry_http_seed_probe_and_dns_lookup() {
        // Spawn a healthy HTTP listener and an unhealthy 503 HTTP listener.
        let ok_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = ok_listener.local_addr().unwrap();
        let ok_task = tokio::spawn(async move {
            for _ in 0..3 {
                if let Ok((mut s, _)) = ok_listener.accept().await {
                    let mut buf = [0u8; 256];
                    let _ = s.read(&mut buf).await;
                    let _ = s
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nhealthy\n")
                        .await;
                }
            }
        });

        let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_addr = bad_listener.local_addr().unwrap();
        let bad_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = bad_listener.accept().await {
                let mut buf = [0u8; 256];
                let _ = s.read(&mut buf).await;
                let _ = s
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\ndown")
                    .await;
            }
        });

        assert_eq!(
            PeerRegistry::probe_seed(&format!("http://{ok_addr}"), Duration::from_secs(2)).await,
            ProbeOutcome::HealthyHttp
        );
        assert!(matches!(
            PeerRegistry::probe_seed(&format!("http://{bad_addr}"), Duration::from_secs(2)).await,
            ProbeOutcome::Unreachable(_)
        ));

        // Seed mode poll registers the healthy endpoint.
        let reg = PeerRegistry::new(DiscoveryConfig {
            mode: DiscoveryMode::Seeds,
            seeds: vec![format!("http://{ok_addr}")],
            dns_service: None,
            poll_interval_ms: 1_000,
            lease_ttl_ms: 10_000,
        });
        let report = reg.poll_once(None).await;
        assert_eq!(report.healthy_peers.len(), 1);
        assert!(report.errors.is_empty());
        assert_eq!(reg.list().len(), 1);
        assert_eq!(reg.list()[0].state, PeerState::Active);

        // DNS A/AAAA resolution via tokio::net::lookup_host.
        let dns_reg = PeerRegistry::new(DiscoveryConfig {
            mode: DiscoveryMode::DnsSrv,
            seeds: Vec::new(),
            dns_service: Some(format!("127.0.0.1:{}", ok_addr.port())),
            poll_interval_ms: 1_000,
            lease_ttl_ms: 10_000,
        });
        let resolved = dns_reg.resolve_dns().await.unwrap();
        assert_eq!(resolved, vec![ok_addr]);
        let dns_report = dns_reg.poll_once(None).await;
        assert_eq!(dns_report.resolved_addrs, vec![ok_addr.to_string()]);
        assert_eq!(dns_report.healthy_peers.len(), 1);
        assert_eq!(dns_reg.list()[0].state, PeerState::Active);

        ok_task.abort();
        bad_task.abort();
    }

    #[test]
    fn peer_registry_enforces_max_peers_cap_under_flood() {
        let reg = PeerRegistry::new(DiscoveryConfig::default());
        for i in 0..MAX_PEERS {
            reg.try_register_seed(
                format!("peer-{i}"),
                PeerRole::Storage,
                format!("10.0.{}.{}:9400", (i / 256) % 256, i % 256),
                None,
                "z0",
                1_000,
            )
            .unwrap();
        }
        assert_eq!(reg.list().len(), MAX_PEERS);

        // Flooding beyond MAX_PEERS must be rejected/dropped without growing the table.
        for i in MAX_PEERS..(MAX_PEERS + 500) {
            let id = format!("flood-{i}");
            assert!(
                reg.try_register_seed(&id, PeerRole::Storage, "10.9.9.9:9400", None, "z0", 2_000)
                    .is_err()
            );
            reg.register(PeerInfo {
                id: id.clone(),
                role: PeerRole::Storage,
                grpc_addr: "10.9.9.9:9400".into(),
                http_addr: None,
                zone: "z0".into(),
                state: PeerState::Active,
                last_seen_ms: 2_000,
            });
            let _ = reg.register_seed(&id, PeerRole::Storage, "10.9.9.9:9400", None, "z0", 2_000);
        }
        assert_eq!(reg.list().len(), MAX_PEERS);

        // Updating an already-registered peer must still succeed while at capacity.
        let updated = reg
            .try_register_seed(
                "peer-0",
                PeerRole::Storage,
                "10.0.0.1:9400",
                None,
                "z1",
                3_000,
            )
            .unwrap();
        assert_eq!(updated.zone, "z1");
        assert_eq!(updated.last_seen_ms, 3_000);
        assert_eq!(reg.list().len(), MAX_PEERS);

        // Reject empty and control-char peer IDs.
        assert!(
            reg.try_register_seed("", PeerRole::Storage, "10.0.0.1:9400", None, "z0", 1_000)
                .is_err()
        );
        assert!(
            reg.try_register_seed(
                "bad\r\nid",
                PeerRole::Storage,
                "10.0.0.1:9400",
                None,
                "z0",
                1_000
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn discovery_rejects_malformed_and_crlf_injection_seed_urls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hit = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hit_clone = hit.clone();
        let server = tokio::spawn(async move {
            if let Ok((_s, _)) = listener.accept().await {
                hit_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });

        let adversarial_seeds = [
            format!(
                "http://{addr}/-/healthy HTTP/1.1\r\nX-Injected: evil\r\n\r\nPOST /api/v1/admin/cluster/scale"
            ),
            format!("http://{addr}/-/healthy\r\nAuthorization: Bearer stolen"),
            format!("http://{addr}/-/healthy\nHost: evil"),
            format!("http://{addr}/-/healthy\0junk"),
            format!("http://{addr}/path with spaces"),
            format!("http://{addr}\r\nX-Header: 1"),
            "http://127.0.0.1:0/-/healthy".to_owned(),
            "http://127.0.0.1:99999/-/healthy".to_owned(),
            "file:///etc/passwd".to_owned(),
            "ftp://127.0.0.1:21/x".to_owned(),
            "http://user@127.0.0.1:9430/-/healthy".to_owned(),
            "".to_owned(),
            "   \r\n  ".to_owned(),
        ];

        for seed in &adversarial_seeds {
            let cfg = DiscoveryConfig {
                mode: DiscoveryMode::Seeds,
                seeds: vec![seed.clone()],
                ..Default::default()
            };
            assert!(
                cfg.validate().is_err(),
                "DiscoveryConfig::validate must reject adversarial seed {seed:?}"
            );
            assert!(
                PeerRegistry::probe_http_healthy(seed, Duration::from_millis(500))
                    .await
                    .is_err(),
                "probe_http_healthy must reject adversarial seed {seed:?}"
            );
            assert!(
                matches!(
                    PeerRegistry::probe_seed(seed, Duration::from_millis(500)).await,
                    ProbeOutcome::Unreachable(_)
                ),
                "probe_seed must reject adversarial seed {seed:?}"
            );
        }

        // Reject control characters and URL delimiters in dns_service as well.
        for bad_dns in [
            "zm-storage\r\n.svc.cluster.local:9400",
            "zm-storage/evil:9400",
            "zm storage:9400",
            "zm-storage:0",
        ] {
            let cfg = DiscoveryConfig {
                mode: DiscoveryMode::DnsSrv,
                dns_service: Some(bad_dns.to_owned()),
                ..Default::default()
            };
            assert!(
                cfg.validate().is_err(),
                "DiscoveryConfig::validate must reject bad dns_service {bad_dns:?}"
            );
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !hit.load(std::sync::atomic::Ordering::SeqCst),
            "malformed/CRLF seed URLs must be rejected before opening any TCP connection"
        );
        server.abort();
    }

    #[tokio::test]
    async fn probe_seed_rejects_oversized_response_and_slowloris_timeout() {
        // 1. Oversized HTTP body (> MAX_PROBE_RESPONSE_BYTES) without Content-Length.
        let huge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let huge_addr = huge_listener.local_addr().unwrap();
        let huge_task = tokio::spawn(async move {
            for _ in 0..2 {
                if let Ok((mut s, _)) = huge_listener.accept().await {
                    let mut req = [0u8; 256];
                    let _ = s.read(&mut req).await;
                    let _ = s.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await;
                    let payload = vec![b'A'; MAX_PROBE_RESPONSE_BYTES + 16 * 1024];
                    let _ = s.write_all(&payload).await;
                }
            }
        });

        let err = PeerRegistry::probe_http_healthy(
            &format!("http://{huge_addr}"),
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("maximum allowed size"),
            "unexpected oversized error: {err:#}"
        );
        assert!(matches!(
            PeerRegistry::probe_seed(&format!("http://{huge_addr}"), Duration::from_secs(2)).await,
            ProbeOutcome::Unreachable(_)
        ));

        // 2. Oversized non-HTTP binary flood on bare host:port must be rejected (NOT HealthyGrpc).
        let flood_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flood_addr = flood_listener.local_addr().unwrap();
        let flood_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = flood_listener.accept().await {
                let mut req = [0u8; 256];
                let _ = s.read(&mut req).await;
                let payload = vec![0xFFu8; MAX_PROBE_RESPONSE_BYTES + 8 * 1024];
                let _ = s.write_all(&payload).await;
            }
        });
        assert!(matches!(
            PeerRegistry::probe_seed(&flood_addr.to_string(), Duration::from_secs(2)).await,
            ProbeOutcome::Unreachable(_)
        ));

        // 3. Slowloris trickle server must fail within overall probe_timeout.
        let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_addr = slow_listener.local_addr().unwrap();
        let slow_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = slow_listener.accept().await {
                let mut req = [0u8; 256];
                let _ = s.read(&mut req).await;
                for _ in 0..40 {
                    if s.write_all(b"H").await.is_err() {
                        break;
                    }
                    sleep(Duration::from_millis(50)).await;
                }
            }
        });
        let started = Instant::now();
        let slow_outcome =
            PeerRegistry::probe_seed(&format!("http://{slow_addr}"), Duration::from_millis(200))
                .await;
        assert!(matches!(slow_outcome, ProbeOutcome::Unreachable(_)));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "Slowloris probe did not honor overall timeout"
        );

        // 4. Fragmented valid HTTP 200 OK across multiple TCP writes still succeeds.
        let frag_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let frag_addr = frag_listener.local_addr().unwrap();
        let frag_task = tokio::spawn(async move {
            if let Ok((mut s, _)) = frag_listener.accept().await {
                let mut req = [0u8; 256];
                let _ = s.read(&mut req).await;
                let _ = s.write_all(b"HTTP/1.1 ").await;
                sleep(Duration::from_millis(10)).await;
                let _ = s
                    .write_all(b"200 OK\r\nContent-Length: 8\r\n\r\nhealthy\n")
                    .await;
            }
        });
        assert_eq!(
            PeerRegistry::probe_seed(&format!("http://{frag_addr}"), Duration::from_secs(2)).await,
            ProbeOutcome::HealthyHttp
        );

        huge_task.abort();
        flood_task.abort();
        slow_task.abort();
        frag_task.abort();
    }
}

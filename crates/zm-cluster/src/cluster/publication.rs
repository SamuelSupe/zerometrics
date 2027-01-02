//! Short-lived publisher with monotonic per-participant guards, votes, and rolling overlap windows.
use super::{
    Client, Hub, Network, Role,
    admin::AdminArgs,
    archive::{Backup, Barrier},
    autoscale::ReshardTracker,
    client::AUTHORITY_TTL,
    config::hex_len,
    discovery::{DiscoveryMode, PeerRegistry, now_ms_u64},
    hash_id,
    manifest::Signed,
    repair,
    ring::Route,
    rpc, snapshot, volume,
    wire::{self, Call, Digest, Reply},
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use parking_lot::RwLock as SyncRwLock;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, OnceLock, Weak,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, OwnedRwLockReadGuard, RwLock},
    time::{Instant, sleep},
};

const ACTIVE: &str = "active.yaml";
const OVERLAP: &str = "overlap.yaml";
const PENDING: &str = "pending.json";

static HUB_LOCALS: LazyLock<SyncRwLock<BTreeMap<usize, Weak<Local>>>> =
    LazyLock::new(|| SyncRwLock::new(BTreeMap::new()));

pub(super) fn local_for_hub(hub: &Hub) -> Option<Arc<Local>> {
    let key = std::ptr::from_ref(hub) as usize;
    HUB_LOCALS.read().get(&key).and_then(Weak::upgrade)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Change {
    Probe,
    Check(#[serde(with = "wire::buffer")] Vec<u8>),
    Stage(#[serde(with = "wire::buffer")] Vec<u8>),
    Fence(Digest),
    CloseReaders(Digest),
    OpenWriters(Digest),
    Seal(Digest),
    CatchUp(#[serde(with = "wire::buffer")] Vec<u8>),
    Activate(#[serde(with = "wire::buffer")] Vec<u8>),
}
#[derive(Serialize, Deserialize)]
struct Vote {
    generation: u64,
    parent: String,
    digest: Digest,
    retiring_storage: bool,
    fenced: bool,
}
enum Endpoint {
    Storage(volume::Handle),
    Gateway(Weak<Hub>),
}

fn rm_synced(dir: &Path, name: &str) -> Result<()> {
    let p = dir.join(name);
    if p.try_exists()? {
        fs::remove_file(p)?;
        snapshot::sync_dir(dir)?;
    }
    Ok(())
}
fn save_vote(dir: &Path, v: &Vote) -> Result<()> {
    snapshot::atomic(&dir.join(PENDING), &serde_json::to_vec(v)?)
}
fn has_marker(dir: &Path, name: &str, dig: Digest) -> Result<bool> {
    let p = dir.join(name);
    Ok(p.try_exists()? && fs::read(p)? == dig)
}

pub(super) fn host_id() -> Result<String> {
    let raw = fs::read_to_string("/etc/machine-id").context("machine-id required")?;
    let id = raw.trim();
    ensure!(hex_len(id, 32), "invalid machine-id");
    Ok(snapshot::name(&wire::sha256(id.as_bytes())))
}

/// Serializes duplicate shares even across different config and state paths.
pub(super) struct Owner {
    _lock: File,
    #[cfg(target_os = "linux")]
    _socket: std::os::unix::net::UnixListener,
}
impl Owner {
    pub(super) fn lock(dir: &Path) -> Result<File> {
        fs::create_dir_all(dir)?;
        super::lock_file(&dir.join("LOCK"), "node state in use")
    }
    pub(super) fn new(file: File, cluster: &str, id: &str) -> Result<Self> {
        #[cfg(target_os = "linux")]
        let _socket = {
            use std::os::{
                linux::net::SocketAddrExt,
                unix::net::{SocketAddr, UnixListener},
            };
            let addr = SocketAddr::from_abstract_name(wire::sha256(
                format!("zerometrics/6/{cluster}/{id}").as_bytes(),
            ))?;
            UnixListener::bind_addr(&addr).context("duplicate live instance identity")?
        };
        Ok(Self {
            _lock: file,
            #[cfg(target_os = "linux")]
            _socket,
        })
    }
}

pub(super) fn preflight(s: &Signed, id: &str) -> Result<Role> {
    let cfg = s.for_node(id)?;
    let role = rpc::role(&cfg, id)?;
    if matches!(role, Role::Insert | Role::Select) {
        let same = cfg.instance_hosts.get(id) == Some(&host_id()?);
        ensure!(same, "wrong host");
    }
    rpc::preflight(&cfg, id)?;
    Ok(role)
}

pub(super) fn recover(
    dir: &Path,
    path: &Path,
    key: &[u8],
    id: &str,
    join: bool,
    prev: Option<&Path>,
) -> Result<Signed> {
    let local = dir.join(ACTIVE);
    if local.try_exists()? {
        ensure!(!join, "join needs fresh node");
        let last = Signed::load(&local, key)?;
        preflight(&last, id)?;
        return Ok(last);
    }
    let cand = Signed::load(path, key)?;
    preflight(&cand, id)?;
    ensure!(!cand.active || cand.completed, "incomplete receipt");
    if !cand.active || join {
        let parent = Signed::load(prev.context("--previous-config required")?, key)?;
        let ok = join && !cand.active && parent.active && rpc::role(&parent.cfg, id).is_err();
        ensure!(ok, "joining id must be new");
        parent.successor(&cand)?;
        if let Ok(n) = cand.cfg.named(id) {
            let ok = n.standby || !cand.cfg.previous.is_empty();
            ensure!(ok, "needs dual route");
        }
    }
    ensure!(cand.cfg.current(), "config expired");
    Ok(cand)
}

pub(super) struct Local {
    id: String,
    role: Role,
    dir: PathBuf,
    key: Arc<[u8]>,
    live: SyncRwLock<Signed>,
    endpoint: OnceLock<Endpoint>,
    previous: SyncRwLock<Option<Signed>>,
    readers_closed: AtomicBool,
    writers_open: AtomicBool,
    draining: SyncRwLock<Weak<Client>>,
    gate: Arc<RwLock<()>>,
    fenced: AtomicBool,
    read_revocation: tokio::sync::watch::Sender<()>,
    retired: AtomicBool,
    stage: Mutex<Option<Vote>>,
    backup: parking_lot::Mutex<Option<Backup>>,
    peers: Arc<PeerRegistry>,
    reshard: Arc<ReshardTracker>,
}

impl Local {
    pub(super) fn open(
        dir: PathBuf,
        key: Arc<[u8]>,
        id: String,
        live: Signed,
    ) -> Result<Arc<Self>> {
        let (role, vote, cfg) = (preflight(&live, &id)?, dir.join(PENDING), &live.cfg);
        let mut staged = None;
        if vote.try_exists()? {
            let v: Vote = serde_json::from_slice(&fs::read(&vote)?)?;
            if v.generation > cfg.generation || !live.active {
                let nxt =
                    v.generation == cfg.generation + 1 && v.parent == snapshot::name(&cfg.digest);
                let ok = nxt || (!live.active && v.digest == cfg.digest);
                ensure!(ok, "staged conflict");
                staged = Some(v);
            } else {
                let ok = v.generation < cfg.generation || v.digest == cfg.digest;
                ensure!(ok, "active conflict");
                rm_synced(&dir, PENDING)?;
            }
        }
        let act = dir.join(ACTIVE);
        if !act.try_exists()? {
            snapshot::atomic(&act, &live.data)?;
        }
        let ov_path = dir.join(OVERLAP);
        let mut previous = None;
        if matches!(role, Role::Storage(_)) && ov_path.try_exists()? {
            let p = Signed::load(&ov_path, &key)?;
            if p.cfg.digest != cfg.digest {
                ensure!(p.active && live.rolling, "bad overlap");
                p.successor(&live)?;
                previous = Some(p);
            }
        }
        let (dig, fenced) = (
            cfg.digest,
            !live.active || staged.as_ref().is_some_and(|v| v.fenced),
        );
        let peers = Arc::new(PeerRegistry::from_deployment(cfg));
        let reshard = Arc::new(ReshardTracker::from_deployment(cfg));
        if cfg.discovery().mode != DiscoveryMode::Static
            && tokio::runtime::Handle::try_current().is_ok()
        {
            drop(peers.spawn_poller(None));
        }
        Ok(Arc::new(Self {
            writers_open: AtomicBool::new(has_marker(&dir, "writers.open", dig)?),
            readers_closed: AtomicBool::new(has_marker(&dir, "readers.closed", dig)?),
            dir,
            id,
            role,
            key,
            live: SyncRwLock::new(live),
            endpoint: OnceLock::new(),
            previous: SyncRwLock::new(previous),
            draining: Default::default(),
            gate: Arc::new(RwLock::new(())),
            fenced: AtomicBool::new(fenced),
            read_revocation: tokio::sync::watch::Sender::new(()),
            retired: AtomicBool::new(false),
            stage: Mutex::new(staged),
            backup: Default::default(),
            peers,
            reshard,
        }))
    }
    fn drained(&self) -> bool {
        self.draining.read().strong_count() == 0
    }
    fn finished(&self) -> bool {
        self.previous.read().is_none() && self.drained()
    }
    pub(super) fn serves(&self) -> bool {
        let l = self.live.read();
        l.active && l.cfg.current() && !self.retired.load(Acquire) && !self.fenced.load(Acquire)
    }
    pub(super) fn backup_held(&self) -> bool {
        self.backup.lock().as_ref().is_some_and(Backup::frozen)
    }
    pub(super) fn read_revocation(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        (self.role == Role::Select).then(|| self.read_revocation.subscribe())
    }
    pub(in crate::cluster) fn storage(&self, h: volume::Handle) -> Result<()> {
        self.endpoint
            .set(Endpoint::Storage(h))
            .ok()
            .context("dup storage")
    }
    pub(super) fn peer_registry(&self) -> Arc<PeerRegistry> {
        self.peers.clone()
    }
    pub(super) fn reshard_tracker(&self) -> Arc<ReshardTracker> {
        self.reshard.clone()
    }
    pub(in crate::cluster) fn gateway(self: &Arc<Self>, hub: &Arc<Hub>) -> Result<()> {
        self.endpoint
            .set(Endpoint::Gateway(Arc::downgrade(hub)))
            .ok()
            .context("dup hub")?;
        let mut map = HUB_LOCALS.write();
        map.retain(|_, w| w.strong_count() > 0);
        map.insert(Arc::as_ptr(hub) as usize, Arc::downgrade(self));
        Ok(())
    }
    pub(in crate::cluster) fn previous_route(&self) -> Result<Option<Route>> {
        self.previous
            .read()
            .as_ref()
            .map(|p| p.cfg.route())
            .transpose()
    }
    pub(in crate::cluster) fn known(&self, layout: &[u8]) -> bool {
        self.live.read().cfg.digest == layout
            || self
                .previous
                .read()
                .as_ref()
                .is_some_and(|v| v.cfg.digest == layout)
    }
    pub(in crate::cluster) fn authorize(
        &self,
        layout: &[u8],
        from: Role,
        call: Option<&Call>,
    ) -> Result<()> {
        let (live, prev) = (self.live.read(), self.previous.read());
        let cfg = if live.cfg.digest == layout {
            let no_prev = prev.as_ref().is_none_or(|o| o.cfg.digest == layout);
            let open = from != Role::Insert || no_prev || self.writers_open.load(Acquire);
            ensure!(open, "writer route closed");
            &live.cfg
        } else {
            let p = prev
                .as_ref()
                .filter(|p| p.cfg.digest == layout)
                .context("obsolete layout")?;
            let ok = from == Role::Insert
                || (from == Role::Select && !self.readers_closed.load(Acquire));
            ensure!(ok, "predecessor closed");
            &p.cfg
        };
        ensure!(cfg.current(), "lease expired");
        let ep = cfg.generation * 2 + u64::from(!cfg.previous.is_empty());
        let ok = match call {
            Some(Call::OpenRead { parts, .. }) => parts.iter().all(|p| p.epoch == ep),
            Some(Call::OpenVector { epoch, .. } | Call::ScanVector { epoch, .. }) => *epoch == ep,
            Some(Call::WriteBatch(b)) => b.iter().all(|w| w.epoch == ep),
            Some(Call::Scan { tickets, .. }) => tickets.iter().all(|t| t.epoch == ep),
            _ => true,
        };
        ensure!(ok, "gen mismatch");
        Ok(())
    }
    pub(super) async fn admit(&self, admin: bool) -> Result<OwnedRwLockReadGuard<()>> {
        let permit = self.gate.clone().read_owned().await;
        let active = !self.retired.load(Acquire) && self.live.read().active;
        ensure!(active && (admin || !self.fenced.load(Acquire)), "fence");
        let ok = admin || self.role != Role::Insert || !self.backup_held();
        ensure!(ok, "backup barrier");
        Ok(permit)
    }
    pub(super) async fn backup_barrier(
        &self,
        barrier: Barrier,
        m: &super::Metrics,
    ) -> Result<Reply> {
        ensure!(self.role == Role::Insert, "write gateway only");
        let fails = m.async_failed_requests.load(Relaxed);
        let _guard = self.gate.write().await;
        let mut cur = self.backup.lock();
        match barrier {
            Barrier::Hold(s) => {
                let no_fail = m.async_failed_requests.load(Relaxed) == fails;
                let ok = no_fail && self.serves() && s.frozen() && s.at <= super::wall_ms() + 2000;
                let free = cur.as_ref().is_none_or(|c| !c.frozen() || c.id == s.id);
                ensure!(ok && free, "bad barrier");
                *cur = Some(s);
            }
            Barrier::Release(id) => {
                let ok = cur.as_ref().is_some_and(|c| c.id == id && c.frozen());
                ensure!(ok, "no barrier");
                *cur = None;
            }
        }
        Ok(Reply::Done)
    }
    fn validate(&self, next: &Signed) -> Result<()> {
        let cur = next.cfg.current() || (next.completed && next.isolated.contains(&self.id));
        ensure!(cur, "candidate expired");
        let live = self.live.read();
        if live.active {
            live.successor(next)?;
        } else {
            let same = live.cfg.digest == next.cfg.digest;
            ensure!(same, "join mismatch");
        }
        if rpc::role(&next.cfg, &self.id).is_err() {
            let live_st =
                matches!(self.role, Role::Storage(n) if live.cfg.route()?.nodes().contains(&n));
            ensure!(!live_st, "drain storage first");
        } else {
            let same = preflight(next, &self.id)? == self.role;
            ensure!(same, "role changed");
        }
        Ok(())
    }
    async fn check_stores(&self, next: &Signed) -> Result<()> {
        if !matches!(self.role, Role::Storage(_)) || next.cfg.named(&self.id).is_err() {
            return Ok(());
        }
        let dep = next.for_node(&self.id)?;
        let (active, cur) = {
            let l = self.live.read();
            (l.active, l.for_node(&self.id)?.records()?)
        };
        let (mut pool, dir) = (None, &dep.named(&self.id)?.data_dir);
        for (id, r) in dep.records()? {
            if !r.tenant.policy.remote() || r.delete_after.is_some() {
                continue;
            }
            let same = active
                && cur.get(&id).is_some_and(|p| {
                    p.tenant.policy.remote()
                        && p.binding_version == r.binding_version
                        && p.tenant.storage_binding == r.tenant.storage_binding
                });
            if !same {
                let p = pool.get_or_insert_with(|| {
                    crate::storage::object::Pool::scoped(
                        &dep.platform,
                        &dep.cluster_id,
                        dir,
                        Some(&self.id),
                    )
                });
                p.check_binding(&r).await?;
            }
        }
        Ok(())
    }
    async fn apply(&self, next: &Signed, vote: Option<&Vote>) -> Result<()> {
        ensure!(next.active, "unendorsed");
        self.validate(next)?;
        let ok = vote.is_none_or(|v| v.digest == next.cfg.digest);
        ensure!(ok, "staged fork");
        let _guard = self.gate.write().await;
        snapshot::atomic(&self.dir.join(ACTIVE), &next.data)?;
        self.retired.store(true, Release);
        Ok(())
    }
    async fn roll(&self, next: Signed) -> Result<()> {
        self.validate(&next)?;
        let cur = self.live.read().clone();
        let ok = next.rolling && next.active && !self.backup_held();
        ensure!(ok, "bad overlap");
        let (cfg, active) = (next.for_node(&self.id)?, self.dir.join(ACTIVE));
        match self.endpoint.get().context("listener not ready")? {
            Endpoint::Storage(h) => {
                if cur.active {
                    snapshot::atomic(&self.dir.join(OVERLAP), &cur.data)?;
                }
                snapshot::atomic(&active, &next.data)?;
                if cur.active {
                    h.route(Some(cfg)).await?;
                    self.readers_closed.store(false, Release);
                    self.writers_open.store(false, Release);
                    *self.previous.write() = Some(cur);
                }
            }
            Endpoint::Gateway(weak) => {
                let hub = weak.upgrade().context("gateway down")?;
                let ready = hub.prepare(cfg).await?;
                snapshot::atomic(&active, &next.data)?;
                *self.draining.write() = hub.switch(ready);
            }
        }
        let next_cfg = next.cfg.clone();
        *self.live.write() = next;
        self.peers.sync_deployment(&next_cfg, now_ms_u64());
        self.reshard.observe_deployment(&next_cfg);
        self.fenced.store(false, Release);
        Ok(())
    }
    fn mark_barrier(&self, d: Digest, open: bool) -> Result<()> {
        let name = if open {
            "writers.open"
        } else {
            "readers.closed"
        };
        let flag = if open {
            &self.writers_open
        } else {
            &self.readers_closed
        };
        let ok = if open {
            self.readers_closed.load(Acquire)
        } else {
            matches!(self.role, Role::Storage(_))
        };
        ensure!(self.live.read().cfg.digest == d && ok, "bad barrier");
        snapshot::atomic(&self.dir.join(name), &d)?;
        flag.store(true, Release);
        Ok(())
    }
    async fn seal(&self, d: Digest) -> Result<()> {
        let ok = self.live.read().cfg.digest == d && self.writers_open.load(Acquire);
        ensure!(ok, "bad seal");
        let Some(Endpoint::Storage(h)) = self.endpoint.get() else {
            bail!("storage only")
        };
        *self.previous.write() = None;
        h.route(None).await?;
        rm_synced(&self.dir, OVERLAP)
    }
    async fn catch_up(&self, next: &Signed, stage: &mut Option<Vote>) -> Result<()> {
        let ok = next.completed && next.isolated.contains(&self.id);
        ensure!(ok, "bad catch-up");
        let live = self.live.read().clone();
        if live.active && next.cfg.digest == live.cfg.digest {
            if self.previous_route()?.is_some() {
                let d = live.cfg.digest;
                self.mark_barrier(d, false)?;
                self.mark_barrier(d, true)?;
                self.seal(d).await?;
            }
            return Ok(());
        }
        ensure!(self.finished(), "finish previous gen");
        self.validate(next)?;
        if let Some(v) = stage
            && v.digest != next.cfg.digest
        {
            let same = v.generation == next.cfg.generation && v.parent == next.cfg.parent_digest;
            ensure!(same, "unrelated pending gen");
            rm_synced(&self.dir, PENDING)?;
            *stage = None;
        }
        self.check_stores(next).await?;
        self.apply(next, stage.as_ref()).await
    }
    pub(super) async fn handle(&self, req: Change) -> Result<Reply> {
        if matches!(req, Change::Probe) {
            let l = self.live.read().clone();
            let active = !self.retired.load(Acquire) && !self.fenced.load(Acquire);
            let settled = l.active && self.finished() && active;
            let ep = match self.endpoint.get() {
                Some(Endpoint::Gateway(h)) => h.upgrade().is_some_and(|h| h.witnessed()),
                Some(Endpoint::Storage(_)) => true,
                None => false,
            };
            let info = (
                l.cfg.digest,
                self.serves() && self.drained() && ep,
                l.cfg.generation,
                settled,
            );
            return Ok(Reply::Data(wire::encode(&info)?));
        }
        let mut stage = self.stage.lock().await;
        ensure!(!self.retired.load(Acquire), "restart pending");
        let is_check = matches!(req, Change::Check(_));
        match req {
            Change::Check(data) | Change::Stage(data) => {
                let idle = !is_check || (self.finished() && !self.backup_held());
                ensure!(idle, "busy");
                let next = Signed::verify(data, &self.key)?;
                let same = stage.as_ref().is_none_or(|v| v.digest == next.cfg.digest);
                ensure!(!next.active && same, "staged conflict");
                self.validate(&next)?;
                if is_check {
                    self.check_stores(&next).await?;
                } else if stage.is_none() {
                    let is_st = matches!(self.role, Role::Storage(_));
                    let v = Vote {
                        generation: next.cfg.generation,
                        parent: next.cfg.parent_digest.clone(),
                        digest: next.cfg.digest,
                        retiring_storage: is_st && next.cfg.named(&self.id).is_err(),
                        fenced: false,
                    };
                    save_vote(&self.dir, &v)?;
                    *stage = Some(v);
                }
            }
            Change::Fence(d) => {
                let v = stage.as_mut().context("nothing staged")?;
                ensure!(v.digest == d, "wrong digest");
                let _held = if self.role != Role::Select {
                    Some(self.gate.write().await)
                } else {
                    None
                };
                v.fenced = true;
                save_vote(&self.dir, v)?;
                self.fenced.store(true, Release);
                if self.role == Role::Select {
                    self.read_revocation.send_replace(());
                    drop(self.gate.write().await);
                }
                if v.retiring_storage {
                    let Some(Endpoint::Storage(h)) = self.endpoint.get() else {
                        bail!("no volume")
                    };
                    h.vacate().await?;
                }
            }
            Change::Activate(data) => {
                let (next, l) = (Signed::verify(data, &self.key)?, self.live.read().clone());
                if l.active && next.active && next.cfg.digest == l.cfg.digest {
                    let ok = stage.as_ref().is_none_or(|v| v.digest == next.cfg.digest);
                    ensure!(ok, "other staged");
                    return Ok(Reply::Done);
                }
                let v = stage.as_ref().context("nothing staged")?;
                ensure!(v.digest == next.cfg.digest && next.active, "bad activation");
                if next.rolling && rpc::role(&next.cfg, &self.id).is_ok() {
                    self.roll(next).await?;
                    rm_synced(&self.dir, PENDING)?;
                    *stage = None;
                } else {
                    ensure!(v.fenced, "missing fence");
                    self.apply(&next, Some(v)).await?;
                }
            }
            Change::CloseReaders(d) => self.mark_barrier(d, false)?,
            Change::OpenWriters(d) => self.mark_barrier(d, true)?,
            Change::Seal(d) => self.seal(d).await?,
            Change::CatchUp(data) => {
                self.catch_up(&Signed::verify(data, &self.key)?, &mut stage)
                    .await?
            }
            Change::Probe => unreachable!(),
        }
        Ok(Reply::Done)
    }
    pub(super) async fn watch(&self, path: &Path) -> Result<Signed> {
        let mut seen = None;
        loop {
            sleep(Duration::from_millis(250)).await;
            if self.retired.load(Acquire) {
                return Signed::load(&self.dir.join(ACTIVE), &self.key);
            }
            let Ok(data) = fs::read(path) else { continue };
            let fp = wire::sha256(&data);
            if seen.replace(fp) == Some(fp) {
                continue;
            }
            if let Err(e) = self.apply_watched(data).await {
                let gen_n = self.live.read().cfg.generation;
                tracing::warn!(error = %e, generation = gen_n, "kept last valid deployment");
            }
        }
    }
    async fn apply_watched(&self, data: Vec<u8>) -> Result<()> {
        let (next, cur) = (Signed::verify(data, &self.key)?, self.live.read().clone());
        if next.cfg.generation < cur.cfg.generation {
            return Ok(());
        }
        let mut stage = self.stage.lock().await;
        ensure!(!self.retired.load(Acquire), "already activated");
        if next.isolated.contains(&self.id) {
            return self.catch_up(&next, &mut stage).await;
        }
        if next.cfg.digest == cur.cfg.digest && next.active == cur.active {
            return Ok(());
        }
        ensure!(next.completed && !next.rolling, "awaiting receipt");
        self.apply(&next, stage.as_ref()).await
    }
}

impl Network {
    pub(super) async fn admit(&self, admin: bool) -> Result<Option<OwnedRwLockReadGuard<()>>> {
        match self.publication.get() {
            Some(local) => Ok(Some(local.admit(admin).await?)),
            None => Ok(None),
        }
    }
}

type ProbeInfo = (Digest, bool, u64, bool);

fn members(s: &Signed) -> Result<BTreeSet<String>> {
    let mut names: BTreeSet<_> = s.cfg.storage.iter().map(|n| n.id.clone()).collect();
    for id in &s.cfg.transport.clients {
        if matches!(rpc::role(&s.cfg, id)?, Role::Insert | Role::Select) {
            ensure!(s.cfg.transport.management.contains_key(id), "no mgmt");
            names.insert(id.clone());
        }
    }
    Ok(names)
}
fn offline(e: &anyhow::Error) -> bool {
    e.downcast_ref::<tonic::Status>().is_some_and(|s| {
        use tonic::Code::{Cancelled, DeadlineExceeded, Internal, Unavailable};
        matches!(s.code(), Unavailable | DeadlineExceeded | Cancelled)
            || (s.code() == Internal && std::error::Error::source(s).is_some())
    }) || e.is::<rpc::Deadline>()
}

struct Participant<'a> {
    id: &'a str,
    current: &'a Network,
    target: Option<&'a Network>,
    storage: bool,
}
impl Participant<'_> {
    async fn send(&self, n: &Network, c: &Call, end: Instant) -> Result<Reply> {
        let to = Duration::from_millis(n.cfg.resources.request_timeout_ms);
        let until = end.min(Instant::now() + to);
        n.call(hash_id(self.id), c, until)
            .await
            .with_context(|| format!("member {}", self.id))
    }
    async fn probe_net(&self, n: &Network, end: Instant) -> Result<ProbeInfo> {
        let until = end.min(Instant::now() + Duration::from_secs(2));
        let Reply::Data(b) = self.send(n, &Call::Publish(Change::Probe), until).await? else {
            bail!("bad probe")
        };
        wire::decode(&b)
    }
    async fn probe(&self, resume: bool, end: Instant) -> Result<()> {
        let info = match self.probe_net(self.current, end).await {
            Err(first) if resume => {
                let Some(t) = self.target else {
                    return Err(first);
                };
                match self.probe_net(t, end).await {
                    Ok(r) => r,
                    Err(other) if offline(&first) => return Err(other),
                    Err(_) => return Err(first),
                }
            }
            other => other?,
        };
        let ok = |n: &Network| n.cfg.digest == info.0 && n.cfg.generation == info.2;
        let good = ok(self.current) || (resume && self.target.is_some_and(ok));
        ensure!(good, "bad state");
        Ok(())
    }
    async fn activate(&self, c: &Call, end: Instant) -> Result<()> {
        let (start, mut sent) = (Instant::now(), false);
        loop {
            if !sent && matches!(self.send(self.current, c, end).await, Ok(Reply::Done)) {
                sent = true;
                if self.target.is_none() {
                    return Ok(());
                }
            }
            if let Some(n) = self.target
                && let Ok((h, r, g, _)) = self.probe_net(n, end).await
                && r
                && h == n.cfg.digest
                && g == n.cfg.generation
            {
                return Ok(());
            }
            ensure!(Instant::now() < end, "activation timed out");
            if start.elapsed() > Duration::from_secs(4) {
                self.probe(true, end).await?;
            }
            sleep(Duration::from_millis(150)).await;
        }
    }
}

/// Minimum authority expiry wait before advancing a cutover barrier when peers are isolated.
pub(crate) fn cutover_fence_wait(
    max_clock_skew_ms: u64,
    iso_select: bool,
    iso_storage: bool,
) -> Duration {
    if iso_select || iso_storage {
        AUTHORITY_TTL + Duration::from_millis(max_clock_skew_ms)
    } else {
        Duration::ZERO
    }
}

async fn wait_fence(end: Instant, wait: Duration) -> Result<()> {
    if !wait.is_zero() {
        let until = Instant::now() + wait;
        ensure!(until < end, "fence window expired");
        tokio::time::sleep_until(until).await;
    }
    Ok(())
}

struct Publisher<'a> {
    c: &'a Client,
    parent: &'a Signed,
    next: &'a Signed,
    old: BTreeSet<String>,
    new: BTreeSet<String>,
    key: &'a Ed25519KeyPair,
    out: &'a Path,
    args: &'a AdminArgs,
    rolling: bool,
    end: Instant,
}
impl Publisher<'_> {
    fn pause(&self, _stage: &str) -> Result<()> {
        #[cfg(feature = "fault-injection")]
        super::pause_before(
            self.out.parent().unwrap_or(Path::new(".")),
            _stage,
            self.next.cfg.generation,
        )?;
        Ok(())
    }
    fn save(
        &self,
        cov: Option<String>,
        iso: BTreeSet<String>,
        done: bool,
        check: bool,
    ) -> Result<Signed> {
        let signed = self.next.endorse(self.key, cov, iso, self.rolling, done)?;
        if check {
            self.parent.successor(&signed)?;
        }
        snapshot::atomic(self.out, &signed.data)?;
        Ok(signed)
    }
    fn summary(&self, r: &Signed, count: usize, pending: &[&str]) -> serde_json::Value {
        serde_json::json!({
            "generation": r.cfg.generation, "configuration_digest": snapshot::name(&r.cfg.digest),
            "rolling": r.rolling, "isolated": r.isolated, "coverage_digest": r.cfg.coverage_digest,
            "participants": count, "unconfirmed_retirements": pending, "receipt": self.out,
            "active": true, "completed": r.completed
        })
    }
    async fn send(
        &self,
        ps: &[Participant<'_>],
        tgt: bool,
        pred: fn(&Participant<'_>) -> bool,
        op: Change,
    ) -> Result<()> {
        let call = &Call::Publish(op);
        let futs = ps.iter().filter(|p| pred(p)).map(|p| async move {
            let net = if tgt {
                p.target.context("no target net")?
            } else {
                p.current
            };
            p.send(net, call, self.end).await
        });
        for r in join_all(futs).await {
            ensure!(matches!(r?, Reply::Done), "step rejected");
        }
        Ok(())
    }
    async fn barrier(&self, ps: &[Participant<'_>], rolling: bool, op: Change) -> Result<()> {
        if rolling {
            self.send(ps, true, |p| p.storage, op).await?;
        }
        Ok(())
    }
    async fn stage(&self, ps: &[Participant<'_>]) -> Result<()> {
        let (raw, d) = (self.next.data.to_vec(), self.next.cfg.digest);
        let all: fn(&Participant<'_>) -> bool = |_| true;
        self.send(ps, false, all, Change::Check(raw.clone()))
            .await?;
        let is_first = |p: &&Participant| p.storage && self.parent.cfg.named(p.id).is_ok();
        let first = ps.iter().find(is_first).context("empty parent")?;
        let one = std::slice::from_ref(first);
        self.send(one, false, all, Change::Stage(raw.clone()))
            .await?;
        self.send(ps, false, all, Change::Stage(raw)).await?;
        self.pause("STAGED")?;
        if !self.rolling {
            self.send(ps, false, |p| !p.storage, Change::Fence(d))
                .await?;
            self.send(ps, false, |p| p.storage, Change::Fence(d))
                .await?;
            self.pause("FENCED")?;
        } else {
            self.send(ps, false, |p| p.target.is_none(), Change::Fence(d))
                .await?;
        }
        Ok(())
    }
    async fn activate(&self, ps: &[Participant<'_>], receipt: &Signed) -> Result<()> {
        let op = &Call::Publish(Change::Activate(receipt.data.to_vec()));
        let skew = self.parent.cfg.resources.max_clock_skew_ms;
        let (d, roll, iso) = (receipt.cfg.digest, receipt.rolling, &receipt.isolated);
        let act = |pred: fn(&Participant<'_>) -> bool| async move {
            let futs = ps
                .iter()
                .filter(|p| pred(p))
                .map(|p| p.activate(op, self.end));
            for r in join_all(futs).await {
                r?;
            }
            Ok::<_, anyhow::Error>(())
        };
        act(|p| p.storage).await?;
        self.pause("GATEWAYS")?;
        act(|p| !p.storage && p.id.starts_with("select-")).await?;
        self.barrier(ps, roll, Change::CloseReaders(d)).await?;
        // Wait AUTHORITY_TTL + max_clock_skew_ms before OpenWriters when any select-* is isolated.
        let iso_sel = iso.iter().any(|n| n.starts_with("select-"));
        wait_fence(self.end, cutover_fence_wait(skew, iso_sel, false)).await?;
        self.barrier(ps, roll, Change::OpenWriters(d)).await?;
        self.pause("WRITERS")?;
        act(|p| !p.storage && p.id.starts_with("insert-")).await?;
        self.barrier(ps, roll, Change::Seal(d)).await?;
        let iso_stor = iso.iter().any(|n| receipt.cfg.named(n).is_ok());
        let wait = if iso_stor {
            cutover_fence_wait(skew, false, true)
        } else if iso.iter().any(|n| n.starts_with("insert-")) {
            AUTHORITY_TTL
        } else {
            Duration::ZERO
        };
        wait_fence(self.end, wait).await
    }
    async fn isolate(
        &self,
        ps: &mut Vec<Participant<'_>>,
        prev: &BTreeSet<String>,
        resume: bool,
    ) -> Result<BTreeSet<String>> {
        let mut iso = prev.clone();
        ensure!(!self.args.require_all || iso.is_empty(), "isolated");
        iso.extend(self.args.isolate.iter().cloned());
        let futs = ps
            .iter()
            .filter(|p| !iso.contains(p.id) && (!resume || p.target.is_some()))
            .map(|p| async move {
                let mut r = p.probe(resume, self.end).await;
                if r.as_ref().err().is_some_and(offline) && Instant::now() < self.end {
                    sleep(Duration::from_millis(150)).await;
                    r = p.probe(resume, self.end).await;
                }
                (p.id, r)
            });
        for (id, res) in join_all(futs).await {
            if let Err(e) = res {
                if self.args.require_all || !offline(&e) {
                    return Err(e);
                }
                tracing::warn!(member = id, error = format!("{e:#}"), "isolating member");
                iso.insert(id.to_owned());
            }
        }
        let ok = iso
            .iter()
            .all(|n| self.old.contains(n) && self.new.contains(n));
        ensure!(ok, "membership change isolated");
        for doc in [self.parent, self.next] {
            let st = &doc.cfg.storage;
            let voters = st.iter().filter(|n| !iso.contains(&n.id)).count();
            ensure!(voters > st.len() / 2, "majority required");
        }
        ps.retain(|p| !iso.contains(p.id));
        Ok(iso)
    }
    async fn reisolate(
        &self,
        ps: &mut Vec<Participant<'_>>,
        cur: &Signed,
    ) -> Result<Option<Signed>> {
        let iso = self.isolate(ps, &cur.isolated, true).await?;
        (iso != cur.isolated)
            .then(|| self.save(cur.cfg.coverage_digest.clone(), iso, false, false))
            .transpose()
    }
    async fn stage_and_cover(
        &self,
        ps: &[Participant<'_>],
        iso: &BTreeSet<String>,
    ) -> Result<Option<String>> {
        self.stage(ps).await?;
        if self.c.net.catalog.route.pending.is_none() || !self.next.cfg.previous.is_empty() {
            return Ok(None);
        }
        let cfg = self.c.cfg();
        let isolated = iso
            .iter()
            .filter_map(|id| cfg.named(id).ok().map(|n| n.number()))
            .collect();
        let scope = repair::Scope {
            promote: true,
            isolated,
            jobs: self.args.scope.jobs,
            ..Default::default()
        };
        let (rep, dig) = repair::once(self.c, &scope, self.end).await?;
        ensure!(
            rep.verified == cfg.shard_count as u64,
            "coverage incomplete"
        );
        Ok(Some(dig))
    }
    async fn check_drain(&self) -> Result<()> {
        let pin = &self.parent.cfg.restore_from;
        let retiring = self
            .old
            .difference(&self.new)
            .any(|n| self.parent.cfg.named(n).is_ok());
        if pin.is_none() && !retiring {
            return Ok(());
        }
        let obs = self.c.observe(self.c.deadline().min(self.end)).await;
        for m in &self.parent.cfg.storage {
            if pin.is_none() && self.new.contains(&m.id) {
                continue;
            }
            let h = obs.get(&m.number()).context("drain member offline")?;
            if !self.new.contains(&m.id) {
                let ok =
                    h.pending_deletes == 0 && h.pending_purges.is_empty() && h.slots.is_empty();
                ensure!(ok, "awaiting reclamation");
            }
            if let Some(p) = pin {
                let orig = h.origin.is_some_and(|o| snapshot::name(&o) == *p);
                ensure!(
                    orig && h.slots.values().all(|s| !s.damaged),
                    "restore mismatch"
                );
            }
        }
        Ok(())
    }
}

pub(super) async fn publish(
    c: &Client,
    parent: &Signed,
    next: &Signed,
    key: &Ed25519KeyPair,
    output: &Path,
    args: &AdminArgs,
    end: Instant,
) -> Result<serde_json::Value> {
    let ok = parent.completed && !next.active && next.cfg.current();
    ensure!(ok, "bad candidate or parent");
    parent.successor(next)?;
    let (old, new) = (members(parent)?, members(next)?);
    let rolling = parent.can_roll(next)?;
    let p = Publisher {
        c,
        parent,
        next,
        old,
        new,
        key,
        out: output,
        args,
        rolling,
        end,
    };
    if !output.try_exists()? {
        p.check_drain().await?;
    }
    let target = Network::new(next.cfg.clone(), c.net.id.clone())?;
    let mut ps: Vec<_> = p
        .old
        .union(&p.new)
        .map(|name| Participant {
            id: name,
            current: if p.old.contains(name) {
                &c.net
            } else {
                &target
            },
            target: p.new.contains(name).then_some(&*target),
            storage: parent.cfg.named(name).is_ok() || next.cfg.named(name).is_ok(),
        })
        .collect();
    let mut lock = output.as_os_str().to_owned();
    lock.push(".lock");
    let _owner = super::lock_file(Path::new(&lock), "receipt in use")?;
    let mut receipt = if output.try_exists()? {
        let prior = Signed::load(output, key.public_key().as_ref())?;
        let same = prior.active && prior.cfg.digest == next.cfg.digest && prior.rolling == rolling;
        ensure!(same, "receipt conflict");
        parent.successor(&prior)?;
        if prior.completed {
            let ok = args.isolate.iter().all(|id| prior.isolated.contains(id));
            ensure!(
                ok && (!args.require_all || prior.isolated.is_empty()),
                "locked"
            );
            ps.retain(|m| m.target.is_some() && !prior.isolated.contains(m.id));
            return Ok(p.summary(&prior, ps.len(), &[]));
        }
        p.reisolate(&mut ps, &prior).await?.unwrap_or(prior)
    } else {
        let (mut iso, mut err) = (BTreeSet::new(), None);
        let proof = loop {
            let confirmed = p.isolate(&mut ps, &iso, false).await?;
            if let Some(e) = err
                && confirmed == iso
            {
                return Err(e);
            }
            iso = confirmed;
            match p.stage_and_cover(&ps, &iso).await {
                Ok(cov) => break cov,
                Err(e) if !args.require_all && Instant::now() < end => err = Some(e),
                Err(e) => return Err(e),
            }
        };
        p.save(proof, iso, false, true)?
    };
    let (mut retiring, op) = (
        Vec::new(),
        &Call::Publish(Change::Activate(receipt.data.to_vec())),
    );
    for m in ps.iter().filter(|m| m.target.is_none()) {
        if !matches!(m.send(m.current, op, end).await, Ok(Reply::Done)) {
            retiring.push(m.id);
        }
    }
    ps.retain(|m| m.target.is_some());
    while let Err(e) = p.activate(&ps, &receipt).await {
        if args.require_all || Instant::now() >= end {
            return Err(e);
        }
        receipt = p.reisolate(&mut ps, &receipt).await?.ok_or(e)?;
    }
    let done = p.save(
        receipt.cfg.coverage_digest.clone(),
        receipt.isolated,
        true,
        false,
    )?;
    Ok(p.summary(&done, ps.len(), &retiring))
}

pub(super) async fn catch_up(c: &Client, next: &Signed, id: &str, end: Instant) -> Result<()> {
    let ok = next.completed && next.isolated.contains(id);
    ensure!(ok, "expected isolated receipt");
    let target = Network::new(next.cfg.clone(), c.net.id.clone())?;
    let p = Participant {
        id,
        current: &c.net,
        target: Some(&target),
        storage: next.cfg.named(id).is_ok(),
    };
    let (call, mut sent) = (Call::Publish(Change::CatchUp(next.data.to_vec())), false);
    loop {
        ensure!(Instant::now() < end, "catch-up timed out");
        let dest = if let Ok((h, _, g, settled)) = p.probe_net(&target, end).await {
            if h == next.cfg.digest && g == next.cfg.generation && settled {
                return Ok(());
            }
            &*target
        } else {
            p.current
        };
        if !sent {
            match p.send(dest, &call, end).await {
                Ok(Reply::Done) => sent = true,
                Ok(_) => bail!("invalid ack"),
                Err(e) if offline(&e) => {}
                Err(e) => return Err(e),
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
}

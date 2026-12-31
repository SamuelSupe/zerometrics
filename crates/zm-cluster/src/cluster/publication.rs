//! The publisher is a short-lived client. Each participant owns its own
//! monotonic guard, recovery copy and pending vote. A candidate cannot
//! serve requests until a separate activation signature is verified.
mod publish;
mod rolling;
use super::{
    Network, Role,
    manifest::Signed,
    rpc, snapshot,
    wire::{self, Digest, Reply},
};
use anyhow::{Context, Result, ensure};
pub(super) use publish::{catch_up, publish};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, RwLock};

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

pub(super) fn host_id() -> Result<String> {
    let id = fs::read_to_string("/etc/machine-id")
        .context("stable /etc/machine-id is required for gateway shares")?;
    let id = id.trim();
    ensure!(
        id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid machine-id"
    );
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
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("LOCK"))?;
        file.try_lock().context("node state already in use")?;
        Ok(file)
    }
    pub(super) fn new(file: File, cluster: &str, id: &str) -> Result<Self> {
        #[cfg(target_os = "linux")]
        let socket = {
            use std::os::{
                linux::net::SocketAddrExt,
                unix::net::{SocketAddr, UnixListener},
            };
            let name = wire::sha256(format!("zerometrics/6/{cluster}/{id}").as_bytes());
            UnixListener::bind_addr(&SocketAddr::from_abstract_name(name)?)
                .context("duplicate live instance identity")?
        };
        Ok(Self {
            _lock: file,
            #[cfg(target_os = "linux")]
            _socket: socket,
        })
    }
}

pub(super) fn preflight(s: &Signed, id: &str) -> Result<Role> {
    let cfg = s.for_node(id)?;
    let role = rpc::role(&cfg, id)?;
    if matches!(role, Role::Insert | Role::Select) {
        ensure!(
            cfg.instance_hosts.get(id) == Some(&host_id()?),
            "wrong host for gateway quota identity"
        );
    }
    rpc::preflight(&cfg, id)?;
    Ok(role)
}

pub(super) struct Local {
    id: String,
    role: Role,
    dir: PathBuf,
    key: Arc<[u8]>,
    live: parking_lot::RwLock<Signed>,
    window: rolling::Window,
    gate: Arc<RwLock<()>>,
    fenced: AtomicBool,
    read_revocation: tokio::sync::watch::Sender<()>,
    retired: AtomicBool,
    stage: Mutex<Option<Vote>>,
    backup: parking_lot::Mutex<Option<super::archive::Backup>>,
}

pub(super) fn recover(
    dir: &Path,
    path: &Path,
    key: &[u8],
    id: &str,
    join: bool,
    previous: Option<&Path>,
) -> Result<Signed> {
    let local = dir.join("active.yaml");
    if local.try_exists()? {
        ensure!(!join, "joining requires a fresh node identity");
        let last = Signed::load(&local, key)?;
        // An invalid mount, including a stale ConfigMap, must never
        // reset a node's persisted generation or change its identity.
        preflight(&last, id)?;
        return Ok(last);
    }
    let candidate = Signed::load(path, key)?;
    preflight(&candidate, id)?;
    // Only a staged, already commissioned participant may act on an
    // intermediate endorsement. A blank directory has no vote or phase
    // record, so admitting it here would bypass ordered activation.
    ensure!(
        !candidate.active || candidate.completed,
        "a new local identity needs a completed deployment receipt"
    );
    if !candidate.active || join {
        let parent = Signed::load(previous.context("--join needs --previous-config")?, key)?;
        ensure!(
            join && !candidate.active && parent.active && rpc::role(&parent.cfg, id).is_err(),
            "joining identity must be new"
        );
        parent.successor(&candidate)?;
        if let Ok(node) = candidate.cfg.named(id) {
            ensure!(
                node.standby || !candidate.cfg.previous.is_empty(),
                "new storage must join through dual routing or standby"
            );
        }
    }
    ensure!(candidate.cfg.current(), "initial configuration expired");
    Ok(candidate)
}

impl Local {
    pub(super) fn open(
        dir: PathBuf,
        key: Arc<[u8]>,
        id: String,
        live: Signed,
    ) -> Result<Arc<Self>> {
        let role = preflight(&live, &id)?;
        let vote = dir.join("pending.json");
        let mut staged = None;
        if vote.try_exists()? {
            let v: Vote = serde_json::from_slice(&fs::read(&vote)?)?;
            if v.generation > live.cfg.generation || !live.active {
                ensure!(
                    (v.generation == live.cfg.generation + 1
                        && v.parent == snapshot::name(&live.cfg.digest))
                        || (!live.active && v.digest == live.cfg.digest),
                    "conflicting staged configuration"
                );
                staged = Some(v);
            } else {
                ensure!(
                    v.generation < live.cfg.generation || v.digest == live.cfg.digest,
                    "conflicting activation"
                );
                fs::remove_file(&vote)?;
                snapshot::sync_dir(&dir)?;
            }
        }
        if !dir.join("active.yaml").try_exists()? {
            snapshot::atomic(&dir.join("active.yaml"), &live.data)?;
        }
        let window = rolling::Window::recover(&dir, &key, &live, role)?;
        let fenced = !live.active || staged.as_ref().is_some_and(|v| v.fenced);
        Ok(Arc::new(Self {
            dir,
            id,
            role,
            live: parking_lot::RwLock::new(live),
            window,
            key,
            gate: Arc::new(RwLock::new(())),
            fenced: AtomicBool::new(fenced),
            read_revocation: tokio::sync::watch::Sender::new(()),
            retired: AtomicBool::new(false),
            stage: Mutex::new(staged),
            backup: Default::default(),
        }))
    }
    pub(super) fn serves(&self) -> bool {
        let live = self.live.read();
        live.active
            && live.cfg.current()
            && !self.retired.load(Ordering::Acquire)
            && !self.fenced.load(Ordering::Acquire)
    }
    pub(super) fn backup_held(&self) -> bool {
        self.backup.lock().as_ref().is_some_and(|s| s.frozen())
    }
    pub(super) fn read_revocation(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        (self.role == Role::Select).then(|| self.read_revocation.subscribe())
    }
    pub(super) async fn admit(&self, admin: bool) -> Result<OwnedRwLockReadGuard<()>> {
        let permit = self.gate.clone().read_owned().await;
        ensure!(
            !self.retired.load(Ordering::Acquire)
                && self.live.read().active
                && (admin || !self.fenced.load(Ordering::Acquire)),
            "configuration fence in progress"
        );
        if self.role == Role::Insert && !admin {
            ensure!(!self.backup_held(), "backup barrier in progress");
        }
        Ok(permit)
    }
    // A queued write owns its admission guard until replication finishes.
    // The matching release also proves the process didn't restart mid-cut.
    pub(super) async fn backup_barrier(
        &self,
        barrier: super::archive::Barrier,
        metrics: &super::Metrics,
    ) -> Result<Reply> {
        use super::archive::Barrier;
        ensure!(self.role == Role::Insert, "expected a write gateway");
        let failures = metrics.async_failed_requests.load(Ordering::Relaxed);
        let _guard = self.gate.write().await;
        let mut current = self.backup.lock();
        match barrier {
            Barrier::Hold(stamp) => {
                ensure!(
                    metrics.async_failed_requests.load(Ordering::Relaxed) == failures,
                    "queued writes failed during the backup barrier"
                );
                ensure!(
                    self.serves() && stamp.frozen() && stamp.at <= super::wall_ms() + 2000,
                    "inactive backup barrier"
                );
                ensure!(
                    current
                        .as_ref()
                        .is_none_or(|s| !s.frozen() || s.id == stamp.id),
                    "a backup is in progress"
                );
                *current = Some(stamp);
            }
            Barrier::Release(id) => {
                ensure!(
                    current.as_ref().is_some_and(|s| s.id == id && s.frozen()),
                    "missing or expired write barrier"
                );
                *current = None;
            }
        }
        Ok(Reply::Done)
    }
    fn validate(&self, next: &Signed) -> Result<()> {
        // An isolated member can replay a chain of expired receipts.
        // Expired generations still fail the data plane's lease check.
        ensure!(
            next.cfg.current() || (next.completed && next.isolated.contains(&self.id)),
            "candidate lease expired"
        );
        if self.live.read().active {
            self.live.read().successor(next)?;
        } else {
            ensure!(
                self.live.read().cfg.digest == next.cfg.digest,
                "join configuration mismatch"
            );
        }
        if rpc::role(&next.cfg, &self.id).is_err() {
            ensure!(
                !matches!(self.role,Role::Storage(n) if self.live.read().cfg.route()?.nodes().contains(&n)),
                "drain storage before removal"
            );
        } else {
            ensure!(
                preflight(next, &self.id)? == self.role,
                "identity changed roles"
            );
        }
        Ok(())
    }
    async fn check_stores(&self, next: &Signed) -> Result<()> {
        if !matches!(self.role, Role::Storage(_)) || next.cfg.named(&self.id).is_err() {
            return Ok(());
        }
        let deployed = next.for_node(&self.id)?;
        let current = self.live.read().for_node(&self.id)?.records()?;
        let mut pool = None;
        for (id, r) in deployed.records()? {
            if !r.tenant.policy.remote() || r.delete_after.is_some() {
                continue;
            }
            if self.live.read().active
                && current.get(&id).is_some_and(|prev| {
                    prev.tenant.policy.remote()
                        && prev.binding_version == r.binding_version
                        && prev.tenant.storage_binding == r.tenant.storage_binding
                })
            {
                continue;
            }
            // Check a changed destination before any durable vote. An
            // unrelated backend outage must never prevent a revocation.
            let path = &deployed.named(&self.id)?.data_dir;
            let p = pool.get_or_insert_with(|| {
                crate::storage::object::Pool::scoped(
                    &deployed.platform,
                    &deployed.cluster_id,
                    path,
                    Some(&self.id),
                )
            });
            p.check_binding(&r).await?;
        }
        Ok(())
    }
    async fn apply(&self, next: &Signed, vote: Option<&Vote>) -> Result<()> {
        ensure!(next.active, "candidate has no activation endorsement");
        self.validate(next)?;
        if let Some(v) = vote {
            ensure!(v.digest == next.cfg.digest, "staged generation fork");
        }
        let _guard = self.gate.write().await;
        snapshot::atomic(&self.dir.join("active.yaml"), &next.data)?;
        self.retired.store(true, Ordering::Release);
        Ok(())
    }
    async fn catch_up(&self, next: &Signed, stage: &mut Option<Vote>) -> Result<()> {
        ensure!(
            next.completed && next.isolated.contains(&self.id),
            "catch-up requires a completed receipt for this identity"
        );
        let live = self.live.read().clone();
        if live.active && next.cfg.digest == live.cfg.digest {
            // A member lost after activation may still accept the parent.
            // The completed receipt proves the other voters closed it.
            if self.previous_route()?.is_some() {
                let digest = live.cfg.digest;
                self.close_readers(digest)?;
                self.open_writers(digest)?;
                self.seal(digest).await?;
            }
            return Ok(());
        }
        ensure!(
            self.window.finished(),
            "finish catching up the preceding generation first"
        );
        self.validate(next)?;
        if let Some(v) = stage
            && v.digest != next.cfg.digest
        {
            // A minority vote for another proposal can never be activated
            // once the publisher proved this successor on a majority.
            ensure!(
                v.generation == next.cfg.generation && v.parent == next.cfg.parent_digest,
                "unrelated pending generation"
            );
            self.finish_activation(stage)?;
        }
        self.check_stores(next).await?;
        self.apply(next, stage.as_ref()).await
    }

    pub(super) async fn handle(&self, request: Change) -> Result<Reply> {
        if matches!(request, Change::Probe) {
            let live = self.live.read().clone();
            return Ok(Reply::Data(wire::encode(&(
                live.cfg.digest,
                self.serves() && self.window.drained() && self.window.ready(),
                live.cfg.generation,
                live.active
                    && self.window.finished()
                    && !self.retired.load(Ordering::Acquire)
                    && !self.fenced.load(Ordering::Acquire),
            ))?));
        }
        let mut stage = self.stage.lock().await;
        ensure!(
            !self.retired.load(Ordering::Acquire),
            "activation pending local restart"
        );
        let path = self.dir.join("pending.json");
        match request {
            Change::Check(data) => {
                ensure!(
                    self.window.finished() && !self.backup_held(),
                    "previous rollout or backup incomplete"
                );
                let next = Signed::verify(data, &self.key)?;
                ensure!(
                    !next.active && stage.as_ref().is_none_or(|v| v.digest == next.cfg.digest),
                    "another candidate is already staged"
                );
                self.validate(&next)?;
                self.check_stores(&next).await?;
            }
            Change::Stage(data) => {
                let next = Signed::verify(data, &self.key)?;
                ensure!(!next.active, "expected a candidate");
                self.validate(&next)?;
                if let Some(v) = &*stage {
                    ensure!(
                        v.digest == next.cfg.digest,
                        "conflicting candidate for staged generation"
                    );
                } else {
                    let v = Vote {
                        generation: next.cfg.generation,
                        parent: next.cfg.parent_digest.clone(),
                        digest: next.cfg.digest,
                        retiring_storage: matches!(self.role, Role::Storage(_))
                            && next.cfg.named(&self.id).is_err(),
                        fenced: false,
                    };
                    snapshot::atomic(&path, &serde_json::to_vec(&v)?)?;
                    *stage = Some(v);
                }
            }
            Change::Fence(digest) => {
                let vote = stage.as_mut().context("nothing staged")?;
                ensure!(vote.digest == digest, "wrong staged digest");
                // Writes must finish under the old grant. A read can be
                // waiting on an unavailable archive, so revoke it before
                // draining. Live topology changes never fence readers.
                let _guard = if self.role == Role::Select {
                    None
                } else {
                    Some(self.gate.write().await)
                };
                vote.fenced = true;
                snapshot::atomic(&path, &serde_json::to_vec(vote)?)?;
                self.fenced.store(true, Ordering::Release);
                if self.role == Role::Select {
                    self.read_revocation.send_replace(());
                    drop(self.gate.write().await);
                }
                if vote.retiring_storage {
                    self.window.vacate().await?;
                }
            }
            Change::Activate(data) => {
                let next = Signed::verify(data, &self.key)?;
                let live = self.live.read().clone();
                if live.active && next.active && next.cfg.digest == live.cfg.digest {
                    ensure!(
                        stage.as_ref().is_none_or(|v| v.digest == next.cfg.digest),
                        "another generation is already staged"
                    );
                    return Ok(Reply::Done);
                }
                let vote = stage.as_ref().context("nothing staged")?;
                ensure!(
                    vote.digest == next.cfg.digest && next.active,
                    "wrong activation"
                );
                if next.rolling && rpc::role(&next.cfg, &self.id).is_ok() {
                    self.roll(next).await?;
                    self.finish_activation(&mut stage)?;
                } else {
                    ensure!(vote.fenced, "missing durable fence");
                    self.apply(&next, Some(vote)).await?;
                }
            }
            Change::CloseReaders(digest) => self.close_readers(digest)?,
            Change::OpenWriters(digest) => self.open_writers(digest)?,
            Change::Seal(digest) => self.seal(digest).await?,
            Change::CatchUp(data) => {
                let next = Signed::verify(data, &self.key)?;
                self.catch_up(&next, &mut stage).await?;
            }
            Change::Probe => unreachable!(),
        }
        Ok(Reply::Done)
    }

    /// Poll the file itself so a projected ConfigMap symlink swap is seen.
    /// A broken candidate is logged once per content change.
    pub(super) async fn watch(&self, path: &Path) -> Result<Signed> {
        let mut seen = None;
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if self.retired.load(Ordering::Acquire) {
                return Signed::load(&self.dir.join("active.yaml"), &self.key);
            }
            let Ok(data) = fs::read(path) else { continue };
            let fingerprint = wire::sha256(&data);
            if seen == Some(fingerprint) {
                continue;
            }
            seen = Some(fingerprint);
            let result = async {
                let next = Signed::verify(data, &self.key)?;
                let current = self.live.read().clone();
                if next.cfg.generation < current.cfg.generation {
                    return Ok(());
                }
                let mut stage = self.stage.lock().await;
                ensure!(!self.retired.load(Ordering::Acquire), "already activated");
                if next.isolated.contains(&self.id) {
                    return self.catch_up(&next, &mut stage).await;
                }
                if next.cfg.digest == current.cfg.digest && next.active == current.active {
                    return Ok(());
                }
                // A projected receipt must not switch writers ahead of readers.
                // The publisher drives the role barriers for live routes.
                ensure!(next.completed, "waiting for completed deployment");
                ensure!(!next.rolling, "waiting for ordered rolling activation");
                self.apply(&next, stage.as_ref()).await
            }
            .await;
            if let Err(e) = result {
                tracing::warn!(error=%e,generation=self.live.read().cfg.generation,"kept last valid deployment");
            }
        }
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

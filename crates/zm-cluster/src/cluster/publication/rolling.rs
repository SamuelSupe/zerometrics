//! A storage accepts at most two adjacent layouts. A gateway switches the
//! client used for new requests and keeps each old request's client alive.
use super::*;
use crate::cluster::{Client, Hub, ring::Route, volume, wire::Call};
use parking_lot::RwLock as State;
use std::sync::{OnceLock, Weak};

enum Endpoint {
    Storage(volume::Handle),
    Gateway(Weak<Hub>),
}

pub(super) struct Window {
    endpoint: OnceLock<Endpoint>,
    previous: State<Option<Signed>>,
    readers_closed: AtomicBool,
    writers_open: AtomicBool,
    draining: State<Weak<Client>>,
}

impl Window {
    pub(super) fn recover(dir: &Path, key: &[u8], live: &Signed, role: Role) -> Result<Self> {
        let path = dir.join("overlap.yaml");
        let previous = if matches!(role, Role::Storage(_)) && path.try_exists()? {
            let parent = Signed::load(&path, key)?;
            if parent.cfg.digest == live.cfg.digest {
                // Crashed between saving the parent and installing the child.
                None
            } else {
                ensure!(
                    parent.active && live.rolling,
                    "unexpected overlapping deployment"
                );
                parent.successor(live)?;
                Some(parent)
            }
        } else {
            None
        };
        let marker = dir.join("readers.closed");
        let closed = marker.try_exists()? && fs::read(marker)? == live.cfg.digest;
        let marker = dir.join("writers.open");
        let opened = marker.try_exists()? && fs::read(marker)? == live.cfg.digest;
        Ok(Self {
            writers_open: AtomicBool::new(opened),
            previous: State::new(previous),
            readers_closed: AtomicBool::new(closed),
            endpoint: Default::default(),
            draining: Default::default(),
        })
    }
    pub(super) async fn vacate(&self) -> Result<()> {
        let Some(Endpoint::Storage(handle)) = self.endpoint.get() else {
            anyhow::bail!("missing retirement volume");
        };
        handle.vacate().await
    }
    pub(super) fn ready(&self) -> bool {
        match self.endpoint.get() {
            Some(Endpoint::Gateway(hub)) => hub.upgrade().is_some_and(|h| h.witnessed()),
            Some(Endpoint::Storage(_)) => true,
            None => false,
        }
    }
    pub(super) fn drained(&self) -> bool {
        self.draining.read().strong_count() == 0
    }
    pub(super) fn finished(&self) -> bool {
        self.previous.read().is_none() && self.drained()
    }
}

impl Local {
    pub(in crate::cluster) fn storage(&self, handle: volume::Handle) -> Result<()> {
        self.window
            .endpoint
            .set(Endpoint::Storage(handle))
            .ok()
            .context("duplicate storage")
    }
    pub(in crate::cluster) fn gateway(&self, hub: &Arc<Hub>) -> Result<()> {
        self.window
            .endpoint
            .set(Endpoint::Gateway(Arc::downgrade(hub)))
            .ok()
            .context("duplicate hub")
    }
    pub(in crate::cluster) fn previous_route(&self) -> Result<Option<Route>> {
        self.window
            .previous
            .read()
            .as_ref()
            .map(|p| p.cfg.route())
            .transpose()
    }
    pub(in crate::cluster) fn known(&self, layout: &[u8]) -> bool {
        self.live.read().cfg.digest == layout
            || self
                .window
                .previous
                .read()
                .as_ref()
                .is_some_and(|v| v.cfg.digest == layout)
    }
    /// Authenticate the digest and the operation epoch together. A caller
    /// cannot place an old write inside a frame carrying the new digest.
    pub(in crate::cluster) fn authorize(
        &self,
        layout: &[u8],
        from: Role,
        call: Option<&Call>,
    ) -> Result<()> {
        let live = self.live.read();
        let cfg = if live.cfg.digest == layout {
            // A bootstrapping gateway may already have a projected
            // successor receipt. Do not let it bypass the reader drain.
            ensure!(
                from != Role::Insert
                    || self
                        .window
                        .previous
                        .read()
                        .as_ref()
                        .is_none_or(|old| old.cfg.digest == layout)
                    || self.window.writers_open.load(Ordering::Acquire),
                "new writer route not open"
            );
            live.cfg.clone()
        } else {
            let prior = self.window.previous.read();
            let parent = prior
                .as_ref()
                .filter(|p| p.cfg.digest == layout)
                .context("obsolete cluster layout")?;
            ensure!(
                from == Role::Insert
                    || (from == Role::Select
                        && !self.window.readers_closed.load(Ordering::Acquire)),
                "predecessor closed"
            );
            parent.cfg.clone()
        };
        ensure!(cfg.current(), "configuration lease expired");
        let epoch = cfg.generation * 2 + u64::from(!cfg.previous.is_empty());
        let valid = match call {
            Some(Call::OpenRead { parts, .. }) => parts.iter().all(|p| p.epoch == epoch),
            Some(Call::WriteBatch(batch)) => batch.iter().all(|w| w.epoch == epoch),
            Some(Call::Scan { tickets, .. }) => tickets.iter().all(|t| t.epoch == epoch),
            _ => true,
        };
        ensure!(valid, "request generation mismatch");
        Ok(())
    }
    pub(super) fn finish_activation(&self, stage: &mut Option<Vote>) -> Result<()> {
        let path = self.dir.join("pending.json");
        if path.try_exists()? {
            fs::remove_file(path)?;
            snapshot::sync_dir(&self.dir)?;
        }
        *stage = None;
        Ok(())
    }
    pub(super) async fn roll(&self, next: Signed) -> Result<()> {
        self.validate(&next)?;
        let current = self.live.read().clone();
        ensure!(
            next.rolling && next.active && !self.backup_held(),
            "invalid overlapping activation"
        );
        let cfg = next.for_node(&self.id)?;
        let active = self.dir.join("active.yaml");
        match self.window.endpoint.get().context("listener not ready")? {
            Endpoint::Storage(handle) => {
                if current.active {
                    snapshot::atomic(&self.dir.join("overlap.yaml"), &current.data)?;
                }
                snapshot::atomic(&active, &next.data)?;
                if current.active {
                    handle.route(Some(cfg)).await?;
                    self.window.readers_closed.store(false, Ordering::Release);
                    self.window.writers_open.store(false, Ordering::Release);
                    *self.window.previous.write() = Some(current);
                }
            }
            Endpoint::Gateway(weak) => {
                let hub = weak.upgrade().context("gateway unavailable")?;
                let ready = hub.prepare(cfg).await?;
                snapshot::atomic(&active, &next.data)?;
                *self.window.draining.write() = hub.switch(ready);
            }
        }
        *self.live.write() = next;
        self.fenced.store(false, Ordering::Release);
        Ok(())
    }
    pub(super) fn close_readers(&self, digest: Digest) -> Result<()> {
        ensure!(
            matches!(self.role, Role::Storage(_)) && self.live.read().cfg.digest == digest,
            "wrong read barrier generation"
        );
        snapshot::atomic(&self.dir.join("readers.closed"), &digest)?;
        self.window.readers_closed.store(true, Ordering::Release);
        Ok(())
    }
    pub(super) fn open_writers(&self, digest: Digest) -> Result<()> {
        ensure!(
            self.live.read().cfg.digest == digest
                && self.window.readers_closed.load(Ordering::Acquire),
            "missing read barrier"
        );
        snapshot::atomic(&self.dir.join("writers.open"), &digest)?;
        self.window.writers_open.store(true, Ordering::Release);
        Ok(())
    }
    pub(super) async fn seal(&self, digest: Digest) -> Result<()> {
        ensure!(
            self.live.read().cfg.digest == digest
                && self.window.writers_open.load(Ordering::Acquire),
            "wrong seal generation or missing reader barrier"
        );
        let Some(Endpoint::Storage(handle)) = self.window.endpoint.get() else {
            anyhow::bail!("only storage can close predecessor routing")
        };
        // Stop accepting predecessor work before withdrawing its route.
        // Current data calls continue during both operations.
        *self.window.previous.write() = None;
        handle.route(None).await?;
        let path = self.dir.join("overlap.yaml");
        if path.try_exists()? {
            fs::remove_file(path)?;
            snapshot::sync_dir(&self.dir)?;
        }
        Ok(())
    }
}

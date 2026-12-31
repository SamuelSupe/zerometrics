//! A brief write fence aligns all local snapshot cuts. Once every owner
//! has a cut, writes resume. One background encoder per node walks the
//! immutable views without making a remote request to another storage node.
use super::*;
use crate::{
    cluster::{archive::Backup, snapshot::PIECE},
    storage::object::transfer::Piece,
};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    sync::atomic::AtomicBool,
};

struct Files {
    root: tempfile::TempDir,
    parts: Mutex<BTreeMap<Shard, BTreeMap<TenantId, Piece>>>,
    error: AtomicBool,
    copying: AtomicBool,
    open: AtomicBool,
}
impl Files {
    fn path(&self, s: Shard, t: TenantId) -> PathBuf {
        self.root.path().join(format!("{s}-{t}.zmt"))
    }
}
pub(super) struct Capture {
    pub stamp: Backup,
    files: Arc<Files>,
}
impl Drop for Capture {
    fn drop(&mut self) {
        self.files.open.store(false, Relaxed);
    }
}
impl Capture {
    pub(super) fn busy(&self) -> bool {
        self.files.copying.load(Relaxed)
    }
    pub(super) fn inventory(&self, s: Shard) -> Result<Reply> {
        ensure!(!self.files.error.load(Relaxed), "backup encoding failed");
        Ok(match self.files.parts.lock().get(&s) {
            Some(p) => Reply::Inventory(p.clone()),
            None => Reply::Pending,
        })
    }
    pub(super) fn fetch(&self, s: Shard, t: TenantId, offset: u64) -> Result<Reply> {
        let size = self
            .files
            .parts
            .lock()
            .get(&s)
            .and_then(|m| m.get(&t))
            .context("unavailable backup part")?
            .size;
        ensure!(offset < size, "invalid backup offset");
        let mut f = File::open(self.files.path(s, t))?;
        f.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0; PIECE.min((size - offset) as usize)];
        f.read_exact(&mut buf)?;
        Ok(Reply::Data(buf))
    }
}
impl Volume {
    pub(super) fn capture(&mut self, stamp: Backup, revision: u64) -> Result<Reply> {
        ensure!(
            self.route.pending.is_none()
                && revision == self.route.revision()
                && !stamp.ready
                && stamp.valid(),
            "obsolete backup cut"
        );
        if let Some(active) = &self.capture {
            ensure!(active.stamp.id == stamp.id, "another backup in progress");
            return Ok(Reply::Done);
        }
        if self.cells.iter().any(Cell::busy) {
            return Ok(Reply::Pending);
        }
        let mut views = Vec::new();
        for c in &mut self.cells {
            let slot = c.machine.shard;
            if !self.route.owners(slot).contains(&self.node) {
                continue;
            }
            ensure!(
                !c.damaged
                    && c.machine
                        .state
                        .tenants
                        .values()
                        .all(|p| p.record.restoring.is_none() && !p.record.purging()),
                "unclean snapshot source"
            );
            let mut cut = vec![];
            for (&t, l) in &mut c.machine.live {
                if !c.machine.state.tenants[&t]
                    .record
                    .tenant
                    .policy
                    .tiers
                    .is_empty()
                    && !l.db.prepare_backup(stamp.at)?
                {
                    return Ok(Reply::Pending);
                }
                let s = l.db.snapshot(stamp.at);
                if s.series_count() > 0 {
                    cut.push((t, s, l.orders.clone()));
                }
            }
            views.push((slot, cut));
        }
        let files = Arc::new(Files {
            root: tempfile::Builder::new()
                .prefix("out-backup-")
                .tempdir_in(self.wal.root.path.join("repair"))?,
            error: false.into(),
            copying: true.into(),
            open: true.into(),
            parts: Default::default(),
        });
        self.capture = Some(Capture {
            stamp: stamp.clone(),
            files: files.clone(),
        });
        #[cfg(feature = "fault-injection")]
        let root = self.wal.root.path.clone();
        tokio::task::spawn_blocking(move || {
            let valid = || files.open.load(Relaxed) && stamp.valid();
            let encode = || -> Result<()> {
                #[cfg(feature = "fault-injection")]
                crate::cluster::pause_before(&root, "BACKUP_ENCODE", revision)?;
                for (slot, cut) in views {
                    ensure!(valid(), "snapshot released");
                    let mut parts = BTreeMap::new();
                    for (t, s, orders) in cut {
                        let path = files.path(slot, t);
                        s.export_tenant(File::create_new(&path)?, Some(&orders), valid)?;
                        parts.insert(t, Piece::inspect(&path)?);
                    }
                    files.parts.lock().insert(slot, parts);
                }
                Ok(())
            };
            if let Err(e) = encode() {
                files.error.store(true, Relaxed);
                tracing::warn!(error=%e,"backup cut failed");
            }
            files.copying.store(false, Relaxed);
        });
        Ok(Reply::Done)
    }
    pub(super) fn archive(&mut self, id: Id) -> Result<&mut Capture> {
        self.capture
            .as_mut()
            .filter(|v| v.stamp.id == id && v.stamp.valid())
            .context("backup cut not available")
    }
}

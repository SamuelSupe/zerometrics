//! Every owner hashes exactly the portable stream a repair would transfer.
//! Retain only its immutable view until the coordinator requests that digest.
use super::*;
use crate::{cluster::Orders, storage::Snapshot};
use ring::digest::{Context as Sha256, SHA256};
use std::io::{self, BufWriter};

struct Measure<W> {
    out: W,
    hash: Sha256,
    size: u64,
}
impl<W: Write> Write for Measure<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let n = self.out.write(data)?;
        self.hash.update(&data[..n]);
        self.size += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

pub(super) struct Frozen {
    pub(super) snapshot: Snapshot,
    pub(super) orders: Arc<RwLock<Orders>>,
}
impl Frozen {
    pub(super) fn stream(&self, out: impl Write, open: &AtomicBool) -> Result<Piece> {
        let mut measure = Measure {
            out,
            hash: Sha256::new(&SHA256),
            size: 0,
        };
        self.snapshot
            .stream_tenant(&mut measure, Some(&self.orders), || open.load(Relaxed))?;
        Ok(Piece {
            digest: measure.hash.finish().as_ref().try_into()?,
            size: measure.size,
        })
    }
}

pub(super) enum Part {
    Pinned(Arc<Frozen>, Piece),
    Preparing,
    Ready,
    Failed,
}

impl Session {
    pub(super) fn inspect(&self, tenant: TenantId, view: Frozen) -> Result<Piece> {
        let piece = view.stream(io::sink(), &self.open)?;
        self.metrics
            .repair_inventory_bytes
            .fetch_add(piece.size, Relaxed);
        self.exports
            .lock()
            .insert(tenant, Part::Pinned(Arc::new(view), piece.clone()));
        Ok(piece)
    }

    // A replacement is atomic per slot. Reconstruct tenants already at
    // the target digest from the same cut, never from the live head.
    // Reuse an outgoing file, or keep at most one local temporary per build.
    pub(super) fn with_local<T>(
        &self,
        tenant: TenantId,
        part: &Piece,
        install: impl FnOnce(&Path) -> Result<T>,
    ) -> Result<T> {
        let view = match self.exports.lock().get(&tenant) {
            Some(Part::Pinned(view, digest)) if digest == part => Some(view.clone()),
            Some(Part::Ready) => None,
            _ => bail!("local cut unavailable"),
        };
        if let Some(view) = view {
            let tmp = tempfile::NamedTempFile::new_in(&self.root)?;
            let actual = view.stream(BufWriter::new(tmp.as_file()), &self.open)?;
            ensure!(&actual == part, "local repair contents changed");
            install(tmp.path())
        } else {
            install(&self.outgoing(tenant))
        }
    }

    pub(super) fn readable(self: &Arc<Self>, tenant: TenantId) -> Result<bool> {
        let mut parts = self.exports.lock();
        let part = parts
            .get_mut(&tenant)
            .context("no repair snapshot for tenant")?;
        match part {
            Part::Preparing => return Ok(false),
            Part::Ready => return Ok(true),
            Part::Failed => bail!("unable to reconstruct repair snapshot"),
            Part::Pinned(..) => {}
        }
        let Part::Pinned(view, expected) = std::mem::replace(part, Part::Preparing) else {
            unreachable!()
        };
        drop(parts);
        let session = self.clone();
        tokio::task::spawn_blocking(move || {
            let prepare = || -> Result<()> {
                let file = File::create_new(session.outgoing(tenant))?;
                // This outgoing file has no authority after a crash. Only
                // the receiving end promises a durable resumable offset.
                let actual = view.stream(BufWriter::new(file), &session.open)?;
                ensure!(actual == expected, "pinned repair contents changed");
                session
                    .metrics
                    .repair_staged_bytes
                    .fetch_add(actual.size, Relaxed);
                Ok(())
            };
            let state = match prepare() {
                Ok(()) => Part::Ready,
                Err(e) => {
                    tracing::warn!(tenant=%tenant, slot=session.shard, error=%e, "failed to stage repair stream");
                    Part::Failed
                }
            };
            session.exports.lock().insert(tenant, state);
        });
        Ok(false)
    }
}

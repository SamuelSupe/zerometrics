use super::super::format;
use super::*;
use crate::{
    model,
    storage::{
        Snapshot, codec,
        segment::{Buffers, Cursor, Segment},
    },
};
use parking_lot::RwLock;
use std::{io::BufWriter, sync::atomic::Ordering};

/// The caller excludes writes during this cut. The checkpoint drains the
/// actor's previous maintenance turn. Existing queries keep their snapshots.
pub struct Pause(crate::storage::Database);
impl Drop for Pause {
    fn drop(&mut self) {
        self.0.inner.core.exporting.store(false, Ordering::Release);
    }
}
impl crate::storage::Database {
    pub fn pause_for_export(&self) -> Result<Pause> {
        let core = &self.inner.core;
        let _barrier = core.ordered.lock();
        ensure!(
            !core.exporting.swap(true, Ordering::AcqRel),
            "another export is in progress"
        );
        Ok(Pause(self.clone()))
    }
    pub fn export_snapshot(&self, at: i64, valid: impl Fn() -> bool) -> Result<Snapshot> {
        let core = &self.inner.core;
        while !crate::storage::rollup::prepare_backup(core, at)? {
            ensure!(valid(), "tenant export expired");
        }
        Ok(self.snapshot())
    }
}
impl Snapshot {
    /// Called behind a committed per-tenant barrier after the head is sealed.
    /// Pinning the snapshot also pins the local parts and object generations.
    pub fn export_tenant(
        &self,
        file: File,
        orders: Option<&RwLock<Orders>>,
        valid: impl Fn() -> bool,
    ) -> Result<()> {
        self.stream_tenant(BufWriter::new(&file), orders, &valid)?;
        file.sync_all()?;
        ensure!(valid(), "expired tenant export");
        Ok(())
    }
    pub fn stream_tenant(
        &self,
        mut out: impl Write,
        orders: Option<&RwLock<Orders>>,
        valid: impl Fn() -> bool,
    ) -> Result<()> {
        ensure!(
            (self.core.replicated || self.pending_min() == i64::MAX) && valid(),
            "unsealed tenant backup"
        );
        let cfg = self.config();
        let identity = cfg.identity.clone().context("unbound tenant")?;
        let series = u32::try_from(self.series_count())?;
        let last = self
            .core
            .manifest
            .lock()
            .load_latest(&cfg.data_dir, series as usize)?;
        // A hot page or disk-cache hit is not evidence that the archived
        // bytes are intact. Inspect committed raw files independently.
        let raw = self
            .core
            .manifest
            .lock()
            .book
            .raw
            .values()
            .map(|v| v.object.clone())
            .collect::<Vec<_>>();
        for r in raw {
            ensure!(valid(), "expired tenant export");
            let binding = cfg
                .archive
                .as_ref()
                .context("missing raw archive binding")?;
            binding
                .wait(binding.inspect_raw(&r))
                .context("raw archive verification unavailable")?;
        }
        write_frame(
            &mut out,
            &Frame::Start(Header {
                identity: identity.clone(),
                replicated: self.core.replicated,
                policy: cfg.policy_version,
                metadata: (*self.metadata()).clone(),
                retained: self.state.retained_from,
                sealed: self.core.sealed_before.load(Ordering::Acquire),
                series,
            }),
        )?;
        let order = |id: u32| -> Result<Order> {
            if let Some(o) = orders {
                o.read().get(id as usize).context("missing backup order")
            } else {
                Ok(Order {
                    ordinal: id,
                    ..Default::default()
                })
            }
        };
        let mut buf = Buffers::default();
        for start in (0..series).step_by(128) {
            ensure!(valid(), "expired tenant export");
            let ids = (start..(start + 128).min(series)).collect::<Vec<_>>();
            let mut boundary = vec![vec![]; ids.len()];
            if let Some(prefix) = &self.state.boundary {
                prefix.collect(&ids, i64::MIN, i64::MAX, &mut boundary, &mut buf)?;
            }
            let raw = self.raw_with(&ids, i64::MIN, i64::MAX, &mut buf)?;
            let mut rows = Vec::new();
            let mut bytes = 0;
            for ((id, points), mut prefix) in ids.into_iter().zip(raw).zip(boundary) {
                ensure!(prefix.len() <= 1, "duplicate series boundary");
                let key = self.core.catalog.read().key(id).to_vec();
                let row = Series {
                    key,
                    order: order(id)?,
                    // A repair pin includes the unsealed head at its high-water mark.
                    // The persisted latest index covers the sealed prefix only.
                    last: points
                        .last()
                        .map(|p| super::Last::from_sample(p.as_ref()))
                        .unwrap_or_else(|| last.get_persisted(id)),
                    boundary: prefix.pop(),
                    points,
                };
                bytes += row.frame_bytes();
                rows.push(row);
                if bytes >= 1 << 20 {
                    write_frame(&mut out, &Frame::Rows(std::mem::take(&mut rows)))?;
                    bytes = 0;
                }
            }
            if !rows.is_empty() {
                write_frame(&mut out, &Frame::Rows(rows))?;
            }
        }
        for (tier, windows) in self.state.rollups.iter() {
            let mut previous = None;
            for (&end, w) in windows {
                ensure!(valid(), "expired tenant export");
                // Replicas choose their own physical tier. Only standalone
                // backups retain a remote placement hint.
                let mut frames = WindowFrames::begin(
                    &mut out,
                    tier,
                    end,
                    !self.core.replicated && w.remote.is_some(),
                )?;
                let mut push = |mut column: Column| -> Result<()> {
                    ensure!(
                        column.id < series
                            && column.order == order(column.id)?
                            && self.core.catalog.read().key_equals(column.id, &column.key),
                        "archive dictionary mismatch"
                    );
                    column.kind = self
                        .state
                        .metadata
                        .get(model::label(&column.key, model::NAME))
                        .map(|m| m.kind)
                        .unwrap_or_default();
                    ensure!(valid(), "expired tenant export");
                    frames.push(&mut out, column)
                };
                if let Some(r) = &w.remote {
                    r.validate(&identity)?;
                    if previous.as_ref().is_none_or(|(d, _, _)| d != &r.digest) {
                        let b = cfg.archive.as_ref().context("missing source binding")?;
                        let data = b.wait(b.inspect(r)).context("backup source unavailable")?;
                        let index = format::verify(r, &data)?;
                        previous = Some((r.digest, index, data));
                    }
                    let (_, index, data) = previous.as_ref().unwrap();
                    for block in index.blocks.iter().filter(|v| v.end == end) {
                        ensure!(valid(), "expired tenant export");
                        for col in format::decode(
                            block,
                            &data[block.offset as usize..(block.offset + block.size) as usize],
                        )? {
                            push(col)?;
                        }
                    }
                } else {
                    let mut points = Vec::new();
                    let mut words = Vec::new();
                    for part in &w.parts {
                        let file = Segment::open(&w.dir, part.clone())?;
                        let mut cursor = Cursor::new(&file)?;
                        while let Some(id) = cursor.id() {
                            points.clear();
                            cursor.take(&mut points)?;
                            let key = self.core.catalog.read().key(id).to_vec();
                            let mut data = Vec::new();
                            let refs: smallvec::SmallVec<[_; 16]> =
                                points.iter().map(Point::as_ref).collect();
                            codec::encode(&refs, &mut data, &mut words)?;
                            push(Column {
                                id,
                                key,
                                kind: Default::default(),
                                order: order(id)?,
                                data,
                            })?;
                        }
                    }
                }
                frames.finish(&mut out)?;
            }
        }
        write_frame(&mut out, &Frame::End)?;
        out.flush()?;
        ensure!(valid(), "expired tenant export");
        Ok(())
    }
}

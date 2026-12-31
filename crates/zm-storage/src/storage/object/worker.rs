//! Packing, provider calls and verification run on bounded blocking workers.
//! Only publication and short manifest commands enter the local writer.
use super::{
    Binding, Header, Intent, Operation, Reference, WindowSource, format,
    publish::{self, Change},
};
use crate::{
    codec::{Id, Orders},
    storage::{Core, Database, now_ms, replica::Replica},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use parking_lot::RwLock;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Weak,
        atomic::Ordering::{Acquire, Relaxed, Release},
    },
    time::Duration,
};

pub trait Publisher: Send + Sync + 'static {
    fn submit(&self, op: Operation) -> Result<bool>;
}
struct Local(Weak<Core>);
impl Publisher for Local {
    fn submit(&self, op: Operation) -> Result<bool> {
        publish::apply(&self.0.upgrade().context("closed archive")?, &op)
    }
}
#[derive(Clone)]
pub struct Handle {
    core: Weak<Core>,
    binding: Arc<Binding>,
    orders: Option<Arc<RwLock<Orders>>>,
}
impl Database {
    pub fn start_archive(&self) {
        let core = &self.inner.core;
        let Some(binding) = core.config.archive.clone() else {
            return;
        };
        let handle = Handle {
            core: Arc::downgrade(core),
            binding,
            orders: None,
        };
        if !handle.binding.enabled.load(Acquire) {
            return;
        }
        tokio::spawn(async move {
            loop {
                if !handle.active() {
                    return;
                }
                handle.schedule(Local(handle.core.clone()));
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
        });
    }
}
impl Replica {
    pub fn archive_handle(&self, orders: Arc<RwLock<Orders>>) -> Option<Handle> {
        Some(Handle {
            core: Arc::downgrade(&self.core),
            binding: self.core.config.archive.clone()?,
            orders: Some(orders),
        })
    }
    pub fn revoke_archive(&self) {
        if let Some(b) = &self.core.config.archive {
            b.stop();
        }
    }
}
struct Running(Arc<Binding>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.working.store(false, Release);
        let mut running = self.0.pool.jobs.lock();
        if let Some(count) = running.get_mut(&self.0.scope.tenant) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                running.remove(&self.0.scope.tenant);
                if running.is_empty() {
                    self.0.pool.jobs_notify.notify_waiters();
                }
            }
        }
    }
}
impl Handle {
    fn active(&self) -> bool {
        self.binding.enabled.load(Acquire)
            && self
                .core
                .upgrade()
                .is_some_and(|c| !c.stopping.load(Relaxed))
    }
    pub fn schedule(&self, publisher: impl Publisher) {
        let b = &self.binding;
        if !self.active()
            || self
                .core
                .upgrade()
                .is_some_and(|c| c.exporting.load(Acquire))
            || !b.flow.delay().is_zero()
            || b.working.swap(true, Acquire)
        {
            return;
        }
        *b.pool.jobs.lock().entry(b.scope.tenant).or_default() += 1;
        let running = Running(b.clone());
        let handle = self.clone();
        tokio::spawn(async move {
            let Ok(tenant_permit) = handle.binding.flow.archive.clone().acquire_owned().await
            else {
                return;
            };
            if !handle.active() || !handle.binding.flow.delay().is_zero() {
                return;
            }
            let Ok(permit) = handle.binding.pool.archive.clone().acquire_owned().await else {
                return;
            };
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = (permit, tenant_permit, running);
                handle.turn(&publisher);
            })
            .await;
        });
    }
    fn turn(&self, publisher: &dyn Publisher) {
        let b = &self.binding;
        for _ in 0..8 {
            if !self.active() || !b.flow.delay().is_zero() {
                break;
            }
            match self.run(publisher) {
                Ok(more) => {
                    *b.stats.last_error.lock() = None;
                    if !more {
                        break;
                    }
                }
                Err(e) => {
                    if !self.active() {
                        break;
                    }
                    b.stats.failures.fetch_add(1, Relaxed);
                    b.stats.probe.lock().ready = false;
                    let reason = if e.is::<super::ColdFailure>() {
                        "quota"
                    } else if e.is::<opendal::Error>() {
                        "provider"
                    } else {
                        "verification or publication"
                    };
                    let mut last = b.stats.last_error.lock();
                    if *last != Some(reason) {
                        tracing::warn!(tenant=%b.scope.tenant,shard=b.scope.shard,reason,"archive task paused");
                    }
                    *last = Some(reason);
                    break;
                }
            }
        }
    }
    fn op(&self, p: &dyn Publisher, kind: Change) -> Result<bool> {
        ensure!(self.active(), "archive task revoked");
        p.submit(Operation {
            tenant: self.binding.scope.tenant,
            auth_epoch: self.binding.record.auth_epoch,
            at: now_ms(),
            kind,
        })
    }
    fn run(&self, p: &dyn Publisher) -> Result<bool> {
        let b = &self.binding;
        let now = now_ms();
        let core = self.core.upgrade().context("closed archive")?;
        let (m, s) = {
            let m = core.manifest.lock();
            (m.clone(), core.snapshot())
        };
        if let Some(i) = &m.book.raw_intent {
            let r = &i.part.object;
            if super::raw::valid(&core, b, &m, i, now)
                && b.wait(b.inspect_raw(r)).is_ok()
                && self.op(p, Change::CommitRaw(r.digest))?
            {
                return Ok(true);
            }
            return self.op(p, Change::AbandonRaw(r.digest));
        }
        if let Some(i) = &m.book.intent {
            let r = &i.object;
            if i.auth_epoch != b.record.auth_epoch
                || i.expected_generation != m.book.generation
                || r.header.policy != b.record.policy_version
                || b.wait(b.inspect(r)).is_err()
            {
                return self.op(p, Change::Abandon(r.digest));
            }
            if self.op(p, Change::Publish(r.digest))? {
                return Ok(true);
            }
            return self.op(p, Change::Abandon(r.digest));
        }
        b.wait(b.probe())?;
        if let Some(result) = self.repair(p, &s, &m, now)? {
            return Ok(result);
        }
        let mut quota_blocked = false;
        let cutoff = s
            .pending_min()
            .min(now.saturating_sub(core.config.backfill_window.as_millis() as i64));
        let target = ((b.pool.limits.archive_target_mib as u64) << 20)
            .min(core.config.quotas.temporary_bytes.unwrap_or(u64::MAX));
        for (name, t) in &m.tiers {
            if !t.policy.storage.remote() {
                continue;
            }
            let step = t.policy.interval.as_millis() as i64;
            let mut selected = Vec::new();
            let mut size = 0u64;
            let mut previous = None;
            for (&end, parts) in t.windows.range(..=cutoff) {
                if t.remote.contains_key(&end) {
                    continue;
                }
                if previous.is_some_and(|v: i64| v.checked_add(step) != Some(end)) {
                    break;
                }
                let bytes = parts.iter().map(|part| part.size).sum::<u64>();
                if !selected.is_empty() && size.saturating_add(bytes) > target {
                    break;
                }
                size = size.saturating_add(bytes);
                selected.push(WindowSource {
                    end,
                    hash: t.sources[&end],
                });
                previous = Some(end);
                if size >= target || selected.len() == 4096 {
                    break;
                }
            }
            if let Some(first) = selected.first()
                && (size >= target
                    || first
                        .end
                        .saturating_add(b.pool.limits.archive_max_wait.as_millis() as i64)
                        <= now)
            {
                let q = &core.config.quotas;
                if q.temporary_bytes.is_some_and(|n| size > n) {
                    quota_blocked = true;
                    continue;
                }
                let header = self.header(name, step, m.book.generation, &selected);
                let (r, data) = self.pack(&s, header, &selected)?;
                if !publish::fits(&m, r.size, None, q.remote_bytes)
                    || q.temporary_bytes.is_some_and(|n| r.size > n)
                {
                    quota_blocked = true;
                    continue;
                }
                return self.write(p, m.book.generation, selected, None, now, r, data.into());
            }
        }
        if let Some((intent, file)) = super::raw::candidate(&core, b, &m, now)? {
            let r = intent.part.object.clone();
            let old = m.book.raw.get(&intent.file).map(|v| &*v.object);
            if !self.op(p, Change::BeginRaw(Box::new(intent)))? {
                return Ok(false);
            }
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("raw_after_intent");
            b.wait(b.upload_raw(&r, file.as_ref(), old))?;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("raw_before_manifest");
            if self.op(p, Change::CommitRaw(r.digest))? {
                return Ok(true);
            }
            return self.op(p, Change::AbandonRaw(r.digest));
        }
        let live = publish::objects(&m);
        if !core.config.retention_hold {
            for r in live.values() {
                if r.header.format == 4 {
                    continue;
                }
                let h = &r.header;
                let t = &m.tiers[&h.tier];
                if m.book.pinned(&r.digest) {
                    continue;
                }
                let covered = t
                    .remote
                    .range(h.first..=h.last)
                    .filter(|(_, o)| o.digest == r.digest)
                    .map(|(&end, _)| WindowSource {
                        end,
                        hash: t.sources[&end],
                    })
                    .collect::<Vec<_>>();
                if h.binding_version != b.record.binding_version
                    || h.binding != b.name()
                    || covered.first().is_some_and(|v| v.end != h.first)
                    || covered.last().is_some_and(|v| v.end != h.last)
                {
                    ensure!(
                        core.config
                            .quotas
                            .temporary_bytes
                            .is_none_or(|n| r.size <= n),
                        super::ColdFailure::Quota
                    );
                    let bytes = self.inspect(r)?;
                    let index = format::verify(r, &bytes)?;
                    let header = self.header(&h.tier, h.step, m.book.generation, &covered);
                    let mut builder =
                        format::Builder::new(header, b.pool.limits.archive_block_kib << 10)?;
                    let ends: BTreeSet<_> = covered.iter().map(|s| s.end).collect();
                    for block in index.blocks.iter().filter(|blk| ends.contains(&blk.end)) {
                        for col in format::decode(
                            block,
                            &bytes[block.offset as usize..(block.offset + block.size) as usize],
                        )? {
                            builder.add(block.end, col)?;
                        }
                    }
                    let (next, data) = builder.finish()?;
                    #[cfg(feature = "fault-injection")]
                    crate::storage::crash_at("archive_before_rewrite");
                    return self.write(
                        p,
                        m.book.generation,
                        covered,
                        Some(r.digest),
                        now,
                        next,
                        data.into(),
                    );
                }
                let evict = now.saturating_sub(t.policy.storage.evict_after.as_millis() as i64);
                if covered
                    .iter()
                    .any(|v| v.end <= evict && !t.windows[&v.end].is_empty())
                {
                    self.inspect(r)?;
                    return self.op(p, Change::Evict(r.digest));
                }
            }
            for retired in m.book.retired.values() {
                let r = &retired.object;
                if m.book.pinned(&r.digest)
                    || b.busy(&r.digest)
                    || retired
                        .retired_at
                        .saturating_add(b.pool.limits.gc_grace.as_millis() as i64)
                        > now
                {
                    continue;
                }
                let Some(t) = retired.tombstone else {
                    return self.op(p, Change::Tombstone(r.digest));
                };
                if core.replicated && t.saturating_add(125_000) > now {
                    continue;
                }
                if self.op(p, Change::Confirm(r.digest))? && self.active() && !b.busy(&r.digest) {
                    #[cfg(feature = "fault-injection")]
                    crate::storage::crash_at("archive_before_delete");
                    b.wait(b.delete(r))?;
                    #[cfg(feature = "fault-injection")]
                    crate::storage::crash_at("archive_after_delete");
                    return self.op(p, Change::Forget(r.digest));
                }
            }
        }
        let last = b.stats.last_scrub.load(Relaxed);
        if now as u64 >= last.saturating_add(3_600_000) {
            for r in live.values() {
                ensure!(self.active(), "archive scrub revoked");
                if r.header.format == 4 {
                    b.wait(b.inspect_raw(r))?;
                } else {
                    self.inspect(r)?;
                }
            }
            b.stats.last_scrub.store(now as u64, Relaxed);
        }
        ensure!(!quota_blocked, super::ColdFailure::Quota);
        Ok(false)
    }
    fn inspect(&self, r: &Reference) -> Result<Bytes> {
        let b = &self.binding;
        b.wait(b.inspect(r)).inspect_err(|_| b.flag(r))
    }
    fn pack(
        &self,
        s: &crate::storage::Snapshot,
        h: Header,
        sources: &[WindowSource],
    ) -> Result<(Reference, Vec<u8>)> {
        let local = sources
            .iter()
            .map(|src| {
                let window = s
                    .state
                    .rollups
                    .get(&h.tier)
                    .and_then(|tier| tier.get(&src.end))
                    .cloned()
                    .context("missing local rollup window")?;
                Ok((src.end, window))
            })
            .collect::<Result<Vec<_>>>()?;
        for ((_, window), src) in local.iter().zip(sources) {
            ensure!(
                super::source_hash(&window.dir, &window.parts)? == src.hash,
                "changed or missing archive source"
            );
        }
        format::pack(
            s,
            h,
            &local,
            self.orders.as_deref(),
            self.binding.pool.limits.archive_block_kib << 10,
        )
    }
    fn repair(
        &self,
        p: &dyn Publisher,
        s: &crate::storage::Snapshot,
        m: &crate::storage::checkpoint::Manifest,
        now: i64,
    ) -> Result<Option<bool>> {
        let b = &self.binding;
        let candidate = {
            let mut suspects = b.stats.suspect.lock();
            if suspects.is_empty() {
                return Ok(None);
            }
            let live = publish::objects(m);
            suspects.retain(|hash, _| live.contains_key(hash));
            suspects
                .iter_mut()
                .find(|(hash, at)| **at <= now && !m.book.pinned(hash))
                .map(|(hash, next)| {
                    *next = now.saturating_add(5000);
                    live[hash]
                })
        };
        let Some(r) = candidate else {
            return Ok(None);
        };
        if r.header.format == 4 {
            if b.wait(b.inspect_raw(r)).is_ok() {
                b.stats.suspect.lock().remove(&r.digest);
            }
            return Ok(None);
        }
        if b.wait(b.inspect(r)).is_ok() {
            b.stats.suspect.lock().remove(&r.digest);
            return Ok(None);
        }
        let h = &r.header;
        let t = &m.tiers[&h.tier];
        let sources = t
            .remote
            .range(h.first..=h.last)
            .filter(|(_, v)| v.digest == r.digest)
            .map(|(&end, _)| WindowSource {
                end,
                hash: t.sources[&end],
            })
            .collect::<Vec<_>>();
        let header = self.header(&h.tier, h.step, m.book.generation, &sources);
        // Never rebuild a partial object from missing or different local parts.
        // Keep the reference and alarm until the operator restores the object.
        let Ok((next, data)) = self.pack(s, header, &sources) else {
            return Ok(None);
        };
        let replaced = self.write(
            p,
            m.book.generation,
            sources,
            Some(r.digest),
            now,
            next,
            data.into(),
        )?;
        if replaced {
            b.stats.suspect.lock().remove(&r.digest);
            b.stats.repairs.fetch_add(1, Relaxed);
        }
        Ok(Some(replaced))
    }
    fn header(&self, name: &str, step: i64, generation: u64, sources: &[WindowSource]) -> Header {
        let b = &self.binding;
        Header {
            format: 3,
            identity: b.scope.clone(),
            tier: name.into(),
            policy: b.record.policy_version,
            binding: b.name().to_owned(),
            binding_version: b.record.binding_version,
            generation: generation + 1,
            upload: Id::new().bytes(),
            step,
            first: sources[0].end,
            last: sources.last().unwrap().end,
            contributions: self.orders.is_some(),
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn write(
        &self,
        p: &dyn Publisher,
        generation: u64,
        sources: Vec<WindowSource>,
        replacing: Option<super::Hash>,
        now: i64,
        object: Reference,
        data: Bytes,
    ) -> Result<bool> {
        let b = &self.binding;
        let core = self.core.upgrade().context("closed archive")?;
        ensure!(
            core.config
                .quotas
                .temporary_bytes
                .is_none_or(|n| n >= object.size),
            super::ColdFailure::Quota
        );
        ensure!(
            publish::fits(
                &core.manifest.lock(),
                object.size,
                replacing,
                core.config.quotas.remote_bytes
            ),
            super::ColdFailure::Quota
        );
        let task = Intent {
            object: object.clone(),
            sources,
            auth_epoch: b.record.auth_epoch,
            expected_generation: generation,
            sealed_at: now,
            replacing,
        };
        if !self.op(p, Change::Begin(Box::new(task)))? {
            return Ok(false);
        }
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("archive_before_upload");
        ensure!(self.active(), "archive canceled");
        b.wait(b.upload(&object, data))?;
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("archive_before_verify");
        b.wait(b.inspect(&object))?;
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("archive_after_verify");
        if self.op(p, Change::Publish(object.digest))? {
            #[cfg(feature = "fault-injection")]
            if replacing.is_some() {
                crate::storage::crash_at("archive_after_rewrite");
            }
            return Ok(true);
        }
        self.op(p, Change::Abandon(object.digest))?;
        Ok(false)
    }
}

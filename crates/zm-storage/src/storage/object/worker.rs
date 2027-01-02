//! Durable manifest publication and bounded background worker for ZMO3/ZMO4 objects.
use super::backend::{RAW_CHUNK, UploadBody, st};
use super::{
    Binding, ColdFailure, Hash, Header, Intent, RawIntent, Reference, WindowSource, crash, format,
    hex, ms, raw,
};
use crate::codec::Orders;
use crate::storage::{
    Core, Database, Snapshot, checkpoint::Manifest, now_ms, replica::Replica, rollup::Window,
    segment::Segment,
};
use crate::tenant::TenantId;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc, Weak,
    atomic::Ordering::{Acquire, Relaxed, Release},
};
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Operation {
    pub tenant: TenantId,
    pub auth_epoch: u64,
    pub at: i64,
    pub kind: Change,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Change {
    BeginRaw(Box<RawIntent>),
    CommitRaw(Hash),
    AbandonRaw(Hash),
    Begin(Box<Intent>),
    Publish(Hash),
    Abandon(Hash),
    Evict(Hash),
    Tombstone(Hash),
    Confirm(Hash),
    Forget(Hash),
    Pin(String),
    Unpin(String),
}
impl Operation {
    pub fn registering(&self) -> Option<&Reference> {
        match &self.kind {
            Change::Begin(i) => Some(&i.object),
            Change::BeginRaw(i) => Some(&i.part.object),
            _ => None,
        }
    }
    pub fn forgetting(&self) -> Option<Hash> {
        match &self.kind {
            Change::Forget(h) => Some(*h),
            _ => None,
        }
    }
}
pub(super) fn objects(m: &Manifest) -> BTreeMap<Hash, &Reference> {
    let raw = m.book.raw.values().map(|v| v.object.as_ref());
    m.tiers
        .values()
        .flat_map(|s| s.remote.values())
        .chain(raw)
        .map(|r| (r.digest, r))
        .collect()
}
pub(super) fn all_refs(m: &Manifest) -> BTreeMap<Hash, Reference> {
    let ret = m.book.retired.values().map(|v| v.object.clone());
    let i1 = m.book.intent.iter().map(|v| v.object.clone());
    let i2 = m.book.raw_intent.iter().map(|v| (*v.part.object).clone());
    objects(m)
        .into_values()
        .cloned()
        .chain(ret)
        .chain(i1)
        .chain(i2)
        .map(|x| (x.digest, x))
        .collect()
}
pub(super) fn remote_bytes(m: &Manifest) -> u64 {
    objects(m).values().map(|r| r.size).sum()
}
fn fits(m: &Manifest, sz: u64, rep: Option<Hash>, limit: Option<u64>) -> bool {
    let Some(lim) = limit else { return true };
    let live = objects(m);
    let old = rep.and_then(|h| live.get(&h)).map_or(0, |v| v.size);
    sz <= old
        || live
            .values()
            .map(|r| r.size)
            .sum::<u64>()
            .saturating_sub(old)
            .saturating_add(sz)
            <= lim
}
fn valid_ref(c: &Core, b: &Binding, m: &Manifest, r: &Reference, fmt: u32, ep: u64) -> bool {
    let h = &r.header;
    let a = h.format == fmt && ep == b.record.auth_epoch && h.policy == c.config.policy_version;
    let g = h.generation == m.book.generation.saturating_add(1) && h.contributions == c.replicated;
    let loc = h.binding == b.name() && h.binding_version == b.record.binding_version;
    a && g && loc && b.check(r).is_ok() && !m.book.retired.contains_key(&hex(&r.digest))
}
fn valid_raw(c: &Core, b: &Binding, m: &Manifest, i: &RawIntent, now: i64) -> bool {
    let (r, st) = (&i.part.object, &c.config.raw_storage);
    let prev = m.book.raw.get(&i.file).map(|v| v.object.digest);
    let age = now.saturating_sub(ms(st.evict_after));
    let has = m.parts.iter().any(|p| {
        let m1 = p.file == i.file && p.count > 0 && p.size == r.size;
        m1 && p.min == r.header.first && p.max == r.header.last && (prev.is_some() || p.max <= age)
    });
    let ok = st.remote() && !c.config.retention_hold && prev == i.replacing && has;
    ok && valid_ref(c, b, m, r, 4, i.epoch) && fits(m, r.size, prev, c.config.quotas.remote_bytes)
}
fn valid(c: &Core, b: &Binding, m: &Manifest, i: &Intent, at: i64) -> bool {
    let h = &i.object.header;
    let Some(t) = m.tiers.get(&h.tier) else {
        return false;
    };
    let bf = ms(c.config.backfill_window);
    let a = valid_ref(c, b, m, &i.object, 3, i.auth_epoch)
        && i.expected_generation == m.book.generation;
    let b1 = t.policy.storage.remote() && h.step == ms(t.policy.interval) && i.sealed_at <= at;
    let b2 = i.replacing.is_some() || h.last <= i.sealed_at.saturating_sub(bf);
    let s1 = i.sources.first().map(|s| s.end) == Some(h.first)
        && i.sources.last().map(|s| s.end) == Some(h.last);
    let s2 = i
        .sources
        .windows(2)
        .all(|p| p[0].end.checked_add(h.step) == Some(p[1].end));
    let s3 = i.sources.iter().all(|s| {
        t.sources.get(&s.end) == Some(&s.hash)
            && t.windows.contains_key(&s.end)
            && t.remote.get(&s.end).map(|r| r.digest) == i.replacing
    });
    let fit = fits(m, i.object.size, i.replacing, c.config.quotas.remote_bytes);
    let ok = a && b1 && b2 && s1 && s2 && s3 && fit;
    if !ok || i.replacing.is_some() {
        return ok;
    }
    let s = c.view.read();
    s.head_min >= h.last && s.frozen.iter().all(|(_, head)| head.read().min >= h.last)
}
fn apply(core: &Arc<Core>, op: &Operation) -> Result<bool> {
    let Some(b) = &core.config.archive else {
        return Ok(false);
    };
    let _order = core.ordered.lock();
    let live =
        b.enabled.load(Acquire) && !core.stopping.load(Relaxed) && !core.exporting.load(Acquire);
    if !live || b.scope.tenant != op.tenant || b.record.auth_epoch != op.auth_epoch {
        return Ok(false);
    }
    let mut old = core.manifest.lock();
    let (mut m, mut ups, mut seg) = (old.clone(), Vec::new(), None);
    match &op.kind {
        Change::BeginRaw(i) => {
            if let Some(p) = &m.book.raw_intent {
                return Ok(p.part.object == i.part.object);
            }
            if m.book.intent.is_some() || !valid_raw(core, b, &m, i, op.at) {
                return Ok(false);
            }
            m.book.record_loc(&i.part.object);
            m.book.raw_intent = Some(*i.clone());
        }
        Change::Begin(i) => {
            if let Some(a) = &m.book.intent {
                return Ok(a == i.as_ref());
            }
            if m.book.raw_intent.is_some() || !valid(core, b, &m, i, op.at) {
                return Ok(false);
            }
            m.book.record_loc(&i.object);
            m.book.intent = Some(*i.clone());
        }
        Change::CommitRaw(h) => {
            if objects(&m).contains_key(h) {
                return Ok(true);
            }
            let Some(i) = m.book.raw_intent.take() else {
                return Ok(false);
            };
            if i.part.object.digest != *h || !valid_raw(core, b, &m, &i, op.at) {
                return Ok(false);
            }
            let p = m.parts.iter().find(|p| p.file == i.file);
            let part = p.context("missing raw part")?.clone();
            let remote = Segment::remote(part, raw::Source::new(&core.config, i.part.clone())?)?;
            if let Some(p) = m.book.raw.insert(i.file.clone(), i.part.clone()) {
                b.track(&p.object);
                m.book.retire((*p.object).clone(), op.at);
            }
            m.book.generation = i.part.object.header.generation;
            seg = Some((i.file, remote));
        }
        Change::Publish(h) => {
            if objects(&m).contains_key(h) {
                return Ok(true);
            }
            let Some(i) = m.book.intent.take() else {
                return Ok(false);
            };
            if *h != i.object.digest || !valid(core, b, &m, &i, op.at) {
                return Ok(false);
            }
            let hd = &i.object.header;
            let t = m.tiers.get_mut(&hd.tier).context("missing tier")?;
            let mut prev = None;
            for src in &i.sources {
                prev = t.remote.insert(src.end, i.object.clone());
                ups.push((hd.tier.clone(), src.end, false));
            }
            if let Some(r) = prev
                && t.remote.values().all(|v| v.digest != r.digest)
            {
                m.book.retire(r, op.at);
            }
            m.book.sealed_before = m.book.sealed_before.max(hd.last);
            m.book.generation = hd.generation;
            crash("archive_before_manifest");
        }
        Change::AbandonRaw(h) | Change::Abandon(h) => {
            let obj = if matches!(op.kind, Change::AbandonRaw(_)) {
                m.book.raw_intent.take().map(|i| (*i.part.object).clone())
            } else {
                m.book.intent.take().map(|i| i.object)
            };
            let Some(r) = obj else { return Ok(true) };
            if r.digest != *h {
                return Ok(false);
            }
            m.book.retire(r, op.at);
            m.book.generation += 1;
        }
        Change::Evict(h) => {
            if core.config.retention_hold || m.book.pinned(h) {
                return Ok(false);
            }
            for (name, t) in &mut m.tiers {
                let cut = op.at.saturating_sub(ms(t.policy.storage.evict_after));
                for (&end, _) in t.remote.range(..=cut).filter(|(_, r)| r.digest == *h) {
                    if let Some(ps) = t.windows.get_mut(&end)
                        && !ps.is_empty()
                    {
                        ps.clear();
                        ups.push((name.clone(), end, true));
                    }
                }
            }
            if ups.is_empty() {
                return Ok(true);
            }
            crash("archive_before_eviction");
        }
        Change::Pin(id) => {
            if m.book.protections.contains_key(id) {
                return Ok(true);
            }
            let live = objects(&m).into_keys().collect();
            m.book.protections.insert(id.clone(), live);
        }
        Change::Unpin(id) => {
            m.book.protections.remove(id);
        }
        Change::Tombstone(h) | Change::Confirm(h) | Change::Forget(h) => {
            let ok =
                !core.config.retention_hold && !m.book.pinned(h) && !objects(&m).contains_key(h);
            let key = hex(h);
            let Some(r) = ok.then(|| m.book.retired.get_mut(&key)).flatten() else {
                return Ok(false);
            };
            if op.at < r.retired_at.saturating_add(ms(b.pool.limits.gc_grace)) {
                return Ok(false);
            }
            let d = if core.replicated { 125_000 } else { 0 };
            match &op.kind {
                Change::Tombstone(_) => {
                    r.tombstone.get_or_insert(op.at);
                }
                _ if r.tombstone.is_none_or(|t| t.saturating_add(d) > op.at) => return Ok(false),
                Change::Confirm(_) => return Ok(true),
                _ => {
                    m.book.retired.remove(&key);
                }
            }
        }
    }
    m.publish(&core.config.data_dir)?;
    if matches!(op.kind, Change::Publish(_)) {
        crash("archive_after_manifest");
    }
    core.sealed_before.store(m.book.sealed_before, Release);
    *old = m;
    if let Some((name, mut remote)) = seg {
        let old_cache_id = {
            let mut view = core.view.write();
            let src = view.segments.iter_mut().find(|s| s.part.file == name);
            let src = src.context("missing raw source")?;
            let old_id = src.cache_id;
            remote.input_id = src.input_id;
            *src = Arc::new(remote);
            old_id
        };
        core.blocks.evict_segment(old_cache_id);
        crash("raw_before_eviction");
        crate::storage::checkpoint::remove(&core.config.data_dir, &name);
    }
    if !ups.is_empty() {
        let mut state = core.view.write();
        let dirs = Arc::make_mut(&mut state.rollups);
        for (tier, end, evict) in ups {
            let win = dirs.get_mut(&tier).and_then(|d| d.get_mut(&end));
            let win = win.context("archive view missing")?;
            let r = old.tiers[&tier].remote[&end].clone();
            if let Some(prev) = &win.remote {
                b.track(prev);
            }
            *win = if evict {
                win.retire();
                Window::new(&core.config, vec![]).with_object(r)
            } else {
                win.with_object(r)
            };
        }
    }
    if matches!(op.kind, Change::Evict(_)) {
        crash("archive_after_eviction");
    }
    Ok(true)
}

pub trait Publisher: Send + Sync + 'static {
    fn submit(&self, op: Operation) -> Result<bool>;
}
struct Local(Weak<Core>);
impl Publisher for Local {
    fn submit(&self, op: Operation) -> Result<bool> {
        apply(&self.0.upgrade().context("closed archive")?, &op)
    }
}
#[derive(Clone)]
pub struct Handle {
    core: Weak<Core>,
    binding: Arc<Binding>,
    orders: Option<Arc<RwLock<Orders>>>,
}
impl Handle {
    fn open(c: &Arc<Core>, orders: Option<Arc<RwLock<Orders>>>) -> Option<Self> {
        Some(Self {
            core: Arc::downgrade(c),
            binding: c.config.archive.clone()?,
            orders,
        })
    }
    fn live(&self) -> Option<Arc<Core>> {
        self.binding
            .enabled
            .load(Acquire)
            .then(|| self.core.upgrade())
            .flatten()
            .filter(|c| !c.stopping.load(Relaxed))
    }
    pub fn schedule(&self, publisher: impl Publisher) {
        let b = &self.binding;
        let Some(c) = self.live() else { return };
        if c.exporting.load(Acquire) || !b.flow.delay().is_zero() || b.working.swap(true, Acquire) {
            return;
        }
        *b.pool.jobs.lock().entry(b.scope.tenant).or_default() += 1;
        let (run, h) = (Running(b.clone()), self.clone());
        tokio::spawn(async move {
            let (fl, pl) = (
                h.binding.flow.archive.clone(),
                h.binding.pool.archive.clone(),
            );
            let Ok(tp) = fl.acquire_owned().await else {
                return;
            };
            if h.live().is_none() || !h.binding.flow.delay().is_zero() {
                return;
            }
            let Ok(p) = pl.acquire_owned().await else {
                return;
            };
            let _ = tokio::task::spawn_blocking(move || {
                let _g = (p, tp, run);
                h.turn(&publisher);
            })
            .await;
        });
    }
    fn turn(&self, p: &dyn Publisher) {
        let b = &self.binding;
        for _ in 0..8 {
            let Some(c) = self.live().filter(|_| b.flow.delay().is_zero()) else {
                break;
            };
            let (m, s) = (c.manifest.lock().clone(), c.snapshot());
            match Turn(self, p, c, m, s, now_ms(), false).run() {
                Ok(more) => {
                    *b.stats.last_error.lock() = None;
                    if !more {
                        break;
                    }
                }
                Err(e) => {
                    if self.live().is_none() {
                        break;
                    }
                    b.stats.inc(st::FAIL, 1);
                    let q = matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota));
                    if !q {
                        b.stats.probe.lock().ready = false;
                    }
                    let reason = if q {
                        "quota"
                    } else if e.is::<opendal::Error>() || e.is::<ColdFailure>() {
                        "provider"
                    } else {
                        "verification or publication"
                    };
                    if b.stats.last_error.lock().replace(reason) != Some(reason) {
                        tracing::warn!(tenant=%b.scope.tenant, shard=b.scope.shard, reason, "archive task paused");
                    }
                    break;
                }
            }
        }
    }
}
impl Database {
    pub fn start_archive(&self) {
        let Some(h) = Handle::open(&self.inner.core, None) else {
            return;
        };
        if h.binding.enabled.load(Acquire) {
            tokio::spawn(async move {
                while h.live().is_some() {
                    h.schedule(Local(h.core.clone()));
                    tokio::time::sleep(Duration::from_millis(350)).await;
                }
            });
        }
    }
}
impl Replica {
    pub fn archive(&self, op: &Operation) -> Result<bool> {
        apply(&self.core, op)
    }
    pub fn archive_handle(&self, o: Arc<RwLock<Orders>>) -> Option<Handle> {
        Handle::open(&self.core, Some(o))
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
        let b = &self.0;
        b.working.store(false, Release);
        let mut jobs = b.pool.jobs.lock();
        if let Some(n) = jobs.get_mut(&b.scope.tenant) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                jobs.remove(&b.scope.tenant);
            }
            if jobs.is_empty() {
                b.pool.jobs_notify.notify_waiters();
            }
        }
    }
}
struct Turn<'a>(
    &'a Handle,
    &'a dyn Publisher,
    Arc<Core>,
    Manifest,
    Snapshot,
    i64,
    bool,
);
impl Turn<'_> {
    fn op(&self, kind: Change) -> Result<bool> {
        ensure!(self.0.live().is_some(), "archive task revoked");
        let b = &self.0.binding;
        let (tenant, auth_epoch, at) = (b.scope.tenant, b.record.auth_epoch, now_ms());
        self.1.submit(Operation {
            tenant,
            auth_epoch,
            at,
            kind,
        })
    }
    fn inspect(&self, r: &Reference) -> Result<Bytes> {
        let b = &self.0.binding;
        b.wait(b.inspect(r)).inspect_err(|_| b.flag(r))
    }
    fn fits_q(&self, m: &Manifest, sz: u64, rep: Option<Hash>) -> bool {
        let q = &self.2.config.quotas;
        q.temporary_bytes.is_none_or(|n| sz <= n) && fits(m, sz, rep, q.remote_bytes)
    }
    fn covered(&self, r: &Reference) -> Vec<WindowSource> {
        let (h, t) = (&r.header, &self.3.tiers[&r.header.tier]);
        t.remote
            .range(h.first..=h.last)
            .filter(|(_, o)| o.digest == r.digest)
            .map(|(&end, _)| WindowSource {
                end,
                hash: t.sources[&end],
            })
            .collect()
    }
    fn header(&self, tier: &str, step: i64, srcs: &[WindowSource]) -> Header {
        let (b, g) = (&self.0.binding, self.3.book.generation + 1);
        let span = (srcs[0].end, srcs.last().unwrap().end);
        Header::for_binding(b, 3, tier, g, step, span, self.0.orders.is_some())
    }
    fn pack(&self, h: Header, srcs: &[WindowSource]) -> Result<(Reference, Vec<u8>)> {
        let tier = self.4.state.rollups.get(&h.tier);
        let tier = tier.context("missing local window")?;
        let mut local = Vec::with_capacity(srcs.len());
        for s in srcs {
            let w = tier.get(&s.end).cloned().context("missing local window")?;
            let ok = super::source_hash(&w.dir, &w.parts)? == s.hash;
            ensure!(ok, "changed archive source");
            local.push((s.end, w));
        }
        let blk = self.0.binding.pool.limits.archive_block_kib << 10;
        format::pack(&self.4, h, &local, self.0.orders.as_deref(), blk)
    }
    fn write(
        &self,
        ss: Vec<WindowSource>,
        rep: Option<Hash>,
        r: Reference,
        d: Bytes,
    ) -> Result<bool> {
        let b = &self.0.binding;
        let ok = self.fits_q(&self.2.manifest.lock(), r.size, rep);
        ensure!(ok, ColdFailure::Quota);
        let task = Intent {
            object: r.clone(),
            sources: ss,
            auth_epoch: b.record.auth_epoch,
            expected_generation: self.3.book.generation,
            sealed_at: self.5,
            replacing: rep,
        };
        if !self.op(Change::Begin(Box::new(task)))? {
            return Ok(false);
        }
        crash("archive_before_upload");
        ensure!(self.0.live().is_some(), "archive canceled");
        b.wait(b.upload_obj(&r, UploadBody::Buf(d)))?;
        crash("archive_before_verify");
        b.wait(b.inspect(&r))?;
        crash("archive_after_verify");
        if self.op(Change::Publish(r.digest))? {
            if rep.is_some() {
                crash("archive_after_rewrite");
            }
            return Ok(true);
        }
        self.op(Change::Abandon(r.digest))?;
        Ok(false)
    }
    fn recover_intent(&self) -> Option<Result<bool>> {
        let (b, m) = (&self.0.binding, &self.3);
        let (r, ok, c, a) = if let Some(i) = &m.book.raw_intent {
            let r = i.part.object.as_ref();
            let v = valid_raw(&self.2, b, m, i, self.5);
            (
                r,
                v,
                Change::CommitRaw(r.digest),
                Change::AbandonRaw(r.digest),
            )
        } else {
            let i = m.book.intent.as_ref()?;
            let r = &i.object;
            let v = i.auth_epoch == b.record.auth_epoch
                && i.expected_generation == m.book.generation
                && r.header.policy == b.record.policy_version;
            (r, v, Change::Publish(r.digest), Change::Abandon(r.digest))
        };
        let done = ok && b.wait(b.verify(r)).is_ok() && self.op(c).unwrap_or(false);
        Some(if done { Ok(true) } else { self.op(a) })
    }
    fn repair(&mut self) -> Result<Option<bool>> {
        let (b, m, now) = (&self.0.binding, &self.3, self.5);
        let cand = {
            let (mut sus, live) = (b.stats.suspect.lock(), objects(m));
            sus.retain(|h, _| live.contains_key(h));
            let next = sus
                .iter_mut()
                .find(|(h, at)| **at <= now && !m.book.pinned(h));
            next.map(|(h, n)| {
                *n = now.saturating_add(5000);
                live[h]
            })
        };
        let Some(r) = cand else { return Ok(None) };
        let ok = b.wait(b.verify(r)).is_ok();
        if ok || r.header.format == 4 {
            if ok {
                b.stats.suspect.lock().remove(&r.digest);
            }
            return Ok(None);
        }
        let srcs = self.covered(r);
        let hdr = self.header(&r.header.tier, r.header.step, &srcs);
        let Ok((next, data)) = self.pack(hdr, &srcs) else {
            return Ok(None);
        };
        if !self.fits_q(m, next.size, Some(r.digest)) {
            self.6 = true;
            return Ok(None);
        }
        let rep = self.write(srcs, Some(r.digest), next, data.into())?;
        if rep {
            b.stats.suspect.lock().remove(&r.digest);
            b.stats.inc(st::REP, 1);
        }
        Ok(Some(rep))
    }
    fn upload_tiers(&mut self) -> Result<Option<bool>> {
        let (b, c, m, now) = (&self.0.binding, &self.2, &self.3, self.5);
        let (q, lim) = (&c.config.quotas, &b.pool.limits);
        let cut = self
            .4
            .pending_min()
            .min(now.saturating_sub(ms(c.config.backfill_window)));
        let tgt =
            ((lim.archive_target_mib as u64) << 20).min(q.temporary_bytes.unwrap_or(u64::MAX));
        let wait = ms(lim.archive_max_wait);
        for (name, t) in m.tiers.iter().filter(|(_, t)| t.policy.storage.remote()) {
            let (step, mut sel, mut sz, mut prev) = (ms(t.policy.interval), Vec::new(), 0u64, None);
            for (&end, parts) in t
                .windows
                .range(..=cut)
                .filter(|(e, _)| !t.remote.contains_key(e))
            {
                let bytes: u64 = parts.iter().map(|p| p.size).sum();
                let split = prev.is_some_and(|v: i64| v.checked_add(step) != Some(end))
                    || (!sel.is_empty() && sz.saturating_add(bytes) > tgt);
                if split {
                    break;
                }
                (sz, prev) = (sz.saturating_add(bytes), Some(end));
                sel.push(WindowSource {
                    end,
                    hash: t.sources[&end],
                });
                if sz >= tgt || sel.len() == 4096 {
                    break;
                }
            }
            let Some(first) = sel.first() else { continue };
            if sz < tgt && first.end.saturating_add(wait) > now {
                continue;
            }
            if q.temporary_bytes.is_some_and(|n| sz > n) {
                self.6 = true;
                continue;
            }
            let (r, data) = self.pack(self.header(name, step, &sel), &sel)?;
            if !self.fits_q(m, r.size, None) {
                self.6 = true;
                continue;
            }
            return Ok(Some(self.write(sel, None, r, data.into())?));
        }
        Ok(None)
    }
    fn upload_raw(&mut self) -> Result<Option<bool>> {
        let (b, c, m, now) = (&self.0.binding, &self.2, &self.3, self.5);
        let pol = &c.config.raw_storage;
        if !pol.remote() || c.config.retention_hold {
            return Ok(None);
        }
        let cut = now.saturating_sub(ms(pol.evict_after));
        let max_ch = RAW_CHUNK.min(c.config.quotas.temporary_bytes.unwrap_or(u64::MAX));
        let min_pt = b.stats.probe.lock().multipart_min.unwrap_or(1) as u64;
        for p in m.parts.iter().filter(|p| p.count > 0) {
            let prior = m.book.raw.get(&p.file);
            let skip = prior.map_or(p.max > cut, |o| {
                let h = &o.object.header;
                (h.binding == b.name() && h.binding_version == b.record.binding_version)
                    || m.book.pinned(&o.object.digest)
            });
            if skip {
                continue;
            }
            let rep = prior.map(|v| v.object.digest);
            if !fits(m, p.size, rep, c.config.quotas.remote_bytes) || max_ch < min_pt.min(p.size) {
                self.6 = true;
                continue;
            }
            let g = m.book.generation + 1;
            let hdr = Header::for_binding(b, 4, "raw", g, 1, (p.min, p.max), c.replicated);
            let (file, part) = if let Some(old) = prior {
                let (mut h, mut r) = (old.as_ref().clone(), (*old.object).clone());
                r.digest = b.wait(b.raw_digest(&r, &hdr))?;
                r.header = hdr;
                h.object = Arc::new(r);
                (None, h)
            } else {
                let seg = c
                    .view
                    .read()
                    .segments
                    .iter()
                    .find(|s| s.part.file == p.file && s.local())
                    .cloned();
                let Some(seg) = seg else { continue };
                let (f, part) = seg.archive_source(hdr)?;
                (Some(f), part)
            };
            let part = Arc::new(part);
            Segment::remote(p.clone(), raw::Source::new(&c.config, part.clone())?)?;
            let (r, old) = (part.object.clone(), prior.map(|v| &*v.object));
            let intent = RawIntent {
                file: p.file.clone(),
                part,
                epoch: b.record.auth_epoch,
                replacing: rep,
            };
            if !self.op(Change::BeginRaw(Box::new(intent)))? {
                return Ok(Some(false));
            }
            crash("raw_after_intent");
            b.wait(b.upload_obj(&r, UploadBody::Raw(file.as_ref(), old)))?;
            crash("raw_before_manifest");
            let ok = self.op(Change::CommitRaw(r.digest))?;
            return Ok(Some(if ok {
                true
            } else {
                self.op(Change::AbandonRaw(r.digest))?
            }));
        }
        Ok(None)
    }
    fn maintain_live(&mut self) -> Result<Option<bool>> {
        let (b, c, m, now) = (&self.0.binding, &self.2, &self.3, self.5);
        if c.config.retention_hold {
            return Ok(None);
        }
        let (q, blk) = (&c.config.quotas, b.pool.limits.archive_block_kib << 10);
        for r in objects(m)
            .into_values()
            .filter(|r| r.header.format != 4 && !m.book.pinned(&r.digest))
        {
            let (h, t, cov) = (&r.header, &m.tiers[&r.header.tier], self.covered(r));
            let rewrite = h.binding_version != b.record.binding_version
                || h.binding != b.name()
                || cov.first().is_some_and(|v| v.end != h.first)
                || cov.last().is_some_and(|v| v.end != h.last);
            if rewrite {
                if q.temporary_bytes.is_some_and(|n| r.size > n) {
                    self.6 = true;
                    continue;
                }
                let bytes = self.inspect(r)?;
                let idx = format::verify(r, &bytes)?;
                let mut bld = format::Builder::new(self.header(&h.tier, h.step, &cov), blk)?;
                let ends: BTreeSet<_> = cov.iter().map(|s| s.end).collect();
                format::scan_cols(
                    &idx,
                    &bytes,
                    |e| ends.contains(&e),
                    |e, col| bld.add(e, col),
                )?;
                let (next, data) = bld.finish()?;
                if !self.fits_q(m, next.size, Some(r.digest)) {
                    self.6 = true;
                    continue;
                }
                crash("archive_before_rewrite");
                return Ok(Some(self.write(cov, Some(r.digest), next, data.into())?));
            }
            let ev = now.saturating_sub(ms(t.policy.storage.evict_after));
            if cov
                .iter()
                .any(|v| v.end <= ev && !t.windows[&v.end].is_empty())
            {
                self.inspect(r)?;
                return Ok(Some(self.op(Change::Evict(r.digest))?));
            }
        }
        let grace = ms(b.pool.limits.gc_grace);
        for ret in m.book.retired.values() {
            let r = &ret.object;
            let skip = m.book.pinned(&r.digest)
                || b.busy(&r.digest)
                || ret.retired_at.saturating_add(grace) > now;
            if skip {
                continue;
            }
            let Some(ts) = ret.tombstone else {
                return Ok(Some(self.op(Change::Tombstone(r.digest))?));
            };
            if c.replicated && ts.saturating_add(125_000) > now {
                continue;
            }
            if self.op(Change::Confirm(r.digest))? && self.0.live().is_some() && !b.busy(&r.digest)
            {
                crash("archive_before_delete");
                b.wait(b.delete(r))?;
                crash("archive_after_delete");
                return Ok(Some(self.op(Change::Forget(r.digest))?));
            }
        }
        Ok(None)
    }
    fn run(&mut self) -> Result<bool> {
        if let Some(res) = self.recover_intent() {
            return res;
        }
        let b = &self.0.binding;
        b.wait(b.probe())?;
        let steps = [
            Self::repair,
            Self::upload_tiers,
            Self::upload_raw,
            Self::maintain_live,
        ];
        for step in steps {
            if let Some(res) = step(self)? {
                return Ok(res);
            }
        }
        let (b, now) = (&self.0.binding, self.5);
        if now as u64 >= b.stats.get(st::SCRUB).saturating_add(3_600_000) {
            for r in objects(&self.3).into_values() {
                ensure!(self.0.live().is_some(), "archive scrub revoked");
                let res = b.wait(b.verify(r));
                if res.is_err() && r.header.format != 4 {
                    b.flag(r);
                }
                res?;
            }
            b.stats.set(st::SCRUB, now as u64);
        }
        ensure!(!self.6, ColdFailure::Quota);
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Tier;
    use crate::model::{Batch, NAME, SampleRef};
    use crate::storage::replica::{NoopWindows, Replica, Shared};
    use crate::tenant::{Location, NodeResources, Policy, Quotas, TierStorage};
    use zm_core::prop;

    #[test]
    fn prop_bug22_raw_quota_allows_gc_and_preserves_probe_ready() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        prop::check(
            "bug22_raw_quota_gc_and_probe_ready",
            12,
            |r| (1 + r.next_usize(2), 2 + r.next_usize(6)),
            |&(n_ret, n_pts)| {
                let mut out = Vec::new();
                if n_ret > 1 {
                    out.push((n_ret - 1, n_pts));
                }
                if n_pts > 2 {
                    out.push((n_ret, n_pts - 1));
                }
                out
            },
            |&(n_ret, n_pts)| {
                let dir = tempfile::tempdir().unwrap();
                let policy = Policy {
                    backfill_window: Duration::from_secs(60),
                    raw_retention: Duration::from_secs(86400),
                    raw_storage: TierStorage {
                        location: Location::Object,
                        evict_after: Duration::from_secs(60),
                    },
                    ..Default::default()
                };
                // Tiny remote_bytes quota (1 byte) so the sealed raw segment ALWAYS exceeds quota.
                let quotas = Quotas {
                    remote_bytes: Some(1),
                    ..Default::default()
                };
                let res = NodeResources {
                    minimum_free_mib: 0,
                    gc_grace: Duration::ZERO,
                    ..Default::default()
                };
                let (pool, _rec, cfg) =
                    super::super::testutil::fs_fixture(dir.path(), "101", policy, quotas, res);
                let shared = Shared::new(1, pool, Arc::new(NoopWindows));
                let mut rep = Replica::open(cfg.clone(), &shared, &cfg.data_dir, true).unwrap();
                let mut batch = Batch::default();
                let k = batch.key(&mut [(NAME, "m"), ("h", "a")]).unwrap();
                for i in 0..n_pts {
                    batch
                        .push(k, SampleRef::float(1_000 + i as i64 * 100, i as f64))
                        .unwrap();
                }
                rep.commit(batch, 10_000).unwrap();
                rep.freeze().seal(0).unwrap();
                let b = rep.core.config.archive.clone().unwrap();
                // Pre-probe so probe.ready == true; BUG-22 used to flip this back to false on Quota!
                b.wait(b.probe()).unwrap();
                assert!(b.stats.probe.lock().ready);
                // Upload `n_ret` real ZMO3 objects and place them in `book.retired` past gc_grace + tombstone delay.
                let mut retired_refs = Vec::new();
                for i in 0..n_ret {
                    let h = Header::for_binding(
                        &b,
                        3,
                        "t1",
                        (i + 1) as u64,
                        60_000,
                        (60_000, 60_000),
                        true,
                    );
                    let (r, bytes) = format::Builder::new(h, 4096).unwrap().finish().unwrap();
                    b.wait(b.upload_obj(&r, UploadBody::Buf(bytes.into())))
                        .unwrap();
                    retired_refs.push(r);
                }
                {
                    let mut m = rep.core.manifest.lock();
                    for (i, r) in retired_refs.iter().enumerate() {
                        m.book.retired.insert(
                            super::super::hex(&r.digest),
                            super::super::Retired {
                                object: r.clone(),
                                retired_at: 0,
                                // First retired object already past tombstone delay so delete+forget runs;
                                // second starts with tombstone=None so tombstone runs.
                                tombstone: if i == 0 { Some(0) } else { None },
                            },
                        );
                    }
                    m.publish(&cfg.data_dir).unwrap();
                }
                let handle = Handle {
                    core: Arc::downgrade(&rep.core),
                    binding: b.clone(),
                    orders: None,
                };
                handle.turn(&Local(Arc::downgrade(&rep.core)));
                // 1) Retired object 0 MUST have been deleted & forgotten despite raw segment exceeding remote_bytes!
                let m = rep.core.manifest.lock();
                let key0 = super::super::hex(&retired_refs[0].digest);
                if m.book.retired.contains_key(&key0) {
                    return Err("BUG-22: raw quota blocked retired object GC".into());
                }
                if n_ret > 1 {
                    let key1 = super::super::hex(&retired_refs[1].digest);
                    if m.book
                        .retired
                        .get(&key1)
                        .and_then(|r| r.tombstone)
                        .is_none()
                    {
                        return Err("BUG-22: raw quota blocked retired object tombstoning".into());
                    }
                }
                drop(m);
                // 2) Probe readiness MUST stay true on Quota, and last_error MUST be Some("quota").
                if !b.stats.probe.lock().ready {
                    return Err("BUG-22: quota error invalidated probe.ready".into());
                }
                if *b.stats.last_error.lock() != Some("quota") {
                    return Err(format!(
                        "expected last_error=Some(\"quota\"), got {:?}",
                        *b.stats.last_error.lock()
                    ));
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_bug23_replacement_intent_valid_despite_backfill_window_increase() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        prop::check(
            "bug23_replacement_intent_after_backfill_increase",
            24,
            |r| {
                let extra_bf_min = 5 + r.range_u64(0, 240);
                let head_lag_ms = 1 + r.range_i64(0, 300_000);
                (extra_bf_min, head_lag_ms)
            },
            |&(extra_bf_min, head_lag_ms)| {
                prop::shrink_u64(extra_bf_min)
                    .into_iter()
                    .filter(|&m| m >= 5)
                    .map(move |m| (m, head_lag_ms))
                    .collect()
            },
            |&(extra_bf_min, head_lag_ms)| -> Result<(), String> {
                let dir = tempfile::tempdir().unwrap();
                let step = 60_000i64;
                let now = 10_000_000i64;
                let win_end = 9_960_000i64; // 40s before `now`, inside increased `backfill_window`
                let fresh_end = 10_020_000i64;
                let policy = Policy {
                    backfill_window: Duration::from_secs(extra_bf_min * 60),
                    tiers: vec![Tier {
                        name: "t1".into(),
                        interval: Duration::from_secs(60),
                        retention: Duration::from_secs(86400),
                        rules: vec![],
                        storage: TierStorage {
                            location: Location::Object,
                            evict_after: Duration::from_secs(extra_bf_min * 60 + 60),
                        },
                    }],
                    ..Default::default()
                };
                let (pool, rec, cfg) = super::super::testutil::fs_fixture(
                    dir.path(),
                    "101",
                    policy,
                    Quotas::default(),
                    NodeResources {
                        minimum_free_mib: 0,
                        ..Default::default()
                    },
                );
                let shared = Shared::new(1, pool, Arc::new(NoopWindows));
                let rep = Replica::open(cfg.clone(), &shared, &cfg.data_dir, true).unwrap();
                let b = rep.core.config.archive.as_ref().unwrap();
                let old_hdr = super::super::Header::for_binding(
                    b,
                    3,
                    "t1",
                    1,
                    step,
                    (win_end, win_end),
                    true,
                );
                let old_obj = Reference {
                    header: old_hdr,
                    digest: [0x11; 32],
                    index: [0x22; 32],
                    offset: 100,
                    size: 200,
                };
                let src_hash = [0x33; 32];
                // Seed committed remote window + an unarchived fresh window, and set head_min < win_end.
                {
                    let mut m = rep.core.manifest.lock();
                    m.book.generation = 1;
                    let t = m.tiers.get_mut("t1").unwrap();
                    t.windows.insert(win_end, vec![]);
                    t.sources.insert(win_end, src_hash);
                    t.remote.insert(win_end, old_obj.clone());
                    t.windows.insert(fresh_end, vec![]);
                    t.sources.insert(fresh_end, [0x44; 32]);
                    let mut v = rep.core.view.write();
                    v.head_min = win_end - head_lag_ms;
                    let dirs = Arc::make_mut(&mut v.rollups);
                    dirs.entry("t1".into()).or_default().insert(
                        win_end,
                        Window::new(&rep.core.config, vec![]).with_object(old_obj.clone()),
                    );
                }
                let new_hdr = super::super::Header::for_binding(
                    b,
                    3,
                    "t1",
                    2,
                    step,
                    (win_end, win_end),
                    true,
                );
                let new_obj = Reference {
                    header: new_hdr,
                    digest: [0x55; 32],
                    index: [0x66; 32],
                    offset: 100,
                    size: 200,
                };
                let rep_intent = Intent {
                    object: new_obj.clone(),
                    sources: vec![super::super::WindowSource {
                        end: win_end,
                        hash: src_hash,
                    }],
                    auth_epoch: rec.auth_epoch,
                    expected_generation: 1,
                    sealed_at: now,
                    replacing: Some(old_obj.digest),
                };
                let fresh_hdr = super::super::Header::for_binding(
                    b,
                    3,
                    "t1",
                    2,
                    step,
                    (fresh_end, fresh_end),
                    true,
                );
                let fresh_intent = Intent {
                    object: Reference {
                        header: fresh_hdr,
                        digest: [0x77; 32],
                        index: [0x88; 32],
                        offset: 100,
                        size: 200,
                    },
                    sources: vec![super::super::WindowSource {
                        end: fresh_end,
                        hash: [0x44; 32],
                    }],
                    auth_epoch: rec.auth_epoch,
                    expected_generation: 1,
                    sealed_at: now,
                    replacing: None,
                };
                {
                    let m = rep.core.manifest.lock();
                    if !valid(&rep.core, b, &m, &rep_intent, now) {
                        return Err(
                            "replacement intent rejected after backfill_window increase".into()
                        );
                    }
                    if valid(&rep.core, b, &m, &fresh_intent, now) {
                        return Err(
                            "non-replacement intent within backfill_window was accepted".into()
                        );
                    }
                }
                // Full Begin + Publish transaction must succeed for replacement intent.
                let op_begin = Operation {
                    tenant: rec.id(),
                    auth_epoch: rec.auth_epoch,
                    at: now,
                    kind: Change::Begin(Box::new(rep_intent)),
                };
                let op_pub = Operation {
                    tenant: rec.id(),
                    auth_epoch: rec.auth_epoch,
                    at: now,
                    kind: Change::Publish(new_obj.digest),
                };
                if !apply(&rep.core, &op_begin).map_err(|e| e.to_string())? {
                    return Err("Begin failed for replacement intent".into());
                }
                if !apply(&rep.core, &op_pub).map_err(|e| e.to_string())? {
                    return Err("Publish failed for replacement intent".into());
                }
                let m = rep.core.manifest.lock();
                if m.tiers["t1"].remote[&win_end].digest != new_obj.digest {
                    return Err("replacement object not published".into());
                }
                Ok(())
            },
        );
    }
}

//! Both standalone and storage-node publication rely only on durable local facts.
use super::{Binding, Book, Hash, Intent, Reference, hex};
use crate::storage::{Core, checkpoint::Manifest, replica::Replica, rollup::Window};
use crate::tenant::TenantId;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Operation {
    pub tenant: TenantId,
    pub auth_epoch: u64,
    pub at: i64,
    pub kind: Change,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Change {
    BeginRaw(Box<super::RawIntent>),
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
pub(super) fn objects(m: &Manifest) -> BTreeMap<Hash, &Reference> {
    m.tiers
        .values()
        .flat_map(|s| s.remote.values())
        .chain(m.book.raw.values().map(|v| v.object.as_ref()))
        .map(|r| (r.digest, r))
        .collect()
}
pub(super) fn remote_bytes(m: &Manifest) -> u64 {
    objects(m).values().map(|r| r.size).sum()
}
pub(super) fn fits(m: &Manifest, size: u64, replacing: Option<Hash>, limit: Option<u64>) -> bool {
    let Some(limit) = limit else {
        return true;
    };
    let active = objects(m);
    let old = replacing.and_then(|h| active.get(&h)).map_or(0, |v| v.size);
    size <= old
        || active
            .values()
            .map(|r| r.size)
            .sum::<u64>()
            .saturating_sub(old)
            .saturating_add(size)
            <= limit
}
impl Book {
    pub(super) fn pinned(&self, digest: &Hash) -> bool {
        self.raw_intent.as_ref().is_some_and(|i| {
            i.replacing.as_ref() == Some(digest) || &i.part.object.digest == digest
        }) || self
            .protections
            .values()
            .any(|items| items.contains(digest))
            || self
                .intent
                .as_ref()
                .is_some_and(|i| i.replacing.as_ref() == Some(digest) || &i.object.digest == digest)
    }
}
fn valid(core: &Core, b: &Binding, m: &Manifest, i: &Intent, at: i64) -> bool {
    let h = &i.object.header;
    let Some(t) = m.tiers.get(&h.tier) else {
        return false;
    };
    if h.identity != b.scope
        || b.check(&i.object).is_err()
        || h.policy != core.config.policy_version
        || h.binding != b.name()
        || h.binding_version != b.record.binding_version
        || h.contributions != core.replicated
        || i.expected_generation != m.book.generation
        || i.auth_epoch != b.record.auth_epoch
        || h.generation != m.book.generation.saturating_add(1)
        || !t.policy.storage.remote()
        || h.step != t.policy.interval.as_millis() as i64
        || i.sealed_at > at
        || h.last
            > i.sealed_at
                .saturating_sub(core.config.backfill_window.as_millis() as i64)
        || i.sources.first().map(|s| s.end) != Some(h.first)
        || i.sources.last().map(|s| s.end) != Some(h.last)
        || !i
            .sources
            .windows(2)
            .all(|p| p[0].end.checked_add(h.step) == Some(p[1].end))
        || !i.sources.iter().all(|s| {
            t.sources.get(&s.end) == Some(&s.hash)
                && t.windows.contains_key(&s.end)
                && t.remote.get(&s.end).map(|r| r.digest) == i.replacing
        })
        || m.book.retired.contains_key(&hex(&i.object.digest))
    {
        return false;
    }
    if !fits(
        m,
        i.object.size,
        i.replacing,
        core.config.quotas.remote_bytes,
    ) {
        return false;
    }
    let s = core.view.read();
    s.head_min >= h.last && s.frozen.iter().all(|(_, head)| head.read().min >= h.last)
}
pub(super) fn apply(core: &Arc<Core>, op: &Operation) -> Result<bool> {
    let Some(b) = &core.config.archive else {
        return Ok(false);
    };
    let _order = core.ordered.lock();
    if !b.enabled.load(Ordering::Acquire)
        || core.stopping.load(Ordering::Relaxed)
        || core.exporting.load(Ordering::Acquire)
        || b.scope.tenant != op.tenant
        || b.record.auth_epoch != op.auth_epoch
    {
        return Ok(false);
    }
    let mut old = core.manifest.lock();
    let mut m = old.clone();
    let mut updates = Vec::new();
    let mut raw = None;
    match &op.kind {
        Change::BeginRaw(i) => {
            if let Some(prior) = &m.book.raw_intent {
                return Ok(prior.part.object == i.part.object);
            }
            if m.book.intent.is_some() || !super::raw::valid(core, b, &m, i, op.at) {
                return Ok(false);
            }
            let h = &i.part.object.header;
            m.book
                .locations
                .insert((h.binding.clone(), h.binding_version));
            m.book.raw_intent = Some(*i.clone());
        }
        Change::CommitRaw(hash) => {
            if objects(&m).contains_key(hash) {
                return Ok(true);
            }
            let Some(intent) = m.book.raw_intent.take() else {
                return Ok(false);
            };
            if intent.part.object.digest != *hash || !super::raw::valid(core, b, &m, &intent, op.at)
            {
                return Ok(false);
            }
            let part = m
                .parts
                .iter()
                .find(|p| p.file == intent.file)
                .context("missing raw part for archive commit")?
                .clone();
            let src = super::raw::Source::new(&core.config, intent.part.clone())?;
            let remote = crate::storage::segment::Segment::remote(part, src)?;
            if let Some(prior) = m.book.raw.insert(intent.file.clone(), intent.part.clone()) {
                b.track(&prior.object);
                m.book.retire((*prior.object).clone(), op.at);
            }
            m.book.generation = intent.part.object.header.generation;
            raw = Some((intent.file, remote));
        }
        Change::AbandonRaw(hash) => {
            let Some(intent) = m.book.raw_intent.take() else {
                return Ok(true);
            };
            if intent.part.object.digest != *hash {
                return Ok(false);
            }
            m.book.retire((*intent.part.object).clone(), op.at);
            m.book.generation += 1;
        }
        Change::Begin(i) => {
            if m.book.raw_intent.is_some() {
                return Ok(false);
            }
            if let Some(active) = &m.book.intent {
                return Ok(active == i.as_ref());
            }
            if !valid(core, b, &m, i, op.at) {
                return Ok(false);
            }
            m.book.locations.insert((
                i.object.header.binding.clone(),
                i.object.header.binding_version,
            ));
            m.book.intent = Some(*i.clone());
        }
        Change::Publish(hash) => {
            if objects(&m).contains_key(hash) {
                return Ok(true);
            }
            let Some(i) = m.book.intent.take() else {
                return Ok(false);
            };
            if *hash != i.object.digest || !valid(core, b, &m, &i, op.at) {
                return Ok(false);
            }
            let h = &i.object.header;
            let t = m
                .tiers
                .get_mut(&h.tier)
                .context("missing tier for archive publish")?;
            let mut previous = None;
            for src in &i.sources {
                previous = t.remote.insert(src.end, i.object.clone());
                updates.push((h.tier.clone(), src.end, false));
            }
            if let Some(r) = previous
                && t.remote.values().all(|v| v.digest != r.digest)
            {
                m.book.retire(r, op.at);
            }
            m.book.sealed_before = m.book.sealed_before.max(h.last);
            m.book.generation = h.generation;
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("archive_before_manifest");
        }
        Change::Abandon(hash) => {
            let Some(i) = m.book.intent.take() else {
                return Ok(true);
            };
            if *hash != i.object.digest {
                return Ok(false);
            }
            m.book.retire(i.object, op.at);
            m.book.generation += 1;
        }
        Change::Evict(hash) => {
            if core.config.retention_hold || m.book.pinned(hash) {
                return Ok(false);
            }
            for (name, t) in &mut m.tiers {
                let cutoff = op
                    .at
                    .saturating_sub(t.policy.storage.evict_after.as_millis() as i64);
                for (&end, r) in t.remote.range(..=cutoff) {
                    if r.digest == *hash
                        && let Some(parts) = t.windows.get_mut(&end)
                        && !parts.is_empty()
                    {
                        parts.clear();
                        updates.push((name.clone(), end, true));
                    }
                }
            }
            if updates.is_empty() {
                return Ok(true);
            }
            #[cfg(feature = "fault-injection")]
            crate::storage::crash_at("archive_before_eviction");
        }
        Change::Pin(id) => {
            if m.book.protections.contains_key(id) {
                return Ok(true);
            }
            let refs = objects(&m).into_keys().collect();
            m.book.protections.insert(id.clone(), refs);
        }
        Change::Unpin(id) => {
            m.book.protections.remove(id);
        }
        Change::Tombstone(hash) | Change::Confirm(hash) | Change::Forget(hash) => {
            if core.config.retention_hold || m.book.pinned(hash) || objects(&m).contains_key(hash) {
                return Ok(false);
            }
            let key = hex(hash);
            let Some(r) = m.book.retired.get_mut(&key) else {
                return Ok(false);
            };
            if op.at
                < r.retired_at
                    .saturating_add(b.pool.limits.gc_grace.as_millis() as i64)
            {
                return Ok(false);
            }
            if matches!(op.kind, Change::Tombstone(_)) {
                r.tombstone.get_or_insert(op.at);
            } else {
                let delay = if core.replicated { 125_000 } else { 0 };
                if r.tombstone.is_none_or(|t| t.saturating_add(delay) > op.at) {
                    return Ok(false);
                }
                if matches!(op.kind, Change::Confirm(_)) {
                    return Ok(true);
                }
                m.book.retired.remove(&key);
            }
        }
    }
    m.publish(&core.config.data_dir)?;
    #[cfg(feature = "fault-injection")]
    if matches!(op.kind, Change::Publish(_)) {
        crate::storage::crash_at("archive_after_manifest");
    }
    core.sealed_before
        .store(m.book.sealed_before, Ordering::Release);
    *old = m;
    if let Some((name, mut remote)) = raw {
        let mut view = core.view.write();
        let source = view
            .segments
            .iter_mut()
            .find(|s| s.part.file == name)
            .ok_or_else(|| anyhow::anyhow!("missing raw source during publication"))?;
        // CommitRaw has validated this exact part and its remote index.
        // A storage move must not invalidate a ready rollup and force the
        // volume owner to download all of its inputs again during apply.
        remote.input_id = source.input_id;
        *source = Arc::new(remote);
        drop(view);
        #[cfg(feature = "fault-injection")]
        crate::storage::crash_at("raw_before_eviction");
        crate::storage::checkpoint::remove(&core.config.data_dir, &name);
    }
    if !updates.is_empty() {
        let mut state = core.view.write();
        let dirs = Arc::make_mut(&mut state.rollups);
        for (tier, end, evict) in updates {
            let window = dirs
                .get_mut(&tier)
                .and_then(|d| d.get_mut(&end))
                .ok_or_else(|| anyhow::anyhow!("archive view missing"))?;
            let r = old.tiers[&tier].remote[&end].clone();
            if let Some(old) = &window.remote {
                b.track(old);
            }
            if evict {
                let next = Window::new(&core.config, vec![]).with_object(r);
                window.retire();
                *window = next;
            } else {
                *window = window.with_object(r);
            }
        }
    }
    #[cfg(feature = "fault-injection")]
    if matches!(op.kind, Change::Evict(_)) {
        crate::storage::crash_at("archive_after_eviction");
    }
    Ok(true)
}
impl Replica {
    pub fn archive(&self, op: &Operation) -> Result<bool> {
        apply(&self.core, op)
    }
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

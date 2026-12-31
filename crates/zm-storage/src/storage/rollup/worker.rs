use super::super::{
    Database,
    segment::{self, Builder},
};
use super::*;
use smallvec::SmallVec;
use std::{
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(super) mod prepare;

#[derive(Serialize)]
pub struct TierStatus {
    pub name: String,
    pub windows: usize,
    pub bytes: u64,
    pub first_end_ms: Option<i64>,
    pub last_end_ms: Option<i64>,
    pub first_pending_end_ms: Option<i64>,
    pub pending_windows: u64,
    pub eligible_windows: u64,
    pub incomplete_before_ms: Option<i64>,
}

// Building an object-tier window while backfills can still invalidate it
// repeatedly stalls the replicated writer. The query path computes these
// windows from its exact raw snapshot until the first sealed publication.
fn through(s: &Snapshot, p: &Policy) -> i64 {
    let at = if s.core.replicated && p.tier.storage.remote() {
        s.now
            .saturating_sub(s.config().backfill_window.as_millis() as i64)
    } else {
        s.now
    };
    p.floor(at)
}

pub(in crate::storage) fn maintenance_due(s: &Snapshot, expiry_limit: i64) -> bool {
    let cfg = s.config();
    raw_expiry_due(s, expiry_limit)
        || s.core.tiers.policies.iter().any(|p| {
            let expired = !cfg.retention_hold
                && s.state.rollups[&p.tier.name]
                    .first_key_value()
                    .is_some_and(|(&end, _)| end < s.now.saturating_sub(p.keep));
            expired || backlog(s, p).0.is_some()
        })
}

pub(in crate::storage) fn raw_expiry_due(s: &Snapshot, expiry_limit: i64) -> bool {
    let cfg = s.config();
    let cutoff = s
        .now
        .saturating_sub(cfg.raw_retention.as_millis() as i64)
        .min(expiry_limit);
    !cfg.retention_hold
        && !cfg.raw_retention.is_zero()
        && (s.pending_min() < cutoff || s.state.segments.iter().any(|seg| seg.part.min < cutoff))
}

pub(in crate::storage) fn needs_seal(s: &Snapshot) -> bool {
    let min = s.pending_min();
    let cfg = s.config();
    (!cfg.retention_hold
        && !cfg.raw_retention.is_zero()
        && min < s.now.saturating_sub(cfg.raw_retention.as_millis() as i64))
        || s.core.tiers.policies.iter().any(|p| min < through(s, p))
}

fn candidates(snapshot: &Snapshot, p: &Policy) -> Vec<(i64, i64)> {
    let minimum = p.ceil(snapshot.now.saturating_sub(p.keep)).max(p.first_end);
    let retained = snapshot.state.retained_from;
    let minimum = if retained == i64::MIN {
        minimum
    } else {
        minimum.max(p.ceil(retained).saturating_add(p.step))
    };
    let last = through(snapshot, p);
    let mut ranges: Vec<_> = snapshot
        .state
        .segments
        .iter()
        .map(|s| (s.part.min, s.part.max))
        .collect();
    for (_, h) in &snapshot.state.frozen {
        let h = h.read();
        ranges.push((h.min, h.max));
    }
    if snapshot.state.limit != 0 {
        ranges.push((snapshot.state.head_min, snapshot.state.head.read().max));
    }
    let mut ranges: Vec<_> = ranges
        .into_iter()
        .filter_map(|(a, b)| {
            let (lo, hi) = (p.next(a).max(minimum), p.next(b).min(last));
            (lo <= hi).then_some((lo, hi))
        })
        .collect();
    ranges.sort_unstable();
    let mut merged: Vec<(i64, i64)> = vec![];
    for (lo, hi) in ranges {
        if let Some(pair) = merged.last_mut()
            && lo <= pair.1.saturating_add(p.step)
        {
            pair.1 = pair.1.max(hi);
        } else {
            merged.push((lo, hi));
        }
    }
    merged
}

fn backlog(s: &Snapshot, p: &Policy) -> (Option<i64>, u64, u64) {
    let windows = &s.state.rollups[&p.tier.name];
    let through = s.pending_min();
    let mut first = None;
    let mut total = 0;
    let mut eligible = 0;
    for (a, b) in candidates(s, p) {
        let mut next = a;
        let mut pending = (b - a) / p.step + 1;
        let mut ready = if a <= through {
            (b.min(through) - a) / p.step + 1
        } else {
            0
        };
        for (&end, _) in windows.range(a..=b).take_while(|(end, _)| **end <= through) {
            pending -= 1;
            ready -= 1;
            if end == next {
                next = next.saturating_add(p.step);
            }
        }
        if pending > 0 {
            first.get_or_insert(next);
            total += pending as u64;
            eligible += ready as u64;
        }
    }
    (first, total, eligible)
}

impl Database {
    pub fn tiers(&self) -> Vec<TierStatus> {
        let s = self.snapshot();
        s.core
            .tiers
            .policies
            .iter()
            .map(|p| {
                let windows = &s.state.rollups[&p.tier.name];
                let (first_pending_end_ms, pending_windows, eligible_windows) = backlog(&s, p);
                TierStatus {
                    name: p.tier.name.clone(),
                    windows: windows.len(),
                    bytes: windows
                        .values()
                        .flat_map(|w| &w.parts)
                        .map(|part| part.size)
                        .sum(),
                    first_end_ms: windows.first_key_value().map(|(&end, _)| end),
                    last_end_ms: windows.last_key_value().map(|(&end, _)| end),
                    first_pending_end_ms,
                    pending_windows,
                    eligible_windows,
                    incomplete_before_ms: (s.state.retained_from != i64::MIN)
                        .then(|| p.ceil(s.state.retained_from)),
                }
            })
            .collect()
    }
    pub fn rollup_stats(&self) -> serde_json::Value {
        let manager = &self.inner.core.tiers;
        let active = manager.active.lock().clone();
        let error = manager.last_error.lock().clone();
        serde_json::json!({"tiers":self.tiers(),"active":active,"lastError":error,
            "materializations":manager.refreshes.load(Relaxed),"superseded":manager.discarded.load(Relaxed),
            "onDemand":manager.on_demand.load(Relaxed),"failures":manager.failures.load(Relaxed)})
    }
}

pub(super) fn nonce() -> u128 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = SEQ.fetch_add(1, Relaxed) as u128;
    (nanos << 32) | (seq & 0xffff_ffff)
}

fn append(
    builder: &mut Builder<'_>,
    id: u32,
    value: &Summary,
    kind: MetricKind,
    rule: Option<&Rule>,
) -> Result<()> {
    let stats = stats_for(rule, kind);
    let mut points = SmallVec::<[Point; 11]>::new();
    // A column in a window file uses statistic ordinals for its index.
    // The sample's actual time is always the exclusive end of the window.
    for stat in Statistic::ALL {
        if stats.contains(&stat) {
            ensure!(
                stat.compatible(kind),
                "{} incompatible with {:?}",
                stat.name(),
                kind
            );
            points.push(value.point(stat, stat as u8 as i64)?);
        }
    }
    let refs: SmallVec<[_; 11]> = points.iter().map(Point::as_ref).collect();
    builder.add(id, &refs)
}

#[derive(Debug, thiserror::Error)]
#[error("group count exceeds configured series budget")]
struct GroupCapacity;

fn materialize(
    s: &Snapshot,
    p: &Policy,
    first: i64,
    n: usize,
    preview_rate: Option<usize>,
) -> Result<Vec<Vec<Part>>> {
    let mut groups: Vec<_> = (0..n).map(|_| Groups::new()).collect();
    let key = nonce();
    let dir = &s.config().data_dir;
    let mut ids = Vec::with_capacity(1024);
    let names: Vec<_> = (0..n * 2)
        .map(|j| format!("tier-{key:x}-{j:x}.zms"))
        .collect();
    let lo = first.saturating_sub(p.step);
    let hi = first
        .saturating_add((n as i64 - 1).saturating_mul(p.step))
        .saturating_sub(1);
    // Pace speculative files like checkpoints. A synchronous fallback
    // already owns the apply thread, so never add a pacing delay there.
    let parts = segment::generate_windows(dir, &names, preview_rate.unwrap_or(0), |builders| {
        let collectors = super::collectors::batches(s, 0..s.state.series as u32);
        for begin in (0..s.state.series as u32).step_by(1024) {
            ensure!(!s.core.stopping.load(Relaxed), "shutting down");
            ensure!(
                preview_rate.is_some() || s.core.tiers.fence.load(Relaxed) >= first,
                "source checkpoint advanced"
            );
            let block = begin..begin.saturating_add(1024).min(s.state.series as u32);
            // A predecessor alone cannot create a contribution. Only the
            // sealed pages can contain points in a materialized window.
            ids.clear();
            if let Some(batches) = &collectors {
                ids.extend_from_slice(&batches[begin as usize / 1024]);
                if ids.is_empty() {
                    continue;
                }
            } else {
                if !s
                    .state
                    .segments
                    .iter()
                    .any(|seg| seg.intersects(block.clone(), lo, hi))
                {
                    continue;
                }
                ids.extend(block);
            }
            scan(s, p, &ids, first, &mut groups, |j, id, _, v, kind, rule| {
                if s.core.replicated && rule.is_some_and(|r| r.group_by.is_some()) {
                    let columns = v.columns(kind)?;
                    let refs: SmallVec<[_; 12]> = columns.iter().map(Point::as_ref).collect();
                    builders[j * 2].add(id, &refs)
                } else {
                    append(&mut builders[j * 2], id, &v, kind, rule)
                }
            })?;
            if groups.iter().map(Groups::len).sum::<usize>() > s.config().query_max_series {
                return Err(GroupCapacity.into());
            }
        }
        for (j, values) in groups.into_iter().enumerate() {
            let mut entries = values.into_iter().collect::<Vec<_>>();
            entries.sort_unstable_by_key(|(_, v)| v.id);
            for (key, v) in entries {
                let rule = p.rule(model::label(&key, NAME));
                append(&mut builders[j * 2 + 1], v.id, &v.summary, v.kind, rule)?;
            }
        }
        Ok(())
    })?;
    let mut batch = vec![Vec::new(); n];
    for (i, part) in parts.into_iter().enumerate() {
        if part.count > 0 {
            batch[i / 2].push(part)
        } else {
            checkpoint::remove(dir, &part.file);
        }
    }
    Ok(batch)
}

fn refresh(core: &Arc<Core>, s: &Snapshot, p: &Policy, first: i64, mut n: usize) -> Result<()> {
    let m = &core.tiers;
    let name = &p.tier.name;
    let start = Instant::now();
    *m.active.lock() = Some((name.clone(), first));
    let staged = (n == 1 && p.tier.storage.remote())
        .then(|| prepare::take(s, name, first))
        .flatten();
    let mut prepared_hash = None;
    let result = loop {
        if let Some((parts, hash)) = staged {
            tracing::debug!(tier = name, first, "using prepared rollup");
            prepared_hash = Some(hash);
            break Ok(vec![parts]);
        }
        match materialize(s, p, first, n, None) {
            Err(e) if n > 1 && e.is::<GroupCapacity>() => n /= 2,
            other => break other,
        }
    };
    *m.active.lock() = None;
    let sources = if let Some(hash) = prepared_hash {
        Some(vec![hash])
    } else if p.tier.storage.remote() {
        result
            .as_ref()
            .ok()
            .map(|batch| {
                batch
                    .iter()
                    .map(|parts| super::super::object::source_hash(&core.config.data_dir, parts))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
    } else {
        None
    };
    #[cfg(feature = "fault-injection")]
    super::super::crash_at("rollup_before_manifest");
    let mut manifest = core.manifest.lock();
    let fence = m.fence.load(Relaxed);
    if fence < first {
        if let Ok(batch) = result {
            for part in batch.into_iter().flatten() {
                checkpoint::remove(&core.config.data_dir, &part.file);
            }
        }
        m.discarded.fetch_add(n as u64, Relaxed);
        return Ok(());
    }
    // Checkpoints that raced with this scan can invalidate a suffix of
    // the batch. A later job recomputes only that suffix from a fresh snapshot.
    let mut batch = result?;
    let valid = (((fence as i128 - first as i128) / (p.step as i128) + 1).min(batch.len() as i128))
        as usize;
    for part in batch.drain(valid..).flatten() {
        checkpoint::remove(&core.config.data_dir, &part.file);
    }
    m.discarded.fetch_add((n - valid) as u64, Relaxed);
    let mut next = manifest.clone();
    let stored = next.tiers.get_mut(name).context("missing rollup tier")?;
    for (j, parts) in batch.iter().enumerate() {
        let end = first
            .checked_add((j as i64).saturating_mul(p.step))
            .context("rollup window end overflow")?;
        ensure!(
            !stored.remote.contains_key(&end),
            "cannot replace sealed remote window"
        );
        stored.windows.insert(end, parts.clone());
        if let Some(hashes) = &sources {
            stored.sources.insert(end, hashes[j]);
        }
    }
    next.publish(&core.config.data_dir)?;
    #[cfg(feature = "fault-injection")]
    super::super::crash_at("rollup_after_manifest");
    *manifest = next;
    let mut state = core.view.write();
    let windows = Arc::make_mut(&mut state.rollups)
        .get_mut(name)
        .context("missing rollup tier view")?;
    for (j, parts) in batch.into_iter().enumerate() {
        let end = first
            .checked_add((j as i64).saturating_mul(p.step))
            .context("rollup window end overflow")?;
        if let Some(old) = windows.insert(end, Window::new(&core.config, parts)) {
            old.retire();
        }
    }
    m.refreshes.fetch_add(valid as u64, Relaxed);
    tracing::info!(
        tier = name,
        first,
        windows = valid,
        elapsed_ms = start.elapsed().as_millis(),
        "published rollup windows"
    );
    Ok(())
}

fn batch_len(s: &Snapshot, p: &Policy, first: i64, safe: i64) -> usize {
    let windows = &s.state.rollups[&p.tier.name];
    let mut count = 1;
    let Some((_, last)) = candidates(s, p)
        .into_iter()
        .find(|&(a, b)| a <= first && first <= b)
    else {
        return count;
    };
    let limit = last.min(safe);
    // Bound both open output files and the extra source history in memory.
    let max = (3_600_000 / p.step).clamp(1, 6) as usize;
    let mut end = first;
    while count < max {
        let Some(next) = end.checked_add(p.step) else {
            break;
        };
        if next > limit || windows.contains_key(&next) {
            break;
        }
        count += 1;
        end = next;
    }
    count
}

fn expire_windows(core: &Core, s: &Snapshot) -> Result<()> {
    for p in &core.tiers.policies {
        let name = &p.tier.name;
        let cutoff = s.now.saturating_sub(p.keep);
        if !s.state.rollups[name]
            .first_key_value()
            .is_some_and(|(end, _)| *end < cutoff)
        {
            continue;
        }
        let mut manifest = core.manifest.lock();
        let mut next = manifest.clone();
        let stored = next.tiers.get_mut(name).context("missing rollup tier")?;
        // An outage may last longer than the configured retention. Keep the
        // only durable copy until the required archive has been published.
        let cutoff = if p.tier.storage.remote() {
            stored
                .windows
                .range(..cutoff)
                .find(|(end, _)| !stored.remote.contains_key(end))
                .map_or(cutoff, |(&end, _)| end)
        } else {
            cutoff
        };
        if !stored
            .windows
            .first_key_value()
            .is_some_and(|(&end, _)| end < cutoff)
        {
            continue;
        }
        stored.windows = stored.windows.split_off(&cutoff);
        stored.sources = stored.sources.split_off(&cutoff);
        let keep = stored.remote.split_off(&cutoff);
        let obsolete = std::mem::replace(&mut stored.remote, keep);
        let live: std::collections::BTreeSet<_> =
            stored.remote.values().map(|r| r.digest).collect();
        for r in obsolete.into_values() {
            if !live.contains(&r.digest) {
                next.book.retire(r, s.now);
            }
        }
        if p.tier.storage.remote() {
            next.book.generation += 1;
        }
        next.publish(&core.config.data_dir)?;
        *manifest = next;
        let mut state = core.view.write();
        let windows = Arc::make_mut(&mut state.rollups)
            .get_mut(name)
            .context("missing rollup tier view")?;
        let kept = windows.split_off(&cutoff);
        for w in windows.values() {
            if let Some(b) = &core.config.archive
                && let Some(r) = &w.remote
            {
                b.track(r);
            }
            w.retire();
        }
        *windows = kept;
    }
    Ok(())
}

pub(in crate::storage) fn tick(
    core: &Arc<Core>,
    clock: Option<i64>,
    expiry_limit: i64,
) -> Result<bool> {
    maintain(core, clock, !core.config.retention_hold, expiry_limit)
}
pub(in crate::storage) fn prepare_backup(core: &Arc<Core>, at: i64) -> Result<bool> {
    for _ in 0..8 {
        if !maintain(core, Some(at), false, i64::MIN)? {
            return Ok(true);
        }
    }
    Ok(false)
}
fn sealed_only(s: &mut Snapshot) {
    // Background materialization has no user read ticket. Its sequential
    // probes must use maintenance limits and counters, never user credits.
    {
        s.cold = Arc::new(crate::storage::object::Budget::maintenance());
    }
    s.state.head = Arc::new(RwLock::new(Head::new()));
    s.state.limit = 0;
    s.state.head_min = i64::MAX;
    s.state.frozen.clear();
}

fn maintain(core: &Arc<Core>, clock: Option<i64>, expire: bool, expiry_limit: i64) -> Result<bool> {
    let mut s = {
        let _guard = core.manifest.lock();
        core.tiers.fence.store(i64::MAX, Relaxed);
        core.snapshot()
    };
    if let Some(at) = clock {
        s.now = at;
    }
    if expire {
        expire_windows(core, &s)?;
    }
    let safe = s.pending_min();
    let mut job = None;
    let mut retention_limit = safe.min(expiry_limit);
    for policy in &core.tiers.policies {
        if policy.tier.storage.remote()
            && let Some((&end, _)) = s.state.rollups[&policy.tier.name]
                .iter()
                .find(|(_, w)| w.remote.is_none())
        {
            retention_limit = retention_limit.min(end.saturating_sub(policy.step));
        }
        if let (Some(end), _, _) = backlog(&s, policy) {
            retention_limit = retention_limit.min(end.saturating_sub(policy.step));
            if end <= safe && job.is_none_or(|(_, old)| end < old) {
                job = Some((policy, end));
            }
        }
    }
    if expire && retention::due(core, &s, retention_limit)? {
        return Ok(true);
    }
    if let Some((policy, end)) = job {
        // Persist only a sealed prefix. Unsealed inserts are read from the
        // captured WAL/head or the frozen head by on-demand queries.
        sealed_only(&mut s);
        let count = batch_len(&s, policy, end, safe);
        refresh(core, &s, policy, end, count)?;
        return Ok(true);
    }
    Ok(false)
}

pub(in crate::storage) fn advance(core: &Arc<Core>) -> bool {
    match tick(core, None, i64::MAX) {
        Ok(progress) => {
            *core.tiers.last_error.lock() = None;
            progress
        }
        Err(e) => {
            if core.stopping.load(Relaxed) {
                return false;
            }
            let message = format!("{e:#}");
            let mut last = core.tiers.last_error.lock();
            if last.as_ref() != Some(&message) {
                tracing::error!(%message,"window maintenance stopped until next retry");
            }
            *last = Some(message);
            core.tiers.failures.fetch_add(1, Relaxed);
            false
        }
    }
}
pub(in crate::storage) fn run(core: Arc<Core>) {
    while !core.stopping.load(Relaxed) {
        if advance(&core) {
            continue;
        }
        thread::park_timeout(Duration::from_millis(500));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn nonce_is_strictly_unique_across_concurrent_threads() {
        let handles: Vec<_> = (0..4)
            .map(|_| std::thread::spawn(|| (0..256).map(|_| nonce()).collect::<Vec<_>>()))
            .collect();
        let mut all = HashSet::new();
        for h in handles {
            for value in h.join().unwrap() {
                assert!(all.insert(value), "duplicate nonce {value:x}");
            }
        }
        assert_eq!(all.len(), 1024);
    }

    #[test]
    fn negative_timestamp_rollup_with_max_fence_publishes_all_windows() -> Result<()> {
        use crate::model::{Batch, SampleRef};
        use crate::storage::replica::{NoopWindows, Replica, Shared};

        let dir = tempfile::tempdir()?;
        let mut cfg = Config {
            data_dir: dir.path().into(),
            expected_series: 16,
            ..Default::default()
        };
        cfg.tiers.push(Tier {
            name: "fast".into(),
            interval: Duration::from_millis(1),
            retention: Duration::from_secs(3600),
            rules: vec![],
            storage: Default::default(),
        });
        let shared = Shared::new(
            1,
            crate::storage::object::Pool::new(&cfg.platform, "test", dir.path()),
            Arc::new(NoopWindows),
        );
        let mut db = Replica::open(cfg, &shared, dir.path(), true)?;
        let mut b = Batch::default();
        let k = b.key(&mut [(NAME, "neg_metric")])?;
        // Negative timestamps with step=1ms used to overflow `((i64::MAX as i128 - first) + 1) as usize`.
        b.push(k, SampleRef::float(-10, 1.0))?;
        b.push(k, SampleRef::float(-9, 2.0))?;
        db.commit(b, 0)?;
        db.maintenance(0, i64::MAX)?;
        let snap = db.snapshot(0);
        assert!(
            snap.rollup_window_count("fast") >= 2,
            "expected materialized negative-timestamp windows, got {}",
            snap.rollup_window_count("fast")
        );
        Ok(())
    }
}

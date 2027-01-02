use super::super::segment::{self, Buffers, Builder};
use super::super::{Database, object};
use super::*;
use crate::model::SampleRef;
use smallvec::SmallVec;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{sync::Weak, thread};
use tokio::sync::Semaphore;

const PREVIEW_MS: i64 = 30_000;

def_structs! {
    #[derive(Serialize)]
    pub struct TierStatus {
        pub name: String, pub windows: usize, pub bytes: u64, pub first_end_ms: Option<i64>,
        pub last_end_ms: Option<i64>, pub first_pending_end_ms: Option<i64>, pub pending_windows: u64,
        pub eligible_windows: u64, pub incomplete_before_ms: Option<i64>,
    }
    pub(in crate::storage::rollup) struct Task {
        policy: String, end: i64, expires_at: i64, retained_from: i64,
        metadata: Weak<BTreeMap<String, model::Metadata>>, inputs: Vec<u64>,
        worker: thread::JoinHandle<Result<Draft>>,
    }
    struct Draft { dir: PathBuf, parts: Vec<Part>, hash: [u8; 32] }
}

fn raw_cutoff(s: &Snapshot, limit: i64) -> Option<i64> {
    let (c, keep) = (s.config(), s.config().raw_retention.as_millis() as i64);
    (!c.retention_hold && keep > 0).then(|| s.now.saturating_sub(keep).min(limit))
}
pub(in crate::storage) fn raw_expiry_due(s: &Snapshot, limit: i64) -> bool {
    let due = |c| s.pending_min() < c || s.state.segments.iter().any(|x| x.part.min < c);
    raw_cutoff(s, limit).is_some_and(due)
}
fn tier_expired(s: &Snapshot, p: &Policy) -> bool {
    let w = &s.state.rollups[&p.tier.name];
    w.first_key_value().is_some_and(|(&e, _)| e < p.cut(s.now))
}
pub(in crate::storage) fn maintenance_due(s: &Snapshot, limit: i64) -> bool {
    let hold = s.config().retention_hold;
    let due = |p: &Policy| (!hold && tier_expired(s, p)) || p.backlog(s).0.is_some();
    raw_expiry_due(s, limit) || s.core.tiers.policies.iter().any(due)
}
pub(in crate::storage) fn needs_seal(s: &Snapshot) -> bool {
    let min = s.pending_min();
    let raw = raw_cutoff(s, i64::MAX).is_some_and(|c| min < c);
    raw || s.core.tiers.policies.iter().any(|p| min < p.through(s))
}

impl Database {
    pub fn tiers(&self) -> Vec<TierStatus> {
        let s = self.snapshot();
        s.core
            .tiers
            .policies
            .iter()
            .map(|p| {
                let w = &s.state.rollups[&p.tier.name];
                let (first, pending_windows, eligible_windows) = p.backlog(&s);
                TierStatus {
                    name: p.tier.name.clone(),
                    windows: w.len(),
                    bytes: w.values().flat_map(|v| &v.parts).map(|pt| pt.size).sum(),
                    first_end_ms: w.first_key_value().map(|(&e, _)| e),
                    last_end_ms: w.last_key_value().map(|(&e, _)| e),
                    first_pending_end_ms: first.map(|(e, _)| e),
                    pending_windows,
                    eligible_windows,
                    incomplete_before_ms: (s.state.retained_from != i64::MIN)
                        .then(|| p.ceil(s.state.retained_from)),
                }
            })
            .collect()
    }
    pub fn rollup_stats(&self) -> serde_json::Value {
        let m = &self.inner.core.tiers;
        serde_json::json!({
            "tiers": self.tiers(), "active": m.active.lock().clone(), "lastError": m.last_error.lock().clone(),
            "materializations": m.refreshes.load(Relaxed), "superseded": m.discarded.load(Relaxed),
            "onDemand": m.on_demand.load(Relaxed), "failures": m.failures.load(Relaxed),
        })
    }
}

fn nonce() -> u128 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    (ns << 32) | ((SEQ.fetch_add(1, Relaxed) as u128) & 0xffff_ffff)
}
fn encode_summary(
    v: &Summary,
    k: MetricKind,
    rule: Option<&Rule>,
    rep: bool,
) -> Result<SmallVec<[Point; 12]>> {
    if rep && rule.is_some_and(|r| r.group_by.is_some()) {
        return v.columns(k);
    }
    let (stats, mut pts) = (stats_for(rule, k), SmallVec::new());
    for s in Statistic::ALL.into_iter().filter(|s| stats.contains(s)) {
        ensure!(s.compatible(k), "{} incompatible with {:?}", s.name(), k);
        pts.push(v.point(s, s as u8 as i64)?);
    }
    Ok(pts)
}
fn write_row(b: &mut Builder<'_>, id: u32, pts: &[Point]) -> Result<()> {
    let refs: SmallVec<[SampleRef<'_>; 64]> = pts.iter().map(Point::as_ref).collect();
    b.add(id, &refs)
}
fn drop_parts(dir: &std::path::Path, parts: impl IntoIterator<Item = Part>) {
    for pt in parts {
        checkpoint::remove(dir, &pt.file);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("group count exceeds configured series budget")]
struct GroupCapacity;

fn active_chunks(s: &Snapshot, lo: i64, hi: i64) -> Result<Vec<Vec<u32>>> {
    let mut active = RoaringBitmap::new();
    for seg in &s.state.segments {
        if seg.intersects(0..s.state.series as u32, lo, hi) {
            active |= seg.overlapping_present_ids(lo, hi)?;
        }
    }
    if active.is_empty() {
        return Ok(vec![]);
    }
    if s.config().cluster_ha.is_some() {
        let mut older = RoaringBitmap::new();
        for seg in s.state.segments.iter().chain(&s.state.boundary) {
            if seg.part.min <= hi {
                older |= seg.present_ids()?;
            }
        }
        older -= &active;
        return Ok(ha_chunks(s, active.iter(), (!older.is_empty()).then_some(&older)).unwrap());
    }
    let ids: Vec<_> = active.iter().collect();
    Ok(ids.chunks(1024).map(<[u32]>::to_vec).collect())
}

fn materialize(
    s: &Snapshot,
    p: &Policy,
    first: i64,
    n: usize,
    rate: Option<usize>,
) -> Result<Vec<Vec<Part>>> {
    let (mut groups, key, dir) = (vec![Groups::new(); n], nonce(), &s.config().data_dir);
    let names: Vec<_> = (0..n * 2)
        .map(|j| format!("tier-{key:x}-{j:x}.zms"))
        .collect();
    let (lo, hi) = p.span(first, n);
    let chunks = active_chunks(s, lo, hi)?;
    let parts = segment::generate_windows(dir, &names, rate.unwrap_or(0), |builders| {
        for wave in chunks.chunks(8) {
            let res = map_par(wave, |ids| {
                ensure!(!s.core.stopping.load(Relaxed), "shutting down");
                let ok = rate.is_some() || s.core.tiers.fence.load(Relaxed) >= first;
                ensure!(ok, "checkpoint advanced");
                let (mut lg, mut rows) = (vec![Groups::new(); n], vec![Vec::new(); n]);
                p.scan(s, ids, first, &mut lg, |j, id, _, v, kind, rule| {
                    rows[j].push((id, encode_summary(&v, kind, rule, s.core.replicated)?));
                    Ok(())
                })?;
                Ok((rows, lg))
            })?;
            for (rows, lgs) in res {
                for (j, wr) in rows.into_iter().enumerate() {
                    for (id, pts) in wr {
                        write_row(&mut builders[j * 2], id, &pts)?;
                    }
                }
                for (j, lg) in lgs.into_iter().enumerate() {
                    for (k, g) in lg {
                        merge_group(&mut groups[j], k, g)?;
                    }
                }
            }
            let total: usize = groups.iter().map(Groups::len).sum();
            ensure!(total <= s.config().query_max_series, GroupCapacity);
        }
        for (j, values) in groups.into_iter().enumerate() {
            let mut entries: Vec<_> = values.into_iter().collect();
            entries.sort_unstable_by_key(|(_, v)| v.id);
            for (key, v) in entries {
                let r = p.rule(model::label(&key, NAME));
                let pts = encode_summary(&v.summary, v.kind, r, false)?;
                write_row(&mut builders[j * 2 + 1], v.id, &pts)?;
            }
        }
        Ok(())
    })?;
    let mut batch = vec![Vec::new(); n];
    for (i, part) in parts.into_iter().enumerate() {
        if part.count > 0 {
            batch[i / 2].push(part);
        } else {
            checkpoint::remove(dir, &part.file);
        }
    }
    Ok(batch)
}

fn commit_manifest(
    core: &Core,
    m: &mut Manifest,
    next: Manifest,
    after_pub: bool,
    edit: impl FnOnce(&mut super::super::view::Published),
) -> Result<()> {
    next.publish(&core.config.data_dir)?;
    #[cfg(feature = "fault-injection")]
    if after_pub {
        super::super::crash_at("rollup_after_manifest");
    }
    let _ = after_pub;
    *m = next;
    edit(&mut core.view.write());
    Ok(())
}

fn refresh(core: &Arc<Core>, s: &Snapshot, p: &Policy, first: i64, mut n: usize) -> Result<()> {
    let (m, name, start) = (&core.tiers, &p.tier.name, Instant::now());
    let dir = &core.config.data_dir;
    *m.active.lock() = Some((name.clone(), first));
    let staged = (n == 1 && p.tier.storage.remote())
        .then(|| take_prepared(s, name, first))
        .flatten();
    let (res, prep_hash) = if let Some((parts, hash)) = staged {
        tracing::debug!(tier = name, first, "using prepared rollup");
        (Ok(vec![parts]), Some(hash))
    } else {
        let r = loop {
            match materialize(s, p, first, n, None) {
                Err(e) if n > 1 && e.is::<GroupCapacity>() => n /= 2,
                other => break other,
            }
        };
        (r, None)
    };
    *m.active.lock() = None;
    let sources = match (prep_hash, p.tier.storage.remote(), res.as_ref()) {
        (Some(h), _, _) => Some(vec![h]),
        (None, true, Ok(b)) => Some(
            b.iter()
                .map(|ps| object::source_hash(dir, ps))
                .collect::<Result<_>>()?,
        ),
        _ => None,
    };
    #[cfg(feature = "fault-injection")]
    super::super::crash_at("rollup_before_manifest");
    let mut mf = core.manifest.lock();
    let fence = m.fence.load(Relaxed);
    if fence < first {
        if let Ok(b) = res {
            drop_parts(dir, b.into_iter().flatten());
        }
        m.discarded.fetch_add(n as u64, Relaxed);
        return Ok(());
    }
    let mut batch = res?;
    let span = (fence as i128 - first as i128) / p.step as i128 + 1;
    let valid = span.min(batch.len() as i128) as usize;
    drop_parts(dir, batch.drain(valid..).flatten());
    m.discarded.fetch_add((n - valid) as u64, Relaxed);
    let mut next = mf.clone();
    let st = next.tiers.get_mut(name).context("missing rollup tier")?;
    let mut ends = Vec::with_capacity(batch.len());
    for (j, parts) in batch.iter().enumerate() {
        let end = first
            .checked_add((j as i64).saturating_mul(p.step))
            .context("window end overflow")?;
        ensure!(
            !st.remote.contains_key(&end),
            "cannot replace sealed remote window"
        );
        st.windows.insert(end, parts.clone());
        if let Some(hs) = &sources {
            st.sources.insert(end, hs[j]);
        }
        ends.push(end);
    }
    commit_manifest(core, &mut mf, next, true, |st| {
        if let Some(wins) = Arc::make_mut(&mut st.rollups).get_mut(name) {
            for (end, parts) in ends.into_iter().zip(batch) {
                if let Some(old) = wins.insert(end, Window::new(&core.config, parts)) {
                    old.retire();
                }
            }
        }
    })?;
    m.refreshes.fetch_add(valid as u64, Relaxed);
    let ms = start.elapsed().as_millis();
    tracing::info!(
        tier = name,
        first,
        windows = valid,
        elapsed_ms = ms,
        "published rollup windows"
    );
    Ok(())
}

fn expire_windows(core: &Core, s: &Snapshot) -> Result<()> {
    for p in &core.tiers.policies {
        if !tier_expired(s, p) {
            continue;
        }
        let (name, raw) = (&p.tier.name, p.cut(s.now));
        let mut mf = core.manifest.lock();
        let mut next = mf.clone();
        let st = next.tiers.get_mut(name).context("missing rollup tier")?;
        let cut = if p.tier.storage.remote() {
            let gap = st
                .windows
                .range(..raw)
                .find(|(e, _)| !st.remote.contains_key(e));
            gap.map_or(raw, |(&e, _)| e)
        } else {
            raw
        };
        if !st.windows.first_key_value().is_some_and(|(&e, _)| e < cut) {
            continue;
        }
        (st.windows, st.sources) = (st.windows.split_off(&cut), st.sources.split_off(&cut));
        let kept_r = st.remote.split_off(&cut);
        let obs = std::mem::replace(&mut st.remote, kept_r);
        let live: std::collections::BTreeSet<_> = st.remote.values().map(|r| r.digest).collect();
        for r in obs.into_values().filter(|r| !live.contains(&r.digest)) {
            next.book.retire(r, s.now);
        }
        next.book.generation += u64::from(p.tier.storage.remote());
        commit_manifest(core, &mut mf, next, false, |st| {
            if let Some(wins) = Arc::make_mut(&mut st.rollups).get_mut(name) {
                let kept = wins.split_off(&cut);
                for w in wins.values() {
                    if let (Some(b), Some(r)) = (&core.config.archive, &w.remote) {
                        b.track(r);
                    }
                    w.retire();
                }
                *wins = kept;
            }
        })?;
    }
    Ok(())
}

type SplitChunk = (Vec<(u32, Point)>, Vec<(u32, Vec<Point>)>);

fn rewrite_chunk(s: &Snapshot, srcs: &[&Segment], ids: &[u32], before: i64) -> Result<SplitChunk> {
    ensure!(!s.core.stopping.load(Relaxed), "shutting down");
    let (mut rows, mut buf) = (vec![Vec::new(); ids.len()], Buffers::for_snapshot(s));
    for seg in srcs {
        seg.collect(ids, i64::MIN, i64::MAX, &mut rows, &mut buf)?;
    }
    let tiers_on = s.core.tiers.enabled();
    let (mut pfx, mut rec) = (Vec::new(), Vec::new());
    let cat = tiers_on.then(|| s.core.catalog.read());
    let mut cache = hashbrown::HashMap::<&str, bool>::new();
    for (&id, mut pts) in ids.iter().zip(rows) {
        if pts.is_empty() {
            continue;
        }
        if !pts.is_sorted_by_key(|p| p.ts) {
            pts.sort_unstable_by_key(|p| p.ts);
        }
        let split = pts.partition_point(|p| p.ts < before);
        if split > 0 {
            let last = pts[split - 1].as_ref();
            let ps = &s.core.tiers.policies;
            let is_ctr = |nm: &str| {
                ps.iter()
                    .any(|p| kind_for(s, nm, p.rule(nm), false, false) == MetricKind::Counter)
            };
            let keep = last.is_delta()
                || (tiers_on
                    && (last.histogram().is_some() || {
                        let nm = cat.as_ref().unwrap().label(id, NAME);
                        *cache.entry(nm).or_insert_with(|| is_ctr(nm))
                    }));
            if keep {
                let exp = &mut pts[..split];
                if exp[0].as_ref().is_delta() {
                    crate::delta::fold_prefix(exp)?;
                }
                pfx.push((id, exp[split - 1].clone()));
            }
        }
        if split < pts.len() {
            rec.push((id, pts.split_off(split)));
        }
    }
    Ok((pfx, rec))
}

fn expire_raw(core: &Core, s: &Snapshot, limit: i64) -> Result<bool> {
    let ms = core.config.raw_retention.as_millis() as i64;
    let cut = s.now.saturating_sub(ms).min(limit);
    if ms == 0 || cut.saturating_sub(s.state.retained_from) < (ms / 10).clamp(100, 60_000) {
        return Ok(false);
    }
    let inputs: Vec<_> = s
        .state
        .segments
        .iter()
        .filter(|p| p.part.min < cut)
        .cloned()
        .collect();
    if inputs.is_empty() {
        return Ok(false);
    }
    let (dir, key) = (&core.config.data_dir, nonce());
    let srcs: Vec<&Segment> = inputs
        .iter()
        .chain(&s.state.boundary)
        .map(Arc::as_ref)
        .collect();
    let mut union = RoaringBitmap::new();
    for seg in &srcs {
        union |= seg.present_ids()?;
    }
    let all_ids: Vec<u32> = union.iter().collect();
    let chunks: Vec<&[u32]> = all_ids.chunks(2048).collect();
    let names = [
        format!("prefix-{key:x}.zms"),
        format!("retained-{key:x}.zms"),
    ];
    let parts = segment::generate_windows(dir, &names, 0, |b| {
        for wave in chunks.chunks(8) {
            for (ps, rs) in map_par(wave, |&ids| rewrite_chunk(s, &srcs, ids, cut))? {
                for (id, p) in ps {
                    b[0].add(id, &[p.as_ref()])?;
                }
                for (id, pts) in rs {
                    write_row(&mut b[1], id, &pts)?;
                }
            }
        }
        Ok(())
    })?;
    let [pfx, tail]: [Part; 2] = parts.try_into().unwrap();
    let old = |f: &str| inputs.iter().any(|p| p.part.file == f);
    {
        let mut m = core.manifest.lock();
        let live = inputs
            .iter()
            .all(|p| m.parts.iter().any(|q| p.part.file == q.file));
        if core.tiers.fence.load(Relaxed) < cut || !live {
            drop_parts(dir, [pfx, tail]);
            return Ok(false);
        }
        let mut next = m.clone();
        for seg in &inputs {
            if let Some(r) = next.book.raw.remove(&seg.part.file) {
                if let Some(b) = &core.config.archive {
                    b.track(&r.object);
                }
                next.book.retire((*r.object).clone(), s.now);
            }
        }
        next.retained_from = Some(cut);
        next.parts.retain(|p| !old(&p.file));
        let open = |p: &Part| {
            (p.count > 0)
                .then(|| Segment::open(dir, p.clone()).map(Arc::new))
                .transpose()
        };
        let (bnd, kept) = (open(&pfx)?, open(&tail)?);
        next.boundary = (pfx.count > 0).then(|| pfx.clone());
        if tail.count > 0 {
            next.parts.push(tail.clone());
        }
        commit_manifest(core, &mut m, next, false, |st| {
            (st.boundary, st.retained_from) = (bnd, cut);
            st.segments.retain(|p| !old(&p.part.file));
            st.segments.extend(kept);
        })?;
    }
    for p in [&pfx, &tail].into_iter().filter(|p| p.count == 0) {
        checkpoint::remove(dir, &p.file);
    }
    for p in inputs.iter().chain(&s.state.boundary) {
        core.blocks.evict_segment(p.cache_id);
        checkpoint::remove(dir, &p.part.file);
    }
    tracing::info!(
        cutoff = cut,
        kept = tail.count,
        boundaries = pfx.count,
        "reclaimed expired samples"
    );
    Ok(true)
}

pub(in crate::storage) fn tick(core: &Arc<Core>, clock: Option<i64>, limit: i64) -> Result<bool> {
    maintain(core, clock, !core.config.retention_hold, limit)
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
    s.cold = Arc::new(object::Budget::maintenance());
    s.state.head = Arc::new(RwLock::new(Head::new()));
    (s.state.limit, s.state.head_min) = (0, i64::MAX);
    s.state.frozen.clear();
}
fn maintain(core: &Arc<Core>, clock: Option<i64>, expire: bool, expiry_limit: i64) -> Result<bool> {
    let mut s = {
        let _g = core.manifest.lock();
        core.tiers.fence.store(i64::MAX, Relaxed);
        core.snapshot()
    };
    if let Some(at) = clock {
        s.now = at;
    }
    if expire {
        expire_windows(core, &s)?;
    }
    let (safe, mut job, mut limit) = (s.pending_min(), None, s.pending_min().min(expiry_limit));
    for p in &core.tiers.policies {
        let wins = &s.state.rollups[&p.tier.name];
        if p.tier.storage.remote()
            && let Some((&e, _)) = wins.iter().find(|(_, w)| w.remote.is_none())
        {
            limit = limit.min(e.saturating_sub(p.step));
        }
        if let (Some((e, n)), _, _) = p.backlog(&s) {
            limit = limit.min(e.saturating_sub(p.step));
            if e <= safe && job.is_none_or(|(_, o, _)| e < o) {
                job = Some((p, e, n));
            }
        }
    }
    if expire && expire_raw(core, &s, limit)? {
        return Ok(true);
    }
    if let Some((p, end, n)) = job {
        sealed_only(&mut s);
        refresh(core, &s, p, end, n)?;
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
            if !core.stopping.load(Relaxed) {
                let (msg, mut last) = (format!("{e:#}"), core.tiers.last_error.lock());
                if last.as_ref() != Some(&msg) {
                    tracing::error!(message = %msg, "window maintenance stopped until retry");
                }
                *last = Some(msg);
                core.tiers.failures.fetch_add(1, Relaxed);
            }
            false
        }
    }
}
pub(in crate::storage) fn run(core: Arc<Core>) {
    while !core.stopping.load(Relaxed) {
        if !advance(&core) {
            thread::park_timeout(Duration::from_millis(500));
        }
    }
}
pub(in crate::storage) fn preview_seal_end(s: &Snapshot) -> Option<i64> {
    if s.state.limit == 0 {
        return None;
    }
    let at = s
        .now
        .saturating_sub(s.config().backfill_window.as_millis() as i64);
    let pick = |p: &Policy| {
        let end = p.next(at);
        let ok =
            end >= p.first_end && s.state.head_min < end && end.saturating_sub(at) <= PREVIEW_MS;
        ok.then_some(end)
    };
    let ps = &s.core.tiers.policies;
    ps.iter()
        .filter(|p| p.tier.storage.remote())
        .filter_map(pick)
        .min()
}
fn input_ids(s: &Snapshot, end: i64) -> impl Iterator<Item = u64> + '_ {
    s.state
        .segments
        .iter()
        .filter(move |x| x.part.min < end)
        .map(|x| x.input_id)
}
impl Drop for Draft {
    fn drop(&mut self) {
        drop_parts(&self.dir, std::mem::take(&mut self.parts));
    }
}
impl Task {
    pub(in crate::storage) fn finished(&self) -> bool {
        self.worker.is_finished()
    }
    fn matches(&self, s: &Snapshot) -> bool {
        self.retained_from == s.state.retained_from
            && self.metadata.as_ptr() == Arc::as_ptr(&s.state.metadata)
            && self.inputs.iter().copied().eq(input_ids(s, self.end))
    }
}
pub(in crate::storage) fn prepare(core: &Arc<Core>, now: i64, slots: &Arc<Semaphore>, rate: usize) {
    let policies = &core.tiers.policies;
    if !policies.iter().any(|p| p.tier.storage.remote()) {
        return;
    }
    let (mut s, mut pending) = (core.snapshot(), core.tiers.preparing.lock());
    if let Some(a) = pending.as_ref() {
        let ready = now <= a.expires_at
            && !s.state.rollups[&a.policy].contains_key(&a.end)
            && a.end <= s.pending_min()
            && a.matches(&s);
        if !a.worker.is_finished() || ready {
            return;
        }
        pending.take();
    }
    let Ok(permit) = slots.clone().try_acquire_owned() else {
        return;
    };
    let safe = s.pending_min();
    let pick = |(i, p): (usize, &Policy)| {
        s.now = now;
        let closed = p.through(&s);
        s.now = now.saturating_add(p.step.min(PREVIEW_MS));
        let e = p.backlog(&s).0?.0;
        (e > closed && e <= safe).then_some((e, i))
    };
    let rem = policies
        .iter()
        .enumerate()
        .filter(|(_, p)| p.tier.storage.remote());
    let Some((end, i)) = rem.filter_map(pick).min() else {
        return;
    };
    let (retained_from, metadata) = (s.state.retained_from, Arc::downgrade(&s.state.metadata));
    let (policy, inputs) = (policies[i].tier.name.clone(), input_ids(&s, end).collect());
    sealed_only(&mut s);
    let spawn = thread::Builder::new()
        .name("zm-rollup".into())
        .spawn(move || {
            let _permit = permit;
            let mut batch = materialize(&s, &s.core.tiers.policies[i], end, 1, Some(rate))?;
            let (dir, parts) = (s.config().data_dir.clone(), batch.pop().unwrap());
            let hash = object::source_hash(&dir, &parts)?;
            Ok(Draft { dir, parts, hash })
        });
    if let Ok(worker) = spawn {
        let expires_at = end.saturating_add(policies[i].keep);
        *pending = Some(Task {
            policy,
            end,
            expires_at,
            retained_from,
            metadata,
            inputs,
            worker,
        });
    }
}
pub(in crate::storage) fn stop_preparing(core: &Core) {
    if let Some(t) = core.tiers.preparing.lock().take() {
        let _ = t.worker.join();
    }
}
fn take_prepared(s: &Snapshot, name: &str, end: i64) -> Option<(Vec<Part>, [u8; 32])> {
    let hit = |t: &mut Task| t.end == end && t.policy == name && t.worker.is_finished();
    let t = s.core.tiers.preparing.lock().take_if(hit)?;
    let mut d = t.matches(s).then(|| t.worker.join().ok()?.ok())??;
    Some((std::mem::take(&mut d.parts), d.hash))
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
        b.push(k, SampleRef::float(-10, 1.0))?;
        b.push(k, SampleRef::float(-9, 2.0))?;
        db.commit(b, 0)?;
        db.maintenance(0, i64::MAX)?;
        assert!(db.snapshot(0).rollup_window_count("fast") >= 2);
        Ok(())
    }

    #[test]
    fn prop_bug39_backlog_no_overflow_on_extreme_timestamps() {
        use crate::storage::replica::{NoopWindows, Replica, Shared};
        use zm_core::prop::{check, shrink_i64};
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            data_dir: dir.path().into(),
            expected_series: 16,
            ..Default::default()
        };
        let tier = Tier {
            name: "ext".into(),
            interval: Duration::from_millis(1),
            retention: Duration::from_secs(3600),
            rules: vec![],
            storage: Default::default(),
        };
        cfg.tiers.push(tier.clone());
        let shared = Shared::new(
            1,
            crate::storage::object::Pool::new(&cfg.platform, "t", dir.path()),
            Arc::new(NoopWindows),
        );
        let db = Replica::open(cfg, &shared, dir.path(), true).unwrap();
        check(
            "bug39_backlog_i128",
            64,
            |r| {
                let now = r.range_i64(0, 1_000_000);
                // Include step=1 where (hi - lo)/step + 1 = i64::MAX + 1 overflows i64!
                let step = if r.bool() {
                    1i64
                } else {
                    *r.choose(&[2i64, 10, 1_000])
                };
                let a = r.range_i64(i64::MIN / 2 - 1_000_000, -4_600_000_000_000_000_000);
                (now, a, step)
            },
            |&(now, a, step)| {
                shrink_i64(now)
                    .into_iter()
                    .filter(|&n| n >= 0)
                    .map(|n| (n, a, step))
                    .collect()
            },
            |&(now, a, step)| -> Result<()> {
                let mut snap = db.snapshot(now);
                // Populate head span [i64::MIN, now] with keep = i64::MAX so (hi - lo) hits i64::MAX.
                snap.state.limit = 1;
                snap.state.head_min = i64::MIN;
                snap.state.head.write().max = now;
                let p = Policy {
                    tier: tier.clone(),
                    rules: vec![],
                    step,
                    keep: i64::MAX,
                    first_end: i64::MIN,
                };
                let (first, pending, eligible) = p.backlog(&snap);
                let lo = p.next(i64::MIN).max(p.ceil(now.saturating_sub(i64::MAX)));
                let hi = p.through(&snap);
                let expected = ((hi as i128 - lo as i128) / step as i128 + 1) as u64;
                ensure!(
                    first.is_some() && pending == expected,
                    "backlog pending mismatch: got {pending}, want {expected}"
                );
                ensure!(
                    eligible <= pending,
                    "eligible {eligible} > pending {pending}"
                );
                let _ = a;
                Ok(())
            },
        );
    }
}

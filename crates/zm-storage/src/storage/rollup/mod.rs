//! Independent, UTC-aligned event-time windows; overlapping WAL/head always takes precedence.
mod aggregate;
mod distribution;
mod query;
mod worker;

use super::checkpoint::{self, Manifest};
use super::head::Head;
use super::object::Reference;
use super::segment::{Part, Segment};
use super::{Core, Snapshot};
use crate::catalog::Matcher;
use crate::config::{Config, Rule, Statistic, Tier};
use crate::history as merge;
use crate::model::{self, Labels, MetricKind, NAME, Point};
use crate::storage::selection::Selected;
use crate::tenant::Ha;
use aggregate::{Samples, Summary};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed},
};

pub use query::Contribution;
pub use worker::TierStatus;
pub(super) use worker::{
    advance, maintenance_due, needs_seal, prepare, prepare_backup, preview_seal_end,
    raw_expiry_due, run, stop_preparing, tick,
};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidWindow(String);

pub(super) type Stored = BTreeMap<String, StoredTier>;
pub(super) type Directory = BTreeMap<String, BTreeMap<i64, Arc<Window>>>;
type Groups = hashbrown::HashMap<Vec<u8>, Group>;

macro_rules! def_structs {
    { $($(#[$m:meta])* $vis:vis struct $n:ident $(<$lt:lifetime>)? { $($fv:vis $f:ident : $t:ty),+ $(,)? })+ } => {
        $($(#[$m])* $vis struct $n $(<$lt>)? { $($fv $f: $t,)+ })+
    };
}
use def_structs;

def_structs! {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    pub(super) struct StoredTier { pub(super) policy: Tier, pub windows: BTreeMap<i64, Vec<Part>>, pub sources: BTreeMap<i64, [u8; 32]>, pub remote: BTreeMap<i64, Reference> }
    pub(super) struct Window { pub local: Arc<LocalParts>, pub remote: Option<Arc<Reference>> }
    pub(super) struct LocalParts { pub dir: PathBuf, pub parts: Vec<Part>, segments: Mutex<Option<Vec<Arc<Segment>>>>, obsolete: AtomicBool }
    pub(super) struct Policy { tier: Tier, rules: Vec<Regex>, step: i64, keep: i64, first_end: i64 }
    #[derive(Default)]
    pub(super) struct Manager {
        policies: Vec<Policy>, fence: AtomicI64, refreshes: AtomicU64, discarded: AtomicU64,
        on_demand: AtomicU64, failures: AtomicU64, last_error: Mutex<Option<String>>,
        active: Mutex<Option<(String, i64)>>, preparing: Mutex<Option<worker::Task>>,
    }
    #[derive(Clone)]
    struct Group { id: u32, summary: Summary, kind: MetricKind }
}

impl std::ops::Deref for Window {
    type Target = LocalParts;
    fn deref(&self) -> &LocalParts {
        &self.local
    }
}
impl LocalParts {
    pub(super) fn segments(&self) -> Result<Vec<Arc<Segment>>> {
        if let Some(s) = self.segments.lock().as_ref() {
            return Ok(s.clone());
        }
        let f = |p: &Part| Segment::open(&self.dir, p.clone()).map(Arc::new);
        let segs: Vec<_> = self.parts.iter().map(f).collect::<Result<_>>()?;
        Ok(self.segments.lock().get_or_insert(segs).clone())
    }
    pub(super) fn clear_segments(&self) {
        *self.segments.lock() = None;
    }
}
impl Drop for LocalParts {
    fn drop(&mut self) {
        if self.obsolete.load(Relaxed) {
            for p in &self.parts {
                checkpoint::remove(&self.dir, &p.file);
            }
        }
    }
}
impl Window {
    pub(super) fn new(cfg: &Config, parts: Vec<Part>) -> Arc<Self> {
        let local = Arc::new(LocalParts {
            dir: cfg.data_dir.clone(),
            parts,
            segments: Mutex::new(None),
            obsolete: AtomicBool::new(false),
        });
        Arc::new(Self {
            local,
            remote: None,
        })
    }
    pub(super) fn with_object(&self, r: Reference) -> Arc<Self> {
        let (local, remote) = (self.local.clone(), Some(Arc::new(r)));
        Arc::new(Self { local, remote })
    }
    pub(super) fn retire(&self) {
        self.obsolete.store(true, Relaxed);
    }
}

impl Policy {
    fn new(t: &Tier, since: Option<i64>) -> Result<Self> {
        let (step, keep) = (
            t.interval.as_millis() as i64,
            t.retention.as_millis() as i64,
        );
        let rules = t
            .rules
            .iter()
            .map(|r| Regex::new(&format!("^(?:{})$", r.metric)))
            .collect::<Result<_, _>>()?;
        let first_end = since.map_or(i64::MIN, |at| at.saturating_add(step));
        Ok(Self {
            tier: t.clone(),
            rules,
            step,
            keep,
            first_end,
        })
    }
    fn floor(&self, at: i64) -> i64 {
        at.saturating_sub(at.rem_euclid(self.step))
    }
    fn next(&self, at: i64) -> i64 {
        self.floor(at).saturating_add(self.step)
    }
    fn ceil(&self, at: i64) -> i64 {
        at.saturating_add((self.step - at.rem_euclid(self.step)) % self.step)
    }
    fn rule(&self, m: &str) -> Option<&Rule> {
        Some(&self.tier.rules[self.rules.iter().position(|r| r.is_match(m))?])
    }
    fn name(&self, m: &str, stat: Statistic) -> String {
        format!("{m}:zm:{}:{}", self.tier.name, stat.name())
    }
    fn cut(&self, now: i64) -> i64 {
        now.saturating_sub(self.keep)
    }
    fn lo(&self, now: i64, clamp: i64) -> i64 {
        self.ceil(clamp.max(self.cut(now))).max(self.first_end)
    }
    fn span(&self, first: i64, n: usize) -> (i64, i64) {
        let d = (n as i64 - 1).saturating_mul(self.step);
        (
            first.saturating_sub(self.step),
            first.saturating_add(d).saturating_sub(1),
        )
    }
    fn through(&self, s: &Snapshot) -> i64 {
        let rep = s.core.replicated && self.tier.storage.remote();
        let bw = s.config().backfill_window.as_millis() as i64;
        self.floor(s.now.saturating_sub(if rep { bw } else { 0 }))
    }
    fn raw_ranges(&self, s: &Snapshot, low: i64, high: i64) -> Vec<(i64, i64)> {
        let ret = s.state.retained_from;
        let min = if ret == i64::MIN {
            low
        } else {
            low.max(self.ceil(ret).saturating_add(self.step))
        };
        if min > high {
            return vec![];
        }
        let mut r = Vec::new();
        let mut push = |a, b| {
            let (lo, hi) = (self.next(a).max(min), self.next(b).min(high));
            if lo <= hi {
                r.push((lo, hi));
            }
        };
        for seg in &s.state.segments {
            push(seg.part.min, seg.part.max);
        }
        for (_, h) in &s.state.frozen {
            let g = h.read();
            push(g.min, g.max);
        }
        if s.state.limit != 0 {
            push(s.state.head_min, s.state.head.read().max);
        }
        r.sort_unstable();
        let mut out: Vec<(i64, i64)> = Vec::new();
        for (lo, hi) in r {
            match out.last_mut() {
                Some(p) if lo <= p.1.saturating_add(self.step) => p.1 = p.1.max(hi),
                _ => out.push((lo, hi)),
            }
        }
        out
    }
    fn backlog(&self, s: &Snapshot) -> (Option<(i64, usize)>, u64, u64) {
        let (wins, safe, step) = (
            &s.state.rollups[&self.tier.name],
            s.pending_min(),
            self.step as i128,
        );
        let cnt = |a: i64, b: i64| {
            if a <= b {
                (b as i128 - a as i128) / step + 1
            } else {
                0
            }
        };
        let (mut first, mut total, mut ready_sum) = (None, 0u64, 0u64);
        for (a, b) in self.raw_ranges(s, self.lo(s.now, i64::MIN), self.through(s)) {
            let (mut next, mut pend, mut ready) = (a, cnt(a, b), cnt(a, b.min(safe)));
            for (&end, _) in wins.range(a..=b).take_while(|&(&e, _)| e <= safe) {
                (pend, ready) = (pend - 1, ready - 1);
                if end == next {
                    next = next.saturating_add(self.step);
                }
            }
            if pend <= 0 {
                continue;
            }
            if first.is_none() {
                let (lim, max) = (b.min(safe), (3_600_000 / self.step).clamp(1, 6) as usize);
                let ok = |k: &usize| {
                    next.checked_add(*k as i64 * self.step)
                        .is_some_and(|x| x <= lim && !wins.contains_key(&x))
                };
                first = Some((next, (1..max).take_while(ok).count() + 1));
            }
            total = total.saturating_add(pend.min(u64::MAX as i128) as u64);
            ready_sum = ready_sum.saturating_add(ready.clamp(0, u64::MAX as i128) as u64);
        }
        (first, total, ready_sum)
    }
    fn fetch_priors(
        &self,
        s: &Snapshot,
        ids: &[u32],
        before: i64,
        need: impl Fn(usize) -> Option<bool>,
        out: &mut [Option<Point>],
    ) -> Result<()> {
        let (req, pos): (Vec<_>, Vec<_>) = {
            let cat = s.core.catalog.read();
            ids.iter()
                .enumerate()
                .filter_map(|(i, &id)| {
                    let m = cat.label(id, NAME);
                    let k = kind_for(s, m, self.rule(m), false, need(i)?);
                    matches!(k, MetricKind::Counter | MetricKind::Histogram).then_some((id, i))
                })
                .unzip()
        };
        if !req.is_empty() {
            for (i, v) in pos.into_iter().zip(s.previous(&req, before)?) {
                out[i] = v;
            }
        }
        Ok(())
    }
    fn ha_resolve(
        &self,
        s: &Snapshot,
        ha: &Ha,
        ids: &[u32],
        (lo_s, hi): (i64, i64),
        prior: &mut [Option<Point>],
        deltas: &mut [bool],
    ) -> Result<Vec<Selected>> {
        let lo = ha.start(lo_s);
        let rows = s.replica_rows_from(ids, lo, hi, usize::MAX, || Ok(()))?;
        let mut before = vec![None; ids.len()];
        let need = |i: usize| rows[i].1.is_none().then(|| rows[i].0.histogram());
        self.fetch_priors(s, ids, lo, need, &mut before)?;
        type Streams = BTreeMap<Vec<u8>, (usize, Vec<Point>, Vec<(String, Vec<Point>)>)>;
        let mut streams = Streams::new();
        {
            let cat = s.core.catalog.read();
            for (i, ((&id, (mut sel, pfx, _)), prev)) in
                ids.iter().zip(rows).zip(before).enumerate()
            {
                let key = cat.key(id);
                let g = streams
                    .entry(ha.logical(&key).into_owned())
                    .or_insert_with(|| (i, vec![], vec![]));
                if let Some(p) = pfx.or_else(|| prev.filter(|p| !p.as_ref().is_delta())) {
                    g.1.push(p);
                }
                g.2.push((
                    ha.source(&key).unwrap_or("").to_owned(),
                    std::mem::take(sel.detailed()),
                ));
            }
        }
        let mut out: Vec<_> = (0..ids.len()).map(|_| Selected::Plain(vec![])).collect();
        for (_, (first, prevs, data)) in streams {
            let (mut pts, mut prev) = merge::history(ha.resolve(data), prevs)?;
            if pts.first().is_some_and(|p| p.as_ref().is_delta()) {
                if let Some(p) = prev.take() {
                    pts.insert(0, p);
                }
                crate::delta::accumulate(&mut pts)?;
                deltas[first] = true;
            }
            let sel = pts.split_off(pts.partition_point(|p| p.ts < lo_s));
            (prior[first], out[first]) = (pts.pop().or(prev), Selected::Detailed(sel));
        }
        Ok(out)
    }
    fn scan(
        &self,
        s: &Snapshot,
        ids: &[u32],
        first_end: i64,
        groups: &mut [Groups],
        mut distinct: impl FnMut(usize, u32, &[u8], Summary, MetricKind, Option<&Rule>) -> Result<()>,
    ) -> Result<()> {
        let (start, through) = self.span(first_end, groups.len());
        let (mut prior, mut deltas) = (vec![None; ids.len()], vec![false; ids.len()]);
        let ha = s.config().cluster_ha.as_ref();
        let rows = if let Some(ha) = ha {
            self.ha_resolve(s, ha, ids, (start, through), &mut prior, &mut deltas)?
        } else {
            let on_d = |i: usize, pt| (deltas[i], prior[i]) = (true, pt);
            let rows =
                s.accumulated_rows(ids, start..=through, usize::MAX, || Ok(()), 512, on_d)?;
            let need = |i: usize| {
                (!deltas[i])
                    .then(|| {
                        Samples::new(&rows[i])
                            .first()
                            .map(|x| x.histogram().is_some())
                    })
                    .flatten()
            };
            self.fetch_priors(s, ids, start, need, &mut prior)?;
            rows
        };
        let (mut proj, cat, mut cached) = (Vec::new(), s.core.catalog.read(), None);
        for (i, (&id, row)) in ids.iter().zip(&rows).enumerate() {
            let mut tail = Samples::new(row);
            let Some(_) = tail.first() else { continue };
            let (name, key) = (cat.label(id, NAME), cat.key(id));
            if cached.is_none_or(|(m, _)| m != name) {
                cached = Some((name, self.rule(name)));
            }
            let rule = cached.unwrap().1;
            let grp = rule
                .filter(|_| !s.core.replicated)
                .and_then(|r| r.group_by.as_deref());
            if grp.is_some() {
                let l = ha.map(|h| h.logical(&key));
                project(l.as_deref().unwrap_or(&key), grp, name, &mut proj)?;
            }
            let (mut prev, mut wend) = (prior[i].as_ref().map(Point::as_ref), first_end);
            for (j, gs) in groups.iter_mut().enumerate() {
                if tail.first().is_none() {
                    break;
                }
                let (within, lo) = (tail.take_before(wend), wend.saturating_sub(self.step));
                wend = wend.saturating_add(self.step);
                let Some(first) = within.first() else {
                    continue;
                };
                let kind = kind_for(s, name, rule, deltas[i], first.histogram().is_some());
                let red = Summary::reduce(kind, within, prev, lo, deltas[i])
                    .map_err(|e| InvalidWindow(e.to_string()))?;
                prev = within.last();
                let Some(summary) = red else { continue };
                let kind = summary.kind(kind);
                if grp.is_some() {
                    merge_group(gs, proj.clone(), Group { id, summary, kind })?;
                } else {
                    distinct(j, id, &key, summary, kind, rule)?;
                }
            }
        }
        Ok(())
    }
}

fn trim_tier(t: &mut StoredTier, at: i64) {
    drop(t.windows.split_off(&at));
    drop(t.sources.split_off(&at));
}
fn retire_from(w: &mut BTreeMap<i64, Arc<Window>>, at: i64) {
    for old in w.split_off(&at).values() {
        old.retire();
    }
}

impl Manager {
    pub(in crate::storage) fn preparing_finished(&self) -> Option<bool> {
        self.preparing.lock().as_ref().map(worker::Task::finished)
    }
    pub fn enabled(&self) -> bool {
        !self.policies.is_empty()
    }
    pub fn open(cfg: &Config, m: &mut Manifest, durable: bool) -> Result<(Self, Directory)> {
        let mk = |t: &Tier| Policy::new(t, cfg.tier_since.get(&t.name).copied());
        let policies: Vec<_> = cfg.tiers.iter().map(mk).collect::<Result<_>>()?;
        let (mut dir, mut buf, mut changed) = (Directory::default(), Vec::new(), false);
        let full = cfg.verify_segments == crate::config::VerifySegments::Full;
        for t in &cfg.tiers {
            let old = m.tiers.entry(t.name.clone()).or_insert_with(|| {
                changed = true;
                StoredTier {
                    policy: t.clone(),
                    windows: BTreeMap::new(),
                    sources: BTreeMap::new(),
                    remote: BTreeMap::new(),
                }
            });
            if old.policy != *t {
                if old.policy.interval != t.interval || old.policy.rules != t.rules {
                    let ok = m.retained_from.is_none() || old.windows.is_empty();
                    ensure!(ok, "tier {} retained without raw", t.name);
                    ensure!(
                        old.remote.is_empty(),
                        "existing archive requires an unchanged tier"
                    );
                    old.windows.clear();
                    old.sources.clear();
                }
                (old.policy, changed) = (t.clone(), true);
            }
            let r_ok = old
                .remote
                .keys()
                .all(|e| old.windows.contains_key(e) && old.sources.contains_key(e));
            ensure!(r_ok, "missing archive window");
            let (mut wins, step) = (BTreeMap::new(), t.interval.as_millis() as i64);
            for (&end, parts) in &old.windows {
                let rem = old.remote.get(&end);
                if let Some(o) = rem {
                    o.validate(cfg.identity.as_ref().context("missing archive identity")?)?;
                    let h = &o.header;
                    let ok = t.storage.remote()
                        && h.tier == t.name
                        && h.step == step
                        && (h.first..=h.last).contains(&end);
                    ensure!(ok, "incorrect remote window");
                }
                let (mut local, check) = (parts.clone(), full || rem.is_some());
                let open = |p: &Part| {
                    Segment::open(&cfg.data_dir, p.clone())
                        .and_then(|f| if check { f.verify(&mut buf) } else { Ok(()) })
                };
                if let Err(e) = parts.iter().try_for_each(open) {
                    ensure!(rem.is_some(), "{e}");
                    local.clear();
                }
                let w = Window::new(cfg, local);
                wins.insert(
                    end,
                    rem.map_or_else(|| w.clone(), |r| w.with_object(r.clone())),
                );
            }
            dir.insert(t.name.clone(), wins);
        }
        if changed && durable {
            m.publish(&cfg.data_dir)?;
        }
        Ok((
            Self {
                policies,
                fence: AtomicI64::new(i64::MAX),
                ..Default::default()
            },
            dir,
        ))
    }
    pub(super) fn prepare_type_changes(
        &self,
        cfg: &Config,
        m: &mut Manifest,
        metrics: &[String],
    ) -> Result<Vec<(String, i64)>> {
        if m.tiers.is_empty() {
            return Ok(vec![]);
        }
        self.fence.store(i64::MIN, Relaxed);
        let typed = |n: &str| {
            let ok = |p: &Policy| {
                p.tier.name == n
                    && metrics
                        .iter()
                        .all(|k| p.rule(k).and_then(|r| r.kind).is_some())
            };
            self.policies.iter().any(ok)
        };
        let mut cuts = Vec::new();
        for (name, st) in &m.tiers {
            if typed(name) {
                continue;
            }
            let step = st.policy.interval.as_millis() as i64;
            let ret = m.retained_from.map_or(i64::MIN, |f| f.saturating_add(step));
            let first = ret.max(m.book.sealed_before.saturating_add(1));
            if st
                .windows
                .last_key_value()
                .is_some_and(|(&e, _)| e >= first)
            {
                cuts.push((name.clone(), first));
            }
        }
        if !cuts.is_empty() {
            let mut next = m.clone();
            for (n, f) in &cuts {
                trim_tier(next.tiers.get_mut(n).context("missing rollup tier")?, *f);
            }
            next.publish(&cfg.data_dir)?;
            *m = next;
        }
        Ok(cuts)
    }
    pub(super) fn publish_type_changes(dir: &mut Arc<Directory>, cuts: &[(String, i64)]) {
        if !cuts.is_empty() {
            let d = Arc::make_mut(dir);
            for (n, f) in cuts {
                if let Some(w) = d.get_mut(n) {
                    retire_from(w, *f);
                }
            }
        }
    }
    pub fn advance(&self, m: &mut Manifest, min: i64) {
        self.fence.fetch_min(min, Relaxed);
        Self::trim(m, min);
    }
    pub(super) fn trim(m: &mut Manifest, min: i64) {
        if min < i64::MAX {
            for s in m.tiers.values_mut() {
                debug_assert!(s.remote.range((min + 1)..).next().is_none());
                trim_tier(s, min + 1);
            }
        }
    }
    pub fn invalidate(&self, dir: &mut Arc<Directory>, min: i64) {
        let hit = min < i64::MAX
            && dir
                .values()
                .any(|w| w.last_key_value().is_some_and(|(&e, _)| e > min));
        if hit {
            for w in Arc::make_mut(dir).values_mut() {
                retire_from(w, min + 1);
            }
        }
    }
}

pub(super) fn map_par<T: Sync, R: Send>(
    xs: &[T],
    f: impl Fn(&T) -> Result<R> + Sync + Send,
) -> Result<Vec<R>> {
    if xs.len() >= 2 {
        xs.par_iter().map(f).collect()
    } else {
        xs.iter().map(f).collect()
    }
}
fn project(key: &[u8], groups: Option<&[String]>, name: &str, out: &mut Vec<u8>) -> Result<()> {
    let mut labels = Labels::new();
    labels.push((NAME, name));
    for (k, v) in model::labels(key) {
        if k != NAME && groups.is_none_or(|ks| ks.iter().any(|s| s == k)) {
            labels.push((k, v));
        }
    }
    out.clear();
    model::encode_key(&mut labels, out)
}
fn kind_for(s: &Snapshot, m: &str, rule: Option<&Rule>, delta: bool, hist: bool) -> MetricKind {
    let meta = || s.state.metadata.get(m).map(|x| x.kind);
    let k = rule.and_then(|r| r.kind).or_else(meta).unwrap_or_default();
    if hist {
        if k == MetricKind::GaugeHistogram {
            k
        } else {
            MetricKind::Histogram
        }
    } else if matches!(k, MetricKind::Histogram | MetricKind::GaugeHistogram)
        || (delta && k == MetricKind::Unknown)
    {
        MetricKind::Counter
    } else {
        k
    }
}
fn stats_for(rule: Option<&Rule>, kind: MetricKind) -> &[Statistic] {
    rule.and_then(|r| r.stats.as_deref())
        .unwrap_or_else(|| Statistic::defaults(kind))
}
fn merge_group(dst: &mut Groups, key: Vec<u8>, g: Group) -> Result<()> {
    if let Some(cur) = dst.get_mut(&key) {
        ensure!(
            cur.kind == g.kind,
            "incompatible metric kinds for {}",
            model::label(&key, NAME)
        );
        cur.summary.merge(g.summary, g.kind)
    } else {
        dst.insert(key, g);
        Ok(())
    }
}
fn ha_chunks(
    s: &Snapshot,
    active: impl Iterator<Item = u32>,
    older: Option<&RoaringBitmap>,
) -> Option<Vec<Vec<u32>>> {
    let (ha, cat) = (s.config().cluster_ha.as_ref()?, s.core.catalog.read());
    let mut by_key: hashbrown::HashMap<Vec<u8>, Vec<u32>> = hashbrown::HashMap::new();
    for id in active {
        by_key
            .entry(ha.logical(&cat.key(id)).into_owned())
            .or_default()
            .push(id);
    }
    if let Some(older) = older
        && !by_key.is_empty()
    {
        let mut keys = hashbrown::HashSet::new();
        for ids in by_key.values() {
            let cl = cat.label(ids[0], &ha.cluster_label);
            if !cl.is_empty() {
                keys.insert((cl, cat.label(ids[0], NAME)));
            }
        }
        for id in older {
            if keys.contains(&(cat.label(id, &ha.cluster_label), cat.label(id, NAME)))
                && let Some(ids) = by_key.get_mut(ha.logical(&cat.key(id)).as_ref())
            {
                ids.push(id);
            }
        }
    }
    let mut groups: Vec<_> = by_key
        .into_values()
        .map(|mut v| {
            v.sort_unstable();
            v.dedup();
            v
        })
        .collect();
    groups.sort_unstable_by_key(|g| g[0]);
    let (mut chunks, mut cur) = (Vec::new(), Vec::new());
    for g in groups {
        if !cur.is_empty() && cur.len() + g.len() > 1024 {
            cur.sort_unstable();
            chunks.push(std::mem::take(&mut cur));
        }
        cur.extend(g);
    }
    if !cur.is_empty() {
        cur.sort_unstable();
        chunks.push(cur);
    }
    Some(chunks)
}

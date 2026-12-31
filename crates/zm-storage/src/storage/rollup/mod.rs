//! Independent, UTC-aligned event-time windows. A materialized window only
//! contains sealed samples. An overlapping WAL always takes precedence.
mod aggregate;
mod collectors;
mod distribution;
mod query;
mod retention;
mod worker;

use super::{
    Core, Snapshot,
    checkpoint::{self, Manifest},
    head::Head,
    segment::{Part, Segment},
};
use crate::{
    catalog::Matcher,
    config::{Config, Rule, Statistic, Tier},
    model::{self, Labels, MetricKind, NAME, Point},
};
use aggregate::{Samples, Summary};
use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed},
    },
};

pub use worker::TierStatus;

#[derive(Debug)]
pub struct InvalidWindow(String);
impl std::fmt::Display for InvalidWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidWindow {}
pub use query::Contribution;
pub(super) use worker::prepare::{prepare, preview_seal_end, stop as stop_preparing};
pub(super) use worker::run;
pub(super) use worker::{
    advance, maintenance_due, needs_seal, prepare_backup, raw_expiry_due, tick,
};

pub(super) type Stored = BTreeMap<String, StoredTier>;
pub(super) type Directory = BTreeMap<String, BTreeMap<i64, Arc<Window>>>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StoredTier {
    pub(super) policy: Tier,
    pub windows: BTreeMap<i64, Vec<Part>>,
    pub sources: BTreeMap<i64, [u8; 32]>,
    pub remote: BTreeMap<i64, super::object::Reference>,
}

pub(super) struct Window {
    pub local: Arc<LocalParts>,
    pub remote: Option<Arc<super::object::Reference>>,
}
impl std::ops::Deref for Window {
    type Target = LocalParts;
    fn deref(&self) -> &Self::Target {
        &self.local
    }
}
pub(super) struct LocalParts {
    pub dir: PathBuf,
    pub parts: Vec<Part>,
    obsolete: AtomicBool,
}
impl Window {
    pub(super) fn new(config: &Config, parts: Vec<Part>) -> Arc<Self> {
        Arc::new(Self {
            local: Arc::new(LocalParts {
                dir: config.data_dir.clone(),
                parts,
                obsolete: AtomicBool::new(false),
            }),
            remote: None,
        })
    }
    pub(super) fn with_object(&self, remote: super::object::Reference) -> Arc<Self> {
        Arc::new(Self {
            local: self.local.clone(),
            remote: Some(Arc::new(remote)),
        })
    }
    pub(super) fn retire(&self) {
        self.obsolete.store(true, Relaxed);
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
pub(super) struct Policy {
    tier: Tier,
    rules: Vec<Regex>,
    step: i64,
    keep: i64,
    first_end: i64,
}
impl Policy {
    fn new(t: &Tier, since: Option<i64>) -> Result<Self> {
        let rules = t
            .rules
            .iter()
            .map(|r| Regex::new(&format!("^(?:{})$", r.metric)))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            tier: t.clone(),
            rules,
            step: t.interval.as_millis() as i64,
            keep: t.retention.as_millis() as i64,
            first_end: since.map_or(i64::MIN, |at| {
                at.saturating_add(t.interval.as_millis() as i64)
            }),
        })
    }
    fn floor(&self, at: i64) -> i64 {
        at.saturating_sub(at.rem_euclid(self.step))
    }
    fn next(&self, at: i64) -> i64 {
        self.floor(at).saturating_add(self.step)
    }
    fn ceil(&self, at: i64) -> i64 {
        if at.rem_euclid(self.step) == 0 {
            at
        } else {
            self.next(at)
        }
    }
    fn rule(&self, metric: &str) -> Option<&Rule> {
        self.rules
            .iter()
            .position(|r| r.is_match(metric))
            .map(|i| &self.tier.rules[i])
    }
    fn name(&self, metric: &str, stat: Statistic) -> String {
        format!("{metric}:zm:{}:{}", self.tier.name, stat.name())
    }
}

pub(super) struct Manager {
    policies: Vec<Policy>,
    // Only one summary or expiry job runs at once. A concurrent checkpoint
    // lowers the fence to the earliest sample it made durable.
    fence: AtomicI64,
    refreshes: AtomicU64,
    discarded: AtomicU64,
    on_demand: AtomicU64,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
    active: Mutex<Option<(String, i64)>>,
    preparing: Mutex<Option<worker::prepare::Task>>,
}

impl Manager {
    pub(in crate::storage) fn preparing_finished(&self) -> Option<bool> {
        self.preparing.lock().as_ref().map(|p| p.finished())
    }
    pub fn open(config: &Config, m: &mut Manifest, durable: bool) -> Result<(Self, Directory)> {
        let policies = config
            .tiers
            .iter()
            .map(|tier| Policy::new(tier, config.tier_since.get(&tier.name).copied()))
            .collect::<Result<Vec<_>>>()?;
        let mut directory = Directory::default();
        let mut buf = Vec::new();
        let mut changed = false;
        for t in &config.tiers {
            let old = m.tiers.entry(t.name.clone()).or_insert_with(|| {
                changed = true;
                StoredTier {
                    policy: t.clone(),
                    windows: BTreeMap::new(),
                    sources: Default::default(),
                    remote: Default::default(),
                }
            });
            if old.policy != *t {
                if old.policy.interval != t.interval || old.policy.rules != t.rules {
                    ensure!(
                        m.retained_from.is_none() || old.windows.is_empty(),
                        "tier {} has retained history without raw data; use a new tier name for new rules",
                        t.name
                    );
                    ensure!(
                        old.remote.is_empty(),
                        "existing archive requires an unchanged tier"
                    );
                    old.windows.clear();
                    old.sources.clear();
                }
                old.policy = t.clone();
                changed = true;
            }
            let mut windows = BTreeMap::new();
            ensure!(
                old.remote
                    .keys()
                    .all(|end| old.windows.contains_key(end) && old.sources.contains_key(end)),
                "missing archive window"
            );
            for (&end, parts) in &old.windows {
                let remote = old.remote.get(&end);
                if let Some(object) = remote {
                    object.validate(
                        config
                            .identity
                            .as_ref()
                            .ok_or_else(|| anyhow::anyhow!("missing archive identity"))?,
                    )?;
                    ensure!(
                        t.storage.remote()
                            && object.header.tier == t.name
                            && object.header.step == t.interval.as_millis() as i64
                            && (object.header.first..=object.header.last).contains(&end),
                        "incorrect remote window"
                    );
                }
                let verify_full = config.verify_segments == crate::config::VerifySegments::Full;
                let mut local = parts.clone();
                for p in parts {
                    let res = Segment::open(&config.data_dir, p.clone()).and_then(|f| {
                        if verify_full || remote.is_some() {
                            f.verify(&mut buf)?;
                        }
                        Ok(())
                    });
                    if let Err(e) = res {
                        if remote.is_none() {
                            return Err(e);
                        }
                        local.clear();
                        break;
                    }
                }
                let window = Window::new(config, local);
                windows.insert(
                    end,
                    if let Some(r) = remote {
                        window.with_object(r.clone())
                    } else {
                        window
                    },
                );
            }
            directory.insert(t.name.clone(), windows);
        }
        if changed && durable {
            m.publish(&config.data_dir)?;
        }
        Ok((
            Self {
                policies,
                fence: AtomicI64::new(i64::MAX),
                refreshes: AtomicU64::new(0),
                discarded: AtomicU64::new(0),
                on_demand: AtomicU64::new(0),
                failures: AtomicU64::new(0),
                last_error: Mutex::new(None),
                active: Mutex::new(None),
                preparing: Mutex::new(None),
            },
            directory,
        ))
    }
    pub fn enabled(&self) -> bool {
        !self.policies.is_empty()
    }
    /// Withdraw affected windows durably before writing a changed metric type
    /// to the dictionary. A crash between the two steps can require a rebuild,
    /// but cannot pair new metadata with statistics derived under the old type.
    pub(super) fn prepare_type_changes(
        &self,
        cfg: &Config,
        manifest: &mut Manifest,
        metrics: &[String],
    ) -> Result<Vec<(String, i64)>> {
        let mut cuts = Vec::new();
        if manifest.tiers.is_empty() {
            return Ok(cuts);
        }
        // A worker may be constructing the very first window and have no
        // materialized output to remove yet. Fence that scan as well.
        self.fence.store(i64::MIN, Relaxed);
        for (name, stored) in &manifest.tiers {
            if let Some(policy) = self.policies.iter().find(|p| p.tier.name == *name)
                && metrics
                    .iter()
                    .all(|metric| policy.rule(metric).and_then(|r| r.kind).is_some())
            {
                continue;
            }
            // Retain windows whose sources have partly or completely expired.
            let first = manifest
                .retained_from
                .map_or(i64::MIN, |from| {
                    from.saturating_add(stored.policy.interval.as_millis() as i64)
                })
                .max(manifest.book.sealed_before.saturating_add(1));
            if stored
                .windows
                .last_key_value()
                .is_some_and(|(&end, _)| end >= first)
            {
                cuts.push((name.clone(), first));
            }
        }
        if !cuts.is_empty() {
            let mut next = manifest.clone();
            for (name, first) in &cuts {
                let t = next.tiers.get_mut(name).context("missing rollup tier")?;
                drop(t.windows.split_off(first));
                drop(t.sources.split_off(first));
            }
            next.publish(&cfg.data_dir)?;
            *manifest = next;
        }
        Ok(cuts)
    }

    pub(super) fn publish_type_changes(directory: &mut Arc<Directory>, cuts: &[(String, i64)]) {
        if cuts.is_empty() {
            return;
        }
        let directory = Arc::make_mut(directory);
        for (name, first) in cuts {
            if let Some(windows) = directory.get_mut(name) {
                for old in windows.split_off(first).values() {
                    old.retire();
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
            for store in m.tiers.values_mut() {
                debug_assert!(store.remote.range((min + 1)..).next().is_none());
                drop(store.windows.split_off(&(min + 1)));
                drop(store.sources.split_off(&(min + 1)));
            }
        }
    }
    pub fn invalidate(&self, directory: &mut Arc<Directory>, min: i64) {
        if min == i64::MAX
            || !directory
                .values()
                .any(|windows| windows.last_key_value().is_some_and(|(end, _)| *end > min))
        {
            return;
        }
        for windows in Arc::make_mut(directory).values_mut() {
            for w in windows.split_off(&(min + 1)).values() {
                w.retire();
            }
        }
    }
}

fn project(key: &[u8], groups: Option<&[String]>, name: &str, out: &mut Vec<u8>) -> Result<()> {
    let mut labels = Labels::new();
    labels.push((NAME, name));
    for (k, v) in model::labels(key) {
        if k != NAME && groups.is_none_or(|keys| keys.iter().any(|s| s == k)) {
            labels.push((k, v));
        }
    }
    out.clear();
    model::encode_key(&mut labels, out)
}

fn kind_for(
    s: &Snapshot,
    metric: &str,
    rule: Option<&Rule>,
    delta: bool,
    histogram: bool,
) -> MetricKind {
    let kind = rule
        .and_then(|r| r.kind)
        .or_else(|| s.state.metadata.get(metric).map(|m| m.kind))
        .unwrap_or_default();
    if histogram {
        if kind == MetricKind::GaugeHistogram {
            kind
        } else {
            MetricKind::Histogram
        }
    } else if matches!(kind, MetricKind::Histogram | MetricKind::GaugeHistogram)
        || (delta && kind == MetricKind::Unknown)
    {
        MetricKind::Counter
    } else {
        kind
    }
}
fn stats_for(rule: Option<&Rule>, kind: MetricKind) -> &[Statistic] {
    rule.and_then(|r| r.stats.as_deref())
        .unwrap_or_else(|| Statistic::defaults(kind))
}

struct Group {
    id: u32,
    summary: Summary,
    kind: MetricKind,
}
type Groups = hashbrown::HashMap<Vec<u8>, Group>;

/// Reduce a sorted slice of original series. Labels are projected only after
/// processing resets, missing intervals and histogram deltas independently.
fn scan(
    s: &Snapshot,
    policy: &Policy,
    ids: &[u32],
    first_end: i64,
    groups: &mut [Groups],
    mut distinct: impl FnMut(usize, u32, &[u8], Summary, MetricKind, Option<&Rule>) -> Result<()>,
) -> Result<()> {
    let start = first_end.saturating_sub(policy.step);
    let end = first_end.saturating_add((groups.len() as i64 - 1).saturating_mul(policy.step));
    let through = end.saturating_sub(1);
    let mut prior = vec![None; ids.len()];
    let mut deltas = vec![false; ids.len()];
    let resolved = s
        .config()
        .cluster_ha
        .as_ref()
        .map(|ha| collectors::resolve(s, ha, ids, start, through, &mut prior, &mut deltas))
        .transpose()?;
    let rows = if let Some(rows) = resolved {
        rows
    } else {
        prior = s.previous(ids, start)?;
        s.accumulated_rows(
            ids,
            start..=through,
            usize::MAX,
            || Ok(()),
            512,
            |i, prev| {
                deltas[i] = true;
                prior[i] = prev;
            },
        )?
    };
    let mut projected = Vec::new();
    let cat = s.core.catalog.read();
    let mut cached = None;
    for (i, (&id, row)) in ids.iter().zip(&rows).enumerate() {
        let mut tail = Samples::new(row);
        if tail.first().is_none() {
            continue;
        }
        let name = cat.label(id, NAME);
        let key = cat.key(id);
        let rule = match cached {
            Some((m, rule)) if m == name => rule,
            _ => {
                let rule = policy.rule(name);
                cached = Some((name, rule));
                rule
            }
        };
        let delta = deltas[i];
        // Projecting on a replica would destroy per-stream reset information,
        // timestamp ties and the global floating-point reduction order.
        let grouping = if s.core.replicated {
            None
        } else {
            rule.and_then(|r| r.group_by.as_deref())
        };
        if grouping.is_some() {
            project(&key, grouping, name, &mut projected)?;
        }
        let mut previous = prior[i].as_ref().map(Point::as_ref);
        let mut window_end = first_end;
        for (j, groups) in groups.iter_mut().enumerate() {
            if tail.first().is_none() {
                break;
            }
            let within = tail.take_before(window_end);
            let lower = window_end.saturating_sub(policy.step);
            window_end = window_end.saturating_add(policy.step);
            let Some(first) = within.first() else {
                continue;
            };
            let kind = kind_for(s, name, rule, delta, first.histogram().is_some());
            let reduced =
                Summary::reduce(kind, within, previous, lower, delta, stats_for(rule, kind))
                    .map_err(|e| InvalidWindow(e.to_string()))?;
            // Carry the actual final observation, even when it is stale.
            // An empty window leaves the preceding baseline unchanged.
            previous = within.last();
            let Some(summary) = reduced else { continue };
            let kind = summary.kind(kind);
            if grouping.is_some() {
                if let Some(group) = groups.get_mut(&projected) {
                    ensure!(group.kind == kind, "incompatible metric kinds for {name}");
                    group.summary.merge(summary, kind)?;
                } else {
                    groups.insert(projected.clone(), Group { id, summary, kind });
                }
            } else {
                distinct(j, id, &key, summary, kind, rule)?;
            }
        }
    }
    Ok(())
}

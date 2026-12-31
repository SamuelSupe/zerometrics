use super::super::segment::Buffers;
use super::*;
use std::sync::atomic::Ordering::Relaxed;

fn matches(i: usize, m: &Matcher, value: &str, re: &mut impl FnMut(usize, &str) -> bool) -> bool {
    match m.op {
        0 => m.value == value,
        1 => m.value != value,
        _ => re(i, value),
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Contribution {
    pub source: u32,
    pub source_key: Vec<u8>,
    pub key: Vec<u8>,
    pub end: i64,
    stat: Statistic,
    kind: MetricKind,
    state: Summary,
}
impl Contribution {
    pub fn same_window(&self, other: &Self) -> Result<bool> {
        Ok(self.kind == other.kind
            && self.stat == other.stat
            && self.end == other.end
            && self.key == other.key
            && self.state.same_window(&other.state, self.kind)?)
    }

    pub fn merge(&mut self, other: Self) -> Result<()> {
        ensure!(
            self.kind == other.kind
                && self.stat == other.stat
                && self.end == other.end
                && self.key == other.key,
            "incompatible distributed rollup"
        );
        self.state.merge(other.state, self.kind)
    }
    pub fn point(&self) -> Result<Point> {
        self.state.point(self.stat, self.end)
    }
}
#[derive(Default)]
pub struct Derived {
    pub samples: Vec<(Vec<u8>, Vec<Point>)>,
    pub partials: Vec<Contribution>,
}
struct Series {
    partials: Vec<Contribution>,
    samples: BTreeMap<Vec<u8>, Vec<Point>>,
    budget: usize,
    limit: usize,
}

impl Series {
    fn add(&mut self, key: &[u8], groups: Option<&[String]>, name: &str, p: Point) -> Result<()> {
        let mut result = vec![];
        project(key, groups, name, &mut result)?;
        let cost = if self.samples.contains_key(&result) {
            0
        } else {
            result.len() + 64
        };
        self.budget = self
            .budget
            .checked_sub(cost + size_of::<Point>() + p.detail.len())
            .ok_or(crate::storage::SelectionLimit::Memory)?;
        let row = self.samples.entry(result).or_default();
        ensure!(
            row.last().is_none_or(|previous| previous.ts < p.ts),
            "duplicate window for projected series"
        );
        row.push(p);
        ensure!(self.samples.len() <= self.limit, "too many rollup series");
        Ok(())
    }
}

struct Selection<'a> {
    snapshot: &'a Snapshot,
    policy: &'a Policy,
    ids: &'a [u32],
    rule: Option<&'a Rule>,
    name: &'a str,
    stat: Statistic,
}
impl Selection<'_> {
    fn distributed(&self) -> bool {
        self.snapshot.core.replicated && self.rule.is_some_and(|r| r.group_by.is_some())
    }
    fn contribute(
        &self,
        out: &mut Series,
        id: u32,
        key: &[u8],
        end: i64,
        v: Summary,
        kind: MetricKind,
    ) -> Result<()> {
        let logical = self
            .snapshot
            .config()
            .cluster_ha
            .as_ref()
            .map(|h| h.logical(key));
        let key = logical.as_deref().unwrap_or(key);
        if !stats_for(self.rule, kind).contains(&self.stat) {
            return Ok(());
        }
        ensure!(self.stat.compatible(kind), "incompatible rollup statistic");
        if !self.distributed() {
            return out.add(key, None, self.name, v.point(self.stat, end)?);
        }
        let mut projected = Vec::new();
        project(
            key,
            self.rule.and_then(|r| r.group_by.as_deref()),
            self.name,
            &mut projected,
        )?;
        let entry = Contribution {
            source: id,
            source_key: key.to_vec(),
            key: projected,
            end,
            stat: self.stat,
            kind,
            state: v,
        };
        let cost = bincode::serialized_size(&entry)? as usize + 64;
        out.budget = out
            .budget
            .checked_sub(cost)
            .ok_or(crate::storage::SelectionLimit::Memory)?;
        out.partials.push(entry);
        Ok(())
    }
    fn stored_row(
        &self,
        out: &mut Series,
        id: u32,
        key: &[u8],
        end: i64,
        row: Vec<Point>,
    ) -> Result<()> {
        let logical = self
            .snapshot
            .config()
            .cluster_ha
            .as_ref()
            .map(|h| h.logical(key));
        let key = logical.as_deref().unwrap_or(key);
        if self.distributed()
            && row
                .first()
                .is_some_and(|p| p.ts >= super::aggregate::FIRST_FIELD)
        {
            let (summary, kind) = Summary::from_columns(&row)?;
            return self.contribute(out, id, key, end, summary, kind);
        }
        // Standalone projected windows contain public statistic columns.
        if let Some(mut point) = row.into_iter().find(|p| p.ts == self.stat as u8 as i64) {
            point.ts = end;
            out.add(
                key,
                self.rule.and_then(|r| r.group_by.as_deref()),
                self.name,
                point,
            )?;
        }
        Ok(())
    }
    fn stored(
        &self,
        window: &Window,
        end: i64,
        out: &mut Series,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let idx = self.stat as u8 as i64;
        let high = if self.distributed() {
            super::aggregate::LAST_FIELD
        } else {
            idx
        };
        let mut buf = Buffers::default();
        // Open the full window before exposing any local result. Otherwise a
        // failed second part could cause the first one to be counted twice.
        let mut verified = Vec::new();
        let paths = window
            .parts
            .iter()
            .map(|part| {
                let file = Segment::open(&window.dir, part.clone())?;
                if window.remote.is_some() {
                    file.verify(&mut verified)?;
                }
                Ok(file)
            })
            .collect::<Result<Vec<_>>>();
        if let Some(r) = &window.remote
            && (window.parts.is_empty() || paths.is_err())
        {
            let (base, _) = self
                .name
                .rsplit_once(":zm:")
                .context("invalid derived metric name")?;
            return self
                .snapshot
                .archive_columns(r, end, base, self.ids, check, |id, key, row| {
                    self.stored_row(out, id, key, end, row)
                });
        }
        for file in paths? {
            for ids in self.ids.chunks(2048) {
                check()?;
                let mut rows = vec![vec![]; ids.len()];
                file.collect(ids, idx, high, &mut rows, &mut buf)?;
                let cat = self.snapshot.core.catalog.read();
                for (&id, row) in ids.iter().zip(rows) {
                    let key = cat.key(id);
                    self.stored_row(out, id, &key, end, row)?;
                }
            }
        }
        Ok(())
    }
    fn calculate(
        &self,
        end: i64,
        out: &mut Series,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        self.snapshot.core.tiers.on_demand.fetch_add(1, Relaxed);
        let mut groups = Groups::new();
        let batches = super::collectors::batches(self.snapshot, self.ids.iter().copied());
        for (i, chunk) in self.ids.chunks(1024).enumerate() {
            check()?;
            let ids = batches.as_ref().map_or(chunk, |b| b[i].as_slice());
            if ids.is_empty() {
                continue;
            }
            scan(
                self.snapshot,
                self.policy,
                ids,
                end,
                std::slice::from_mut(&mut groups),
                |_, id, key, v, kind, _| self.contribute(out, id, key, end, v, kind),
            )?;
            ensure!(groups.len() <= out.limit, "too many rollup groups");
        }
        for (key, v) in groups {
            if stats_for(self.rule, v.kind).contains(&self.stat) {
                ensure!(
                    self.stat.compatible(v.kind),
                    "incompatible rollup statistic"
                );
                out.add(&key, None, self.name, v.summary.point(self.stat, end)?)?;
            }
        }
        Ok(())
    }
}

impl Snapshot {
    /// Raw selectors never acquire an implicit lower-resolution tail. Derived
    /// series are addressed explicitly through __name__, including regexes.
    pub fn derived(
        &self,
        filters: &[Matcher],
        lo: i64,
        hi: i64,
        budget: usize,
        re: impl FnMut(usize, &str) -> bool,
        check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<(Vec<u8>, Vec<Point>)>> {
        let out = self.derived_parts(filters, lo, hi, budget, re, check)?;
        ensure!(
            out.partials.is_empty(),
            "cluster rollup requires a global merge"
        );
        Ok(out.samples)
    }

    pub fn derived_parts(
        &self,
        filters: &[Matcher],
        lo: i64,
        hi: i64,
        budget: usize,
        mut re: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Derived> {
        if !self.core.tiers.enabled()
            || !filters
                .iter()
                .any(|m| m.name == NAME && (m.op == 2 || m.op == 0 && m.value.contains(":zm:")))
        {
            return Ok(Derived::default());
        }
        let mut out = Series {
            partials: Vec::new(),
            samples: BTreeMap::new(),
            budget,
            limit: self.config().query_max_series,
        };
        let metrics: Vec<String> = if let Some(base) = filters
            .iter()
            .find(|m| m.name == NAME && m.op == 0)
            .and_then(|m| m.value.rsplit_once(":zm:"))
        {
            vec![base.0.into()]
        } else {
            self.core
                .catalog
                .read()
                .metric_names()
                .map(String::from)
                .collect()
        };
        let clean_until = self.pending_min();
        for policy in &self.core.tiers.policies {
            let low = policy
                .ceil(lo.max(self.now.saturating_sub(policy.keep)))
                .max(policy.first_end);
            let high = policy.floor(hi.min(self.now));
            if low > high {
                continue;
            }
            let windows = &self.state.rollups[&policy.tier.name];
            for base in &metrics {
                let rule = policy.rule(base);
                let group = rule.and_then(|r| r.group_by.as_deref());
                let mut ids = None;
                for stat in Statistic::ALL {
                    let name = policy.name(base, stat);
                    if !filters
                        .iter()
                        .enumerate()
                        .filter(|(_, m)| m.name == NAME)
                        .all(|(i, m)| matches(i, m, &name, &mut re))
                    {
                        continue;
                    }
                    if let Some(stats) = rule.and_then(|r| r.stats.as_ref())
                        && !stats.contains(&stat)
                    {
                        continue;
                    }
                    if ids.is_none() {
                        // A dropped label matches the empty string, regardless of
                        // the original value. Keep equality postings for retained labels.
                        let mut source = vec![Matcher {
                            name: NAME.into(),
                            op: 0,
                            value: base.clone(),
                        }];
                        let mut positions = vec![0];
                        let mut passes = true;
                        for (i, m) in filters.iter().enumerate().filter(|(_, m)| m.name != NAME) {
                            if group.is_some_and(|keep| !keep.contains(&m.name)) {
                                passes &= matches(i, m, "", &mut re);
                            } else {
                                source.push(m.clone());
                                positions.push(i);
                            }
                        }
                        if !passes {
                            break;
                        }
                        check()?;
                        let matching = self.try_matching(
                            &source,
                            budget / 4,
                            |i, v| re(positions[i], v),
                            &mut check,
                        )?;
                        if matching.is_empty() {
                            break;
                        }
                        ensure!(
                            group.is_some() || matching.len() <= out.limit,
                            "too many rollup series"
                        );
                        ids = Some(matching);
                    }
                    let selected = Selection {
                        snapshot: self,
                        policy,
                        ids: ids.as_deref().unwrap(),
                        rule,
                        name: &name,
                        stat,
                    };
                    let mut end = low;
                    while end <= high {
                        check()?;
                        if let Some(window) = windows.get(&end)
                            && end <= clean_until
                        {
                            selected.stored(window, end, &mut out, &mut check)?;
                        } else {
                            let start = end.saturating_sub(policy.step);
                            if start >= self.state.retained_from && self.overlaps(start, end) {
                                selected.calculate(end, &mut out, &mut check)?;
                            } else if let Some((&next, _)) = windows.range(end..).next()
                                && next > end
                                && next <= self.state.retained_from
                            {
                                end = next;
                                continue;
                            }
                        }
                        let Some(next) = end.checked_add(policy.step) else {
                            break;
                        };
                        end = next;
                    }
                }
            }
        }
        if self.config().quotas.query_max_samples.is_some() {
            self.cold.samples(
                &self.config().quotas,
                out.partials.len() as u64
                    + out.samples.values().map(|v| v.len() as u64).sum::<u64>(),
            )?;
        }
        Ok(Derived {
            samples: out.samples.into_iter().collect(),
            partials: out.partials,
        })
    }

    fn overlaps(&self, start: i64, end: i64) -> bool {
        if self.state.head_min < end && self.state.head.read().max >= start {
            return true;
        }
        if self.state.frozen.iter().any(|(_, h)| {
            let h = h.read();
            h.min < end && h.max >= start
        }) {
            return true;
        }
        self.state
            .segments
            .iter()
            .any(|s| s.part.min < end && s.part.max >= start)
    }

    pub fn derived_names(&self) -> Vec<String> {
        if !self.core.tiers.enabled() {
            return vec![];
        }
        let mut out = vec![];
        let c = self.core.catalog.read();
        for metric in c.metric_names() {
            for p in &self.core.tiers.policies {
                let rule = p.rule(metric);
                let kind = rule
                    .and_then(|r| r.kind)
                    .or_else(|| self.state.metadata.get(metric).map(|m| m.kind))
                    .unwrap_or_default();
                for &stat in stats_for(rule, kind) {
                    out.push(p.name(metric, stat));
                }
            }
        }
        out
    }
}
